package checkout

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

const testPassword = "pw-7c1e55-do-not-print"

func envFrom(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

// testCert makes a self-signed certificate for 127.0.0.1 and writes it to a PEM file. It is valid from a day ago, so a
// jumping clock does not matter.
func testCert(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"},
		NotBefore: time.Now().Add(-24 * time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, path
}

func saslEnv(extra map[string]string) map[string]string {
	m := map[string]string{
		"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
		"KAFKA_SASL_USERNAME": "checkout-service", "KAFKA_SASL_PASSWORD": testPassword,
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func TestSecurityUnsetIsPlaintext(t *testing.T) {
	for _, v := range []string{"", "  ", "PLAINTEXT", "plaintext"} {
		s := SecurityFromEnv(envFrom(map[string]string{"KAFKA_SECURITY_PROTOCOL": v}))
		opts, err := s.options()
		if err != nil || len(opts) != 0 {
			t.Errorf("KAFKA_SECURITY_PROTOCOL=%q: %d options, err %v; want plaintext with none", v, len(opts), err)
		}
		if ig := s.Ignored(); len(ig) != 0 {
			t.Errorf("ignored: %v", ig)
		}
	}
	if opts, err := (Security{}).options(); err != nil || len(opts) != 0 {
		t.Errorf("zero value: %d options, %v", len(opts), err)
	}
}

func TestSecurityAcceptedCombinations(t *testing.T) {
	_, ca := testCert(t)
	cases := []struct {
		name    string
		env     map[string]string
		options int
	}{
		{"SASL_SSL with CA", saslEnv(map[string]string{"KAFKA_SSL_CA_FILE": ca}), 2},
		{"SASL_SSL with the system store", saslEnv(nil), 2},
		{"lower case, SHA-256", saslEnv(map[string]string{"KAFKA_SECURITY_PROTOCOL": " sasl_ssl ", "KAFKA_SASL_MECHANISM": "scram-sha-256"}), 2},
		{"SASL_PLAINTEXT", saslEnv(map[string]string{"KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT"}), 1},
		{"SSL only", map[string]string{"KAFKA_SECURITY_PROTOCOL": "SSL", "KAFKA_SSL_CA_FILE": ca}, 1},
	}
	for _, c := range cases {
		opts, err := SecurityFromEnv(envFrom(c.env)).options()
		if err != nil || len(opts) != c.options {
			t.Errorf("%s: %d options, err %v; want %d", c.name, len(opts), err, c.options)
		}
	}
}

func TestSecurityRejectedCombinationsNeverNameThePassword(t *testing.T) {
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "junk.crt")
	if err := os.WriteFile(notPEM, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"unknown protocol", saslEnv(map[string]string{"KAFKA_SECURITY_PROTOCOL": "TLS"}), "KAFKA_SECURITY_PROTOCOL"},
		{"no mechanism", saslEnv(map[string]string{"KAFKA_SASL_MECHANISM": ""}), "KAFKA_SASL_MECHANISM"},
		{"PLAIN is not offered", saslEnv(map[string]string{"KAFKA_SASL_MECHANISM": "PLAIN"}), "KAFKA_SASL_MECHANISM"},
		{"no user", saslEnv(map[string]string{"KAFKA_SASL_USERNAME": " "}), "KAFKA_SASL_USERNAME"},
		{"no password", saslEnv(map[string]string{"KAFKA_SASL_PASSWORD": ""}), "KAFKA_SASL_PASSWORD"},
		{"CA file missing", saslEnv(map[string]string{"KAFKA_SSL_CA_FILE": filepath.Join(dir, "no.crt")}), "KAFKA_SSL_CA_FILE cannot be read"},
		{"CA file is not PEM", saslEnv(map[string]string{"KAFKA_SSL_CA_FILE": notPEM}), "contains no PEM certificate"},
	}
	for _, c := range cases {
		sec := SecurityFromEnv(envFrom(c.env))
		err := sec.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to name %q", c.name, err, c.want)
			continue
		}
		if strings.Contains(err.Error(), testPassword) {
			t.Errorf("%s: the password is in the error", c.name)
		}
		if _, err := NewKafkaPublisher([]string{"127.0.0.1:1"}, OrdersPlacedTopic, sec); err == nil {
			t.Errorf("%s: a publisher was built", c.name)
		}
	}
}

func TestSecurityIgnoredVariables(t *testing.T) {
	s := SecurityFromEnv(envFrom(saslEnv(map[string]string{"KAFKA_SECURITY_PROTOCOL": "", "KAFKA_SSL_CA_FILE": "/x"})))
	want := "KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD KAFKA_SSL_CA_FILE"
	if got := strings.Join(s.Ignored(), " "); got != want {
		t.Errorf("ignored = %q", got)
	}
	s = SecurityFromEnv(envFrom(saslEnv(map[string]string{"KAFKA_SECURITY_PROTOCOL": "SSL"})))
	if got := strings.Join(s.Ignored(), " "); got != "KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD" {
		t.Errorf("ignored with SSL = %q", got)
	}
}

func TestPasswordDoesNotPrint(t *testing.T) {
	sec := SecurityFromEnv(envFrom(saslEnv(nil)))
	if string(sec.Password) != testPassword {
		t.Fatal("password not read as it is")
	}
	js, err := json.Marshal(sec)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	l := logrus.New()
	l.SetOutput(&b)
	l.SetFormatter(&logrus.JSONFormatter{})
	l.WithFields(logrus.Fields{"security": sec, "password": sec.Password}).Info(sec.Describe())
	for _, out := range []string{fmt.Sprintf("%v %+v %#v", sec, sec, sec), fmt.Sprint(sec.Password), string(js), b.String()} {
		if strings.Contains(out, testPassword) {
			t.Errorf("the password is printed: %s", out)
		}
	}
}

// tlsListener accepts TLS connections with cert, finishes the handshake and closes.
func tlsListener(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				if tc, ok := c.(*tls.Conn); ok {
					_ = tc.Handshake()
				}
				_, _ = io.CopyN(io.Discard, c, 1)
				_ = c.Close()
			}()
		}
	}()
	return ln.Addr().String()
}

// A broker whose certificate is signed by another CA: the publish fails and the client's log names the variable to
// check (the error of the publish itself is only the timeout).
func TestWrongCAIsReportedWithTheVariableToCheck(t *testing.T) {
	cert, _ := testCert(t)
	_, otherCA := testCert(t)
	sec := SecurityFromEnv(envFrom(saslEnv(map[string]string{"KAFKA_SSL_CA_FILE": otherCA})))
	var logs lockedBuffer
	old, oldFormatter := log.Out, log.Formatter
	log.SetOutput(&logs)
	log.SetFormatter(&logrus.JSONFormatter{})
	t.Cleanup(func() { log.SetOutput(old); log.SetFormatter(oldFormatter) })
	pub, err := NewKafkaPublisher([]string{tlsListener(t, cert)}, OrdersPlacedTopic, sec)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = pub.Publish(ctx, Message{Key: "k", Value: []byte("{}")})
	closing, done := context.WithTimeout(context.Background(), time.Second)
	defer done()
	_ = pub.Close(closing)
	if err == nil {
		t.Fatal("published to a broker with an untrusted certificate")
	}
	if !strings.Contains(logs.String(), "check KAFKA_SSL_CA_FILE") {
		t.Errorf("the log does not say what to check (publish: %v):\n%s", err, logs.String())
	}
	if strings.Contains(err.Error()+logs.String(), testPassword) {
		t.Error("the password is in the error or the log")
	}
}

// lockedBuffer is a log sink the client's goroutines and the test may use at once.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *lockedBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *lockedBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
