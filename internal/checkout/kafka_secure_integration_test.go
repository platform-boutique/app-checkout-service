//go:build integration

package checkout

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// The producer against a Kafka that allows only SASL/SCRAM over TLS and enforces ACLs, set up like the cluster's: the
// topic orders.placed is declared, the user checkout-service may only write and describe it, the user order-service may
// read it with its group (platform-demo local/compose.secure.yaml does this). Run with:
//
//	TEST_KAFKA_SECURE_BROKERS=kafka:9092
//	TEST_KAFKA_SECURE_CA_FILE=/path/ca.crt
//	TEST_KAFKA_SECURE_PASSWORD=...            of the user checkout-service
//	TEST_KAFKA_SECURE_CONSUMER_PASSWORD=...   of the user order-service
//	  go test -count=1 -tags integration -run SecureKafka ./internal/checkout/
type secureKafka struct{ brokers, caFile, password, consumerPassword string }

func secureBroker(t *testing.T) secureKafka {
	t.Helper()
	k := secureKafka{
		brokers: os.Getenv("TEST_KAFKA_SECURE_BROKERS"), caFile: os.Getenv("TEST_KAFKA_SECURE_CA_FILE"),
		password: os.Getenv("TEST_KAFKA_SECURE_PASSWORD"), consumerPassword: os.Getenv("TEST_KAFKA_SECURE_CONSUMER_PASSWORD"),
	}
	if k.brokers == "" {
		t.Skip("TEST_KAFKA_SECURE_BROKERS not set")
	}
	return k
}

// security is the service's own configuration, built from its variables.
func (k secureKafka) security(overrides map[string]string) Security {
	env := map[string]string{
		"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
		"KAFKA_SASL_USERNAME": "checkout-service", "KAFKA_SASL_PASSWORD": k.password, "KAFKA_SSL_CA_FILE": k.caFile,
	}
	for name, v := range overrides {
		env[name] = v
	}
	return SecurityFromEnv(func(n string) string { return env[n] })
}

// client is a bare client of one user, for what the service itself does not do.
func (k secureKafka) client(t *testing.T, user, password string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	ca, err := os.ReadFile(k.caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	cl, err := kgo.NewClient(append(opts,
		kgo.SeedBrokers(ParseBrokers(k.brokers)...),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}),
		kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()),
	)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// publish sends one record with the service's publisher, bounded as in the service, and returns the error and the log.
func (k secureKafka) publish(t *testing.T, sec Security, topic, key string) (logs string, err error) {
	t.Helper()
	var buf lockedBuffer
	old, oldFormatter, oldLevel := log.Out, log.Formatter, log.Level
	log.SetOutput(&buf)
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.DebugLevel) // even at debug no log line may hold a password
	defer func() { log.SetOutput(old); log.SetFormatter(oldFormatter); log.SetLevel(oldLevel) }()
	if err := sec.Validate(); err != nil {
		t.Fatal(err)
	}
	pub, err := NewKafkaPublisher(ParseBrokers(k.brokers), topic, sec)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	start := time.Now()
	err = pub.Publish(ctx, Message{Key: key, Value: []byte(`{"n":1}`)})
	t.Logf("publish after %v: %v", time.Since(start).Round(time.Millisecond), err)
	closing, done := context.WithTimeout(context.Background(), 2*time.Second)
	defer done()
	_ = pub.Close(closing)
	logs = buf.String()
	for _, secret := range []string{k.password, string(sec.Password)} {
		if secret != "" && (strings.Contains(logs, secret) || (err != nil && strings.Contains(err.Error(), secret))) {
			t.Error("a password is in the error or the log")
		}
	}
	return logs, err
}

func TestSecureKafkaPublishesAsTheServiceUser(t *testing.T) {
	k := secureBroker(t)
	key := "ord-secure-" + EventID(time.Now().String())
	if logs, err := k.publish(t, k.security(nil), OrdersPlacedTopic, key); err != nil {
		t.Fatalf("publish: %v\n%s", err, logs)
	}
	cl := k.client(t, "order-service", k.consumerPassword,
		kgo.ConsumerGroup("order-service"), kgo.ConsumeTopics(OrdersPlacedTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for found := false; !found; {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("record %s not read back: %v", key, fetches.Errors())
		}
		fetches.EachRecord(func(r *kgo.Record) { found = found || string(r.Key) == key })
	}
}

// KF-8: the service's user cannot create topics at all (the service does not try; this is the broker's side).
func TestSecureKafkaServiceUserCannotCreateTopics(t *testing.T) {
	k := secureBroker(t)
	cl := k.client(t, "checkout-service", k.password)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req := kmsg.NewPtrCreateTopicsRequest()
	rt := kmsg.NewCreateTopicsRequestTopic()
	rt.Topic, rt.NumPartitions, rt.ReplicationFactor = "must.not.exist."+EventID(time.Now().String())[:8], 1, 1
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if got := kerr.ErrorForCode(resp.Topics[0].ErrorCode); !errors.Is(got, kerr.TopicAuthorizationFailed) {
		t.Errorf("create as checkout-service: %v, want TOPIC_AUTHORIZATION_FAILED", got)
	}
}

// A topic the user has no rights on (a wrong KAFKA_TOPIC_PREFIX) is named as such.
func TestSecureKafkaForeignTopicIsAClearError(t *testing.T) {
	k := secureBroker(t)
	logs, err := k.publish(t, k.security(nil), "nope."+OrdersPlacedTopic, "k")
	if err == nil || !strings.Contains(err.Error(), "Write and Describe on the topic") {
		t.Errorf("foreign topic: %v\n%s", err, logs)
	}
}

// A wrong password, a CA that did not sign the broker's certificate: the publish fails within its bound and the log
// names the variable to check.
func TestSecureKafkaWrongPasswordIsAClearError(t *testing.T) {
	k := secureBroker(t)
	logs, err := k.publish(t, k.security(map[string]string{"KAFKA_SASL_PASSWORD": "wrong-password-3f9a1c"}), OrdersPlacedTopic, "k")
	if err == nil || !strings.Contains(logs+err.Error(), "check KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD") {
		t.Errorf("publish: %v\n%s", err, logs)
	}
}

func TestSecureKafkaWrongCAIsAClearError(t *testing.T) {
	k := secureBroker(t)
	logs, err := k.publish(t, k.security(map[string]string{"KAFKA_SSL_CA_FILE": otherCA(t)}), OrdersPlacedTopic, "k")
	if err == nil || !strings.Contains(logs, "check KAFKA_SSL_CA_FILE") {
		t.Errorf("publish: %v\n%s", err, logs)
	}
}

// otherCA writes a CA certificate that did not sign anything.
func otherCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "some other CA"},
		NotBefore: time.Now().Add(-24 * time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "other-ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
