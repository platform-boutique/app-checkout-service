package checkout

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// How to connect to Kafka: TLS and SASL/SCRAM from the environment. The variable names and their meaning are shared with
// order-service and email-service. With KAFKA_SECURITY_PROTOCOL unset the connection is plaintext without
// authentication. With TLS the broker's certificate and host name are always verified; there is no switch to turn that
// off.

const (
	protocolPlaintext     = "PLAINTEXT"
	protocolSSL           = "SSL"
	protocolSASLPlaintext = "SASL_PLAINTEXT"
	protocolSASLSSL       = "SASL_SSL"

	mechanismSHA512 = "SCRAM-SHA-512"
	mechanismSHA256 = "SCRAM-SHA-256"
)

// Secret is a string that does not print itself (fmt, JSON).
type Secret string

const redacted = "[redacted]"

func (Secret) String() string               { return redacted }
func (Secret) GoString() string             { return redacted }
func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// Security holds the KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_* and KAFKA_SSL_CA_FILE variables. The zero value is
// plaintext.
type Security struct {
	Protocol  string // PLAINTEXT (also ""), SSL, SASL_PLAINTEXT or SASL_SSL
	Mechanism string // SCRAM-SHA-512 or SCRAM-SHA-256 (SASL protocols)
	Username  string
	Password  Secret // taken as it is
	CAFile    string // PEM file with the CA of the brokers (TLS protocols); "" = the system trust store
}

// SecurityFromEnv reads the variables; Validate says whether they fit together.
func SecurityFromEnv(getenv func(string) string) Security {
	s := Security{
		Protocol:  strings.ToUpper(strings.TrimSpace(getenv("KAFKA_SECURITY_PROTOCOL"))),
		Mechanism: strings.ToUpper(strings.TrimSpace(getenv("KAFKA_SASL_MECHANISM"))),
		Username:  strings.TrimSpace(getenv("KAFKA_SASL_USERNAME")),
		Password:  Secret(getenv("KAFKA_SASL_PASSWORD")),
		CAFile:    strings.TrimSpace(getenv("KAFKA_SSL_CA_FILE")),
	}
	if s.Protocol == "" {
		s.Protocol = protocolPlaintext
	}
	return s
}

func (s Security) protocol() string {
	if s.Protocol == "" {
		return protocolPlaintext
	}
	return s.Protocol
}

func (s Security) sasl() bool { return strings.HasPrefix(s.protocol(), "SASL_") }
func (s Security) tls() bool  { return strings.HasSuffix(s.protocol(), "SSL") }

// Validate rejects an unknown or incomplete combination and a CA file that cannot be used, so that a mistake stops the
// start instead of failing on every connection attempt. The message never contains the password.
func (s Security) Validate() error {
	_, err := s.options()
	return err
}

// Ignored lists the variables that are set but have no effect with the chosen protocol (worth a warning).
func (s Security) Ignored() []string {
	var out []string
	if !s.sasl() {
		for _, v := range []struct {
			name string
			set  bool
		}{{"KAFKA_SASL_MECHANISM", s.Mechanism != ""}, {"KAFKA_SASL_USERNAME", s.Username != ""}, {"KAFKA_SASL_PASSWORD", s.Password != ""}} {
			if v.set {
				out = append(out, v.name)
			}
		}
	}
	if !s.tls() && s.CAFile != "" {
		out = append(out, "KAFKA_SSL_CA_FILE")
	}
	return out
}

// Describe says how the connection is made, for the start-up log. No password.
func (s Security) Describe() string {
	d := "security " + s.protocol()
	if s.sasl() {
		d += fmt.Sprintf(" (%s, user %s)", s.Mechanism, s.Username)
	}
	if s.tls() {
		if s.CAFile != "" {
			d += ", CA file " + s.CAFile
		} else {
			d += ", system trust store"
		}
	}
	return d
}

// options are the franz-go client options of this configuration; none for plaintext. The CA file is read here, once:
// a new CA needs a restart.
func (s Security) options() ([]kgo.Opt, error) {
	if !slices.Contains([]string{protocolPlaintext, protocolSSL, protocolSASLPlaintext, protocolSASLSSL}, s.protocol()) {
		return nil, fmt.Errorf("KAFKA_SECURITY_PROTOCOL %q: use PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL", s.Protocol)
	}
	var opts []kgo.Opt
	if s.sasl() {
		if s.Mechanism != mechanismSHA512 && s.Mechanism != mechanismSHA256 {
			return nil, fmt.Errorf("KAFKA_SASL_MECHANISM must be %s or %s with %s", mechanismSHA512, mechanismSHA256, s.protocol())
		}
		var missing []string
		if s.Username == "" {
			missing = append(missing, "KAFKA_SASL_USERNAME")
		}
		if s.Password == "" {
			missing = append(missing, "KAFKA_SASL_PASSWORD")
		}
		if len(missing) > 0 {
			return nil, fmt.Errorf("%s must be set with %s", strings.Join(missing, " and "), s.protocol())
		}
		auth := scram.Auth{User: s.Username, Pass: string(s.Password)}
		if s.Mechanism == mechanismSHA512 {
			opts = append(opts, kgo.SASL(auth.AsSha512Mechanism()))
		} else {
			opts = append(opts, kgo.SASL(auth.AsSha256Mechanism()))
		}
	}
	if s.tls() {
		cfg, err := s.tlsConfig()
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(cfg)) // franz-go sets the server name of each broker
	}
	return opts, nil
}

func (s Security) tlsConfig() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if s.CAFile == "" {
		return cfg, nil
	}
	pem, err := os.ReadFile(s.CAFile) //#nosec G304 -- the operator names the file (KAFKA_SSL_CA_FILE)
	if err != nil {
		return nil, fmt.Errorf("KAFKA_SSL_CA_FILE cannot be read: %w", err)
	}
	cfg.RootCAs = x509.NewCertPool()
	if !cfg.RootCAs.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("KAFKA_SSL_CA_FILE %s contains no PEM certificate", s.CAFile)
	}
	return cfg, nil
}

// withHint adds what to check to a broker error that a wrong setting, a missing topic or a missing permission causes. The errors of the
// client and the broker name no credentials.
func withHint(err error) error {
	if err == nil {
		return nil
	}
	var (
		unknownCA x509.UnknownAuthorityError
		badName   x509.HostnameError
		badCert   x509.CertificateInvalidError
		notTLS    tls.RecordHeaderError
		firstEOF  *kgo.ErrFirstReadEOF
		hint      string
	)
	switch {
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		hint = "authentication refused: check KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD and KAFKA_SASL_MECHANISM"
	case errors.Is(err, kerr.UnsupportedSaslMechanism):
		hint = "the broker does not offer this mechanism: check KAFKA_SASL_MECHANISM"
	case errors.As(err, &unknownCA):
		hint = "the broker's certificate is not trusted: check KAFKA_SSL_CA_FILE"
	case errors.As(err, &badName):
		hint = "the broker's certificate is not for this address: check KAFKA_BROKERS"
	case errors.As(err, &badCert):
		hint = "the broker's certificate is not valid: check its dates and the clock"
	case errors.As(err, &notTLS):
		hint = "the broker does not answer with TLS: check KAFKA_SECURITY_PROTOCOL and the port"
	case errors.As(err, &firstEOF):
		hint = "the broker closed the connection at once: check KAFKA_SECURITY_PROTOCOL and the port"
	case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
		hint = "the topic is not there: it is declared outside the service, check that it exists and KAFKA_TOPIC_PREFIX"
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		hint = "not allowed: the user needs Write and Describe on the topic"
	default:
		return err
	}
	return fmt.Errorf("%s: %w", hint, err)
}
