# 3. Kafka over TLS with SASL/SCRAM, and no topic creation

Status: accepted (2026-12-04; platform decisions KF-2, KF-3 and KF-8).

## Context

The cluster's Kafka allows only SCRAM-SHA-512 over TLS, with one user per service and environment. The topic is declared in Git, automatic creation is off and no service may create topics. Until now the producer connected in plaintext, created `orders.placed` itself when it was missing and logged nothing of what the Kafka client saw.

## Decision

- The connection is set by `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_FILE`, with the names and meaning shared with order-service and email-service. Unset is plaintext without authentication, as before. The broker's certificate and host name are always verified.
- A combination that cannot work (unknown protocol or mechanism, SASL without user or password, a CA file that cannot be read) stops the start. A refused password, an untrusted certificate, a missing topic or a missing right shows in the failed publish and in the client's warnings (rate limited), with the variable or the right to check. The password is never printed.
- The topic creation code is removed and the producer does not allow automatic creation. The service's user needs `Write` and `Describe` on the topic.

Rejected: client certificates (platform decision KF-2); a switch that skips the host name check; keeping creation as a fallback (the cluster refuses it, and a service that creates the topic would give it the broker's default partition count instead of the declared 6).

## Consequences

- Whoever runs the broker must create `orders.placed` (with `KAFKA_TOPIC_PREFIX` in front, if set). While it is missing, orders go through and every event is lost (`EVENT NOT PUBLISHED`, no outbox), so no confirmation mail is sent.
- The password and the CA file are read at start: a rotated password or a new CA needs a restart.
- The checks of the secured connection need a broker with ACLs ([development](../development.md)); the shared pipeline does not run them.
