# 4. Logs are read from stdout; no session ids in them

Status: accepted (2026-12-04; platform decisions OB-7, OB-13 and I-23).

## Context

In the cluster a node collector reads the containers' stdout and stderr. The service also pushed every record over OTLP, so each line would be stored twice. Some output was not JSON: with the collector unreachable the OpenTelemetry SDK printed its export errors through Go's standard logger, and a panic was logged without its stack and followed by the runtime's multi-line dump. `PlaceOrder` logged the request's `user_id`, which is the cart key and for an anonymous visitor the session cookie itself.

## Decision

- `OTEL_LOGS_EXPORTER=none` stops the OTLP push of the logs. Traces, metrics and profiles are not affected; unset (or `otlp`) pushes as before. Any other value gives a warning and pushes.
- Library output goes through the service's logger: the SDK's error handler and internal logger, Go's standard `log` package and the Kafka client's warnings. Repeated errors are written once per interval, the next one carries `suppressed`.
- An uncaught panic in `main` or in the service's own goroutines is one JSON line with a `stack` field, then exit code 2. The runtime's dump is no longer printed.
- The `user_id` of a request is never logged. The log field `session` is the first 8 hex characters of its SHA-256, the same fingerprint the frontend writes, so the lines of one visitor still join. Spans carry no form of it.

## Consequences

- What the runtime itself writes (fatal errors, `SIGQUIT`/`SIGABRT` dumps), panics in goroutines that libraries start and grpc-go's own error log are still plain text; the collector has to join them.
- With the push off, a stack without a node collector shows the logs only through `docker logs` / `kubectl logs`.
- The behaviour lives in `internal/obs`, the package every Go service carries.
