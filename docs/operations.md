# Operations

## Health

- `grpc.health.v1.Health/Check` on the gRPC port (`5050`), empty service name. The status is set to `SERVING` at start and never changed: it says the process is up, not that the downstream services are reachable (the connections are lazy).
- Container probe: `/app/checkout-service healthcheck` calls the local health service (`127.0.0.1:$PORT`, 3 s deadline) and exits 0 only on `SERVING`.

```bash
grpcurl -plaintext localhost:5050 grpc.health.v1.Health/Check
curl -s localhost:9090/metrics | grep grpc_server
```

## Shutdown

On SIGTERM or SIGINT (`cmd/server/main.go`):

1. the server logs `shutdown signal received, draining` and calls `GracefulStop`: no new calls are accepted and the running `PlaceOrder` handlers are waited for, also those whose caller has already gone;
2. after 60 s (`drainTimeout`) the connections that are left are closed with `Stop` (a handler that is still running then is not interrupted: the process ends when it returns, or when it is killed);
3. if Kafka is on, the producer is flushed and closed, bounded by 4 s (`obs.DefaultShutdownTimeout`);
4. telemetry and profiles are flushed, bounded by the same 4 s.

**What the drain covers.** Once a card charge has started, `PlaceOrder` can take up to **58 s** when every backend answers at the last moment (`checkout.PostChargeBudget`, computed from the time limits): two charges and their status calls (17 s), three voids with their pauses (12 s), releasing the stock (19 s) and `FailOrder` (10 s). The paid paths are shorter (at most 55.5 s). With healthy backends an order takes well under a second.

**Pod setting:** `terminationGracePeriodSeconds: 75` = preStop sleep 5 + drain 60 + 4 + 4 + 2 margin (at least 70 without a preStop sleep). The Helm chart sets 30 today, which cuts a slow order off: it has to be raised with this release. Compose needs `stop_grace_period: 70s`. A test in `cmd/server` keeps drain, budget and grace period together, and a test shows that `GracefulStop` waits for the work of a caller that left; a stop of a real pod with a slow charge in flight was not run.

## Scaling and replicas

- Stateless. Several replicas are safe in principle; each outbound gRPC connection is pinned to one backend pod (`pick_first`), and so is each inbound connection from the frontend.
- Idempotency (`idempotency_key`) works across replicas only against an order-service that sends `Order.created` in the `CreateOrder` answer; see [Known limitations](limitations.md).
- Resources used in the local stack are in [Kubernetes](kubernetes.md). More than one replica was not run.

## Failure behaviour

| Failure | Behaviour |
|---|---|
| A downstream service is down at start | the service starts and reports `SERVING`; calls fail per request |
| Cart, catalog, currency or shipping quote fails or times out (3 s each, 5 s together) | `PlaceOrder` fails before the charge, nothing to undo |
| `ORDER_SERVICE_ADDR` set and `CreateOrder` fails | `UNAVAILABLE` (or `INTERNAL` for a contract error), nothing charged |
| `INVENTORY_SERVICE_ADDR` set and `Reserve` fails | `UNAVAILABLE` or `FAILED_PRECONDITION` (out of stock), order marked `FAILED`, nothing charged |
| `Charge` is declined or otherwise took nothing | stock released, order marked `FAILED`, nothing shipped |
| `Charge` has no clear answer | `GetChargeStatus`, then go on, charge again under the same key, or `VoidCharge`, see [Charging](api.md#charging) |
| `VoidCharge` never answers (payment-service or its database down) | stock released, order stays `PENDING`; error log `CHARGE UNRESOLVED order=<id>` |
| `ShipOrder` fails | one `Refund`, then `Release`, then `FailOrder`; the message says whether the refund went through |
| `Commit` fails 3 times | order goes on; error log `STOCK NOT COMMITTED order=<id>` |
| `ConfirmOrder` fails 3 times | order goes on and stays `PENDING`; error log `ORDER NOT CONFIRMED order=<id>` |
| Kafka down or slow | order goes on; error log `EVENT NOT PUBLISHED order=<id>`; no confirmation mail (email-service is not called when Kafka is on) |
| Handler panic | turned into `INTERNAL` by a recovery interceptor, the process keeps running |
| Collector unreachable | telemetry export fails in the background; start-up does not wait for it |

## Runbook

| Symptom | Check |
|---|---|
| `UNAVAILABLE ... temporarily unavailable` | the named service (`cart`, `product`, `currency`, `shipping`, `payment`, `order`, `stock check`); its health and the `*_ADDR` variable |
| Customer charged, shipping failed, "refund is pending" | the error log line with the transaction id; refund it in payment-service by hand |
| `CHARGE UNRESOLVED order=<id>` | once payment-service works again, call `PaymentService/VoidCharge` with `idempotency_key` = the order id: `OK` means no money is held (`REFUNDED`: it had been taken and is now given back) and nothing can be charged under the order any more. Then mark the order failed in order-service (`FailOrder`) |
| `CHARGE KEY REUSED` / `CHARGE POSSIBLY TAKEN TWICE` | compare the payments of the order id in payment-service (log and `GetChargeStatus`) with the order; refund by hand what is too much |
| Order stuck `PENDING` in order-service | search the log for `ORDER NOT CONFIRMED order=<id>`; its idempotency key answers `ABORTED` until fixed by hand |
| Stock not released or committed | search for `STOCK NOT RELEASED` / `STOCK NOT COMMITTED`; the reservation expires with inventory-service's TTL |
| No confirmation mail with Kafka on | search for `EVENT NOT PUBLISHED`; nothing re-publishes the event. The error says what to check (missing topic, password, certificate, rights) |
| Process exits at start | one JSON error line, for example `failed to listen on port ...` |

There is no dashboard or alert rule for this service in the repository yet (the dashboards are an open task).
