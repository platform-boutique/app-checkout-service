# 5. One charge per order, and an unclear charge is settled before the order fails

Status: accepted (2026-12-04; platform task P1-14).

## Context

A `Charge` that timed out or lost its connection was handled like a decline: the stock was released and the order marked `FAILED`, although the money might have been taken and nothing could find that later. A card could be charged although the caller had only a moment left, and the shutdown drain of 15 s was shorter than the work after a charge. payment-service now offers an idempotency key, `GetChargeStatus` and `VoidCharge`.

## Decision

- Every `Charge` carries `idempotency_key` = the order id. Never the session id: payment-service stores and logs the key.
- No `Charge` is sent while less than 6 s of the request are left; the stages before it share one budget of 5 s.
- A charge without a clear answer is settled as payment-service's contract says (table in [API](../api.md#charging)). `GetChargeStatus` and `VoidCharge` run detached from the caller. `NOT_RECORDED` allows one more `Charge` under the same key; an order is marked `FAILED` only after `VoidCharge` answered `OK` (3 attempts).
- When `VoidCharge` never answers, the stock is released, the order stays `PENDING` and `CHARGE UNRESOLVED` is logged.
  The caller gets `ABORTED` with the note (decided 2026-12-22), not the code of the failed charge: `UNAVAILABLE` invites a retry, and a retry from a new form carries a new key and could charge twice. The frontend shows "your order is being processed" for `ABORTED` and does not retry.
- Against a payment-service without charge records (`UNIMPLEMENTED`, `charge_records_disabled`) the order fails as before.
- `Charge` gets 5.5 s, status and void 3 s each, `Refund` 4.5 s: just above what payment-service can take with its default `DB_TIMEOUT_MS` of 2 s.
- The cart is emptied detached from the caller. The shutdown drain is 60 s, above the 58 s the work after a charge can take; the pod needs `terminationGracePeriodSeconds: 75`.

Rejected: keeping the 10 s time limits (they leave no room to ask and give the money back within a request); failing an order after `NOT_RECORDED` alone (a charge on its way could still be written); a background job that settles unresolved charges (checkout has no storage of its own to remember them).

## Consequences

- With payment-service unreachable, orders stay `PENDING` instead of `FAILED`, although usually nothing was charged; they need a person ([runbook](../operations.md#runbook)).
- A request with a sick payment-service can run far longer than the caller waits (the work goes on detached), which the drain and the grace period have to allow for.
- The protection needs every payment-service replica to run a release with the keys: payment-service is released first.
- `Commit` and `ConfirmOrder` retries are still made inside the request, and `Refund` is still tried once.
