package checkout

import "time"

// PostChargeBudget is the longest PlaceOrder can still run once it has started to charge a card, when every backend
// from then on only answers at the last moment. The shutdown drain must cover it: cutting that work off leaves a
// customer charged with an order that is neither shipped, refunded nor recorded. It is computed from the time limits
// themselves, so a change of one of them shows up here (and in the test of the drain in cmd/server).
//
// This work goes on when the caller has gone (most of it runs on detached contexts); gRPC's GracefulStop waits for
// the handlers, not for the connections.
func PostChargeBudget() time.Duration {
	// Two charges that end unclear, each asked about, then every VoidCharge attempt.
	asked := chargeAttempts * (chargeTimeout + chargeCheckTimeout)
	unclear := asked + retryBudget(voidAttempts, chargeCheckTimeout, voidBackoff)
	release := retryBudget(stockAttempts, stockTimeout, stockBackoff)

	notPaid := unclear + release + settleOrderTimeout
	// Paid only at the last answer, then either the shipment fails ...
	notShipped := shipTimeout + refundTimeout + release + settleOrderTimeout
	// ... or it works. The event and the direct confirmation email exclude each other.
	placed := shipTimeout +
		retryBudget(stockAttempts, commitTimeout, stockBackoff) +
		max(publishTimeout, emailTimeout) +
		retryBudget(confirmAttempts, confirmTimeout, confirmBackoff) +
		readTimeout // EmptyCart

	return max(notPaid, asked+max(notShipped, placed))
}

// retryBudget is the longest retry() takes when every attempt lasts perAttempt.
func retryBudget(attempts int, perAttempt time.Duration, backoff []time.Duration) time.Duration {
	total := time.Duration(attempts) * perAttempt
	for i := 1; i < attempts && len(backoff) > 0; i++ {
		total += backoff[min(i-1, len(backoff)-1)]
	}
	return total
}
