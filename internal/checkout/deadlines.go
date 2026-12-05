package checkout

import (
	"context"
	"time"
)

// Deadlines of the outgoing calls that run on the caller's context (CODE-05). The effective
// deadline is the EARLIER of this bound and the caller's own (the frontend gives PlaceOrder 15 s),
// so a bound never extends a caller's deadline; it only stops a hung backend from holding a
// request (and a goroutine) until the caller gives up, or forever when the caller set none.
// Calls that run on a detached context have their own bounds (orders.go, inventory.go).
//
// Variables, not constants, so that tests can shrink them; nothing else writes them.
var (
	// prepareTimeout is the one budget of everything that prices an order (cart, products, conversions,
	// shipping quote): five calls in a row could otherwise use up the caller's 15 s before the charge.
	prepareTimeout = 5 * time.Second
	// minChargeBudget is what must be left of the request for the card to be charged at all: a whole
	// chargeTimeout plus a moment for what follows. With less, nothing is charged (see charge.go).
	minChargeBudget = 6 * time.Second
	// readTimeout: cart GetCart/EmptyCart, catalog GetProduct, currency Convert, shipping GetQuote.
	// Same budget as the frontend gives these backends (3 s).
	readTimeout = 3 * time.Second
	// chargeTimeout: payment Charge. payment-service's slowest charge takes about 5 s (a 2 s look at its
	// records, then the 3 s the processing-error card hangs; a successful one at most 4 s: 2 s read and 2 s
	// write, with its default DB_TIMEOUT_MS). A charge that times out is unclear: see charge.go.
	chargeTimeout = 5500 * time.Millisecond
	// chargeCheckTimeout: one GetChargeStatus or VoidCharge (payment answers within DB_TIMEOUT_MS, 2 s).
	// Detached from the caller.
	chargeCheckTimeout = 3 * time.Second
	// refundTimeout: payment Refund (at most 4 s there: 2 s read, 2 s write). The refund runs detached from
	// the caller, so a caller that gave up (or whose deadline was used up by the failed shipment) does not
	// leave the customer charged.
	refundTimeout = 4500 * time.Millisecond
	// shipTimeout: shipping ShipOrder (a write; its failure triggers the refund).
	shipTimeout = 5 * time.Second
	// emailTimeout: email-service SendOrderConfirmation (only when Kafka is off); best effort.
	emailTimeout = 5 * time.Second
)

// withTimeout derives the context of one outgoing call.
func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}
