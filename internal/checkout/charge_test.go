package checkout

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "checkout-service/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Fakes of payment-service's idempotency contract: what a Charge, a GetChargeStatus and a VoidCharge answer is
// scripted per call. The order, inventory, shipping and cart fakes show what checkout then does.

func init() { voidBackoff = []time.Duration{time.Millisecond, time.Millisecond} }

// chargeStep is the answer to one Charge call.
type chargeStep struct {
	err      error
	unlisted bool          // OK with idempotency_recorded=false
	hang     bool          // answers only when the caller's context ends
	before   func()        // runs when the call arrives
	delay    time.Duration // answers this long after arriving (ignoring the caller)
}

// keyStep is the answer to one GetChargeStatus or VoidCharge call.
type keyStep struct {
	state pb.ChargeState
	err   error
	hang  bool
}

var (
	cut          = chargeStep{err: status.Error(codes.Unavailable, "connection reset")}
	ok           = chargeStep{}
	declined     = status.Error(codes.FailedPrecondition, "card_declined: Your card (ending 0002) was declined by the issuer")
	noFunds      = status.Error(codes.FailedPrecondition, "insufficient_funds: Your card (ending 9995) has insufficient funds")
	badCard      = status.Error(codes.InvalidArgument, "invalid_card: Credit card info is invalid")
	processing   = status.Error(codes.Unavailable, "processing_error: The payment processor could not complete the charge; please retry")
	storeDown    = status.Error(codes.Unavailable, "payment_store_unavailable: The payment records are not available; the outcome of this call is unknown")
	disabled     = status.Error(codes.FailedPrecondition, "charge_records_disabled: this payment-service keeps no charge records (DATABASE_URL is not set)")
	older        = status.Error(codes.Unimplemented, "The server does not implement this method")
	keyVoided    = status.Error(codes.FailedPrecondition, "charge_voided: this idempotency key was voided; nothing can be charged under it")
	keyRefunded  = status.Error(codes.FailedPrecondition, "charge_refunded: the charge of this idempotency key was refunded; use a new key to charge again")
	keyReused    = status.Error(codes.AlreadyExists, "idempotency_key_reused: this idempotency key was used for a charge of a different amount")
	notRecorded  = keyStep{state: pb.ChargeState_CHARGE_STATE_NOT_RECORDED}
	charged      = keyStep{state: pb.ChargeState_CHARGE_STATE_CHARGED}
	refunded     = keyStep{state: pb.ChargeState_CHARGE_STATE_REFUNDED}
	voided       = keyStep{state: pb.ChargeState_CHARGE_STATE_VOIDED}
	statusFailed = keyStep{err: storeDown}
)

// scripted is a payment fake: call n of a method gets step n, the last step repeats.
func scripted(charges []chargeStep, statuses, voids []keyStep) *mocks {
	m := sagaMocks()
	m.payment.chargeScript, m.payment.statusScript, m.payment.voidScript = charges, statuses, voids
	return m
}

func at[T any](script []T, n int) T { return script[min(n, len(script)-1)] }

type chargeCase struct {
	name     string
	charges  []chargeStep
	statuses []keyStep // nil: GetChargeStatus must not be called
	voids    []keyStep // nil: VoidCharge must not be called
	events   string    // the calls on order, inventory, payment and shipping
	code     codes.Code
	message  string // substring of the error message
	metric   string // checkout_unclear_charges_total result, "" = none
}

const (
	paidFlow     = "ShipOrder Commit ConfirmOrder"
	failedFlow   = "Release FailOrder"
	unclearStart = "CreateOrder Reserve Charge GetChargeStatus"
)

func chargeCases() []chargeCase {
	busy := "payment service is temporarily unavailable"
	return []chargeCase{
		{name: "paid and recorded", charges: []chargeStep{ok}, events: "CreateOrder Reserve Charge " + paidFlow},
		{name: "paid but not recorded", charges: []chargeStep{{unlisted: true}}, events: "CreateOrder Reserve Charge " + paidFlow},

		// This call took nothing: fail the order at once.
		{name: "declined", charges: []chargeStep{{err: declined}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.FailedPrecondition, message: "card declined: Your card (ending 0002)"},
		{name: "insufficient funds", charges: []chargeStep{{err: noFunds}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.FailedPrecondition, message: "insufficient funds"},
		{name: "invalid card", charges: []chargeStep{{err: badCard}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.InvalidArgument, message: "card rejected"},
		{name: "processing error", charges: []chargeStep{{err: processing}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.Unavailable, message: busy},
		{name: "key voided", charges: []chargeStep{{err: keyVoided}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.FailedPrecondition},
		{name: "key refunded", charges: []chargeStep{{err: keyRefunded}}, events: "CreateOrder Reserve Charge " + failedFlow, code: codes.FailedPrecondition},
		// A bug: no retry, no void, the order is not marked FAILED.
		{name: "key reused", charges: []chargeStep{{err: keyReused}}, events: "CreateOrder Reserve Charge Release", code: codes.Internal, metric: "unresolved"},

		// Unclear, GetChargeStatus decides.
		{name: "unclear, charged", charges: []chargeStep{cut}, statuses: []keyStep{charged}, events: unclearStart + " " + paidFlow, metric: "paid"},
		{name: "unclear internal error, charged", charges: []chargeStep{{err: status.Error(codes.Internal, "internal_error: unexpected payment failure")}}, statuses: []keyStep{charged}, events: unclearStart + " " + paidFlow, metric: "paid"},
		{name: "unclear, refunded", charges: []chargeStep{cut}, statuses: []keyStep{refunded}, events: unclearStart + " " + failedFlow, code: codes.Unavailable, message: "your payment has been refunded", metric: "released"},
		{name: "unclear, voided", charges: []chargeStep{cut}, statuses: []keyStep{voided}, events: unclearStart + " " + failedFlow, code: codes.Unavailable, message: busy, metric: "released"},
		{name: "unclear, not recorded, second charge paid", charges: []chargeStep{cut, ok}, statuses: []keyStep{notRecorded}, events: unclearStart + " Charge " + paidFlow, metric: "paid"},
		{name: "unclear, not recorded, second charge answered by a service without records", charges: []chargeStep{cut, {unlisted: true}}, statuses: []keyStep{notRecorded}, events: unclearStart + " Charge " + paidFlow, metric: "paid"},
		{name: "unclear, not recorded, then declined: void first", charges: []chargeStep{cut, {err: declined}}, statuses: []keyStep{notRecorded}, voids: []keyStep{voided}, events: unclearStart + " Charge VoidCharge " + failedFlow, code: codes.FailedPrecondition, message: "card declined", metric: "released"},
		{name: "unclear, not recorded, then processing error: void first", charges: []chargeStep{cut, {err: processing}}, statuses: []keyStep{notRecorded}, voids: []keyStep{refunded}, events: unclearStart + " Charge VoidCharge " + failedFlow, code: codes.Unavailable, message: "refunded", metric: "released"},
		{name: "unclear, not recorded, then key refunded", charges: []chargeStep{cut, {err: keyRefunded}}, statuses: []keyStep{notRecorded}, events: unclearStart + " Charge " + failedFlow, code: codes.FailedPrecondition, metric: "released"},
		{name: "unclear twice, then charged", charges: []chargeStep{cut}, statuses: []keyStep{notRecorded, charged}, events: unclearStart + " Charge GetChargeStatus " + paidFlow, metric: "paid"},
		{name: "unclear twice, never recorded: void", charges: []chargeStep{cut}, statuses: []keyStep{notRecorded}, voids: []keyStep{voided}, events: unclearStart + " Charge GetChargeStatus VoidCharge " + failedFlow, code: codes.Unavailable, message: busy, metric: "released"},
		{name: "unclear, status fails: void", charges: []chargeStep{cut}, statuses: []keyStep{statusFailed}, voids: []keyStep{voided}, events: unclearStart + " VoidCharge " + failedFlow, code: codes.Unavailable, metric: "released"},
		{name: "unclear, unknown state: void", charges: []chargeStep{cut}, statuses: []keyStep{{state: 99}}, voids: []keyStep{refunded}, events: unclearStart + " VoidCharge " + failedFlow, code: codes.Unavailable, message: "refunded", metric: "released"},
		{name: "void succeeds on the third attempt", charges: []chargeStep{cut}, statuses: []keyStep{statusFailed}, voids: []keyStep{statusFailed, statusFailed, voided}, events: unclearStart + " VoidCharge VoidCharge VoidCharge " + failedFlow, code: codes.Unavailable, metric: "released"},
		// Never answered: the order is neither paid nor unpaid. The stock goes back, the order stays PENDING.
		{name: "void never succeeds", charges: []chargeStep{cut}, statuses: []keyStep{statusFailed}, voids: []keyStep{statusFailed}, events: unclearStart + " VoidCharge VoidCharge VoidCharge Release", code: codes.Unavailable, message: "we could not confirm whether your payment", metric: "unresolved"},
		{name: "records seen, then an old replica: never fail the order", charges: []chargeStep{cut}, statuses: []keyStep{notRecorded, {err: older}}, voids: []keyStep{{err: older}}, events: unclearStart + " Charge GetChargeStatus VoidCharge VoidCharge VoidCharge Release", code: codes.Unavailable, metric: "unsupported"},

		// A payment-service without charge records: as before keys existed.
		{name: "unclear, older payment-service", charges: []chargeStep{cut}, statuses: []keyStep{{err: older}}, events: unclearStart + " " + failedFlow, code: codes.Unavailable, message: busy, metric: "unsupported"},
		{name: "unclear, records disabled", charges: []chargeStep{cut}, statuses: []keyStep{{err: disabled}}, events: unclearStart + " " + failedFlow, code: codes.Unavailable, message: busy, metric: "unsupported"},
		{name: "status fails, void says older", charges: []chargeStep{cut}, statuses: []keyStep{statusFailed}, voids: []keyStep{{err: older}}, events: unclearStart + " VoidCharge " + failedFlow, code: codes.Unavailable, message: busy, metric: "unsupported"},
		{name: "status fails, void says disabled", charges: []chargeStep{cut}, statuses: []keyStep{statusFailed}, voids: []keyStep{{err: disabled}}, events: unclearStart + " VoidCharge " + failedFlow, code: codes.Unavailable, message: busy, metric: "unsupported"},
	}
}

func TestCharge_EveryOutcome(t *testing.T) {
	for _, c := range chargeCases() {
		t.Run(c.name, func(t *testing.T) {
			// "records seen, then an old replica" ends unresolved, not unsupported
			if c.name == "records seen, then an old replica: never fail the order" {
				c.metric = "unresolved"
			}
			logs := captureLogs(t)
			m := scripted(c.charges, c.statuses, c.voids)
			svc, cleanup := startMockServers(t, m)
			defer cleanup()
			before := map[string]float64{}
			for _, r := range []string{"paid", "released", "unsupported", "unresolved"} {
				before[r] = counterValue(t, unclearChargesTotal.WithLabelValues(r))
			}

			resp, err := placeOrder(t, svc)

			assertEvents(t, m, strings.Fields(c.events)...)
			if status.Code(err) != c.code {
				t.Fatalf("err = %v, want code %v", err, c.code)
			}
			if c.message != "" && !strings.Contains(status.Convert(err).Message(), c.message) {
				t.Errorf("message %q does not contain %q", status.Convert(err).Message(), c.message)
			}
			for r, v := range before {
				want := 0.0
				if r == c.metric {
					want = 1
				}
				if d := counterValue(t, unclearChargesTotal.WithLabelValues(r)) - v; d != want {
					t.Errorf("unclear charges %q grew by %v, want %v", r, d, want)
				}
			}
			// Every call about the money carries the order id as the key, never the session id.
			orderID := m.orders.creates[0].GetOrderId()
			for _, key := range m.payment.keys() {
				if key != orderID || key == "user-1" {
					t.Errorf("idempotency key %q, want the order id %q", key, orderID)
				}
			}
			paid := strings.HasSuffix(c.events, paidFlow)
			if paid {
				if resp.GetOrder().GetOrderId() != orderID || m.orders.confirms[0].GetPaymentTransactionId() == "" {
					t.Errorf("confirm = %v", m.orders.confirms)
				}
				if m.cart.emptied() != 1 {
					t.Error("the cart of a paid order was not emptied")
				}
			} else if m.shipping.shipped() != 0 || m.cart.emptied() != 0 {
				t.Error("shipped or emptied the cart of an order that is not paid")
			}
			unresolved := c.metric == "unresolved"
			if unresolved && strings.Contains(status.Convert(err).Message(), "retry") {
				t.Errorf("an unresolved charge must not ask for a retry: %q", status.Convert(err).Message())
			}
			if got := strings.Contains(logs.String(), "CHARGE UNRESOLVED order="+orderID) || strings.Contains(logs.String(), "CHARGE KEY REUSED"); got != unresolved {
				t.Errorf("unresolved logged = %v, want %v:\n%s", got, unresolved, logs.String())
			}
			if double := strings.Contains(logs.String(), "CHARGE POSSIBLY TAKEN TWICE"); double != strings.Contains(c.name, "without records") {
				t.Errorf("possible double charge logged = %v", double)
			}
		})
	}
}

// Without order storage and inventory the same rules hold; the key is the random order id.
func TestCharge_UnclearWithoutOrderStorage(t *testing.T) {
	m := defaultMocks()
	m.payment.chargeScript, m.payment.statusScript = []chargeStep{cut}, []keyStep{charged}
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	resp, err := placeOrder(t, svc)

	if err != nil {
		t.Fatal(err)
	}
	for _, key := range m.payment.keys() {
		if key != resp.GetOrder().GetOrderId() {
			t.Errorf("key %q, want %q", key, resp.GetOrder().GetOrderId())
		}
	}
}

// The slow charge: it does not answer within chargeTimeout. checkout asks, learns that it went through and goes on.
func TestCharge_SlowCharge_CutOffThenCharged_OrderGoesThrough(t *testing.T) {
	setForTest(t, &chargeTimeout, 150*time.Millisecond)
	m := scripted([]chargeStep{{hang: true}}, []keyStep{charged}, nil)
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	if err := placeWithGuard(t, svc); err != nil {
		t.Fatal(err)
	}
	assertEvents(t, m, strings.Fields(unclearStart+" "+paidFlow)...)
}

// The caller gives up while the card is being charged: status and void still run (detached), the money goes back.
func TestCharge_CallerLeavesDuringCharge(t *testing.T) {
	cases := []struct {
		name   string
		status keyStep
		void   []keyStep
		events string
	}{
		{"it had gone through: given back", charged, []keyStep{refunded}, unclearStart + " VoidCharge " + failedFlow},
		{"nothing recorded yet: no second charge, void", notRecorded, []keyStep{voided}, unclearStart + " VoidCharge " + failedFlow},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := scripted([]chargeStep{{hang: true, before: cancel}}, []keyStep{c.status}, c.void)
			svc, cleanup := startMockServers(t, m)
			defer cleanup()

			_, err := placeOrderCtx(ctx, svc)

			if status.Code(err) != codes.Canceled {
				t.Errorf("err = %v, want Canceled", err)
			}
			assertEvents(t, m, strings.Fields(c.events)...)
		})
	}
}

// GetChargeStatus and VoidCharge have their own bound, detached from the caller's.
func TestCharge_StatusAndVoidAreBounded(t *testing.T) {
	setForTest(t, &chargeCheckTimeout, 150*time.Millisecond)
	m := scripted([]chargeStep{cut}, []keyStep{{hang: true}}, []keyStep{{hang: true}, voided})
	m.calls = &callLog{}
	svc, cleanup := startMockServers(t, m)
	defer cleanup()

	err := placeWithGuard(t, svc)

	assertStatus(t, err, codes.Unavailable, "payment service is temporarily unavailable")
	assertEvents(t, m, strings.Fields(unclearStart+" VoidCharge VoidCharge "+failedFlow)...)
	seen := 0
	for _, c := range m.calls.snapshot() {
		if c.method == "GetChargeStatus" || c.method == "VoidCharge" {
			seen++
			if !c.hasDL || c.remaining > chargeCheckTimeout {
				t.Errorf("%s: deadline %v %v", c.method, c.hasDL, c.remaining)
			}
		}
	}
	if seen == 0 {
		t.Error("no status or void call seen")
	}
}

// Too little of the request left: nothing is charged, the stock goes back, the order is FAILED and the message says
// that nothing was charged. With enough left the charge happens.
func TestCharge_NotStartedWithoutEnoughTimeLeft(t *testing.T) {
	m := sagaMocks()
	svc, cleanup := startMockServers(t, m)
	defer cleanup()
	short, cancel := context.WithTimeout(context.Background(), minChargeBudget-time.Second)
	defer cancel()

	_, err := placeOrderCtx(short, svc)

	assertStatus(t, err, codes.Unavailable, "you have not been charged")
	assertEvents(t, m, "CreateOrder", "Reserve", "Release", "FailOrder")
	if m.payment.charges() != 0 {
		t.Error("charged")
	}

	long, cancelLong := context.WithTimeout(context.Background(), minChargeBudget+30*time.Second)
	defer cancelLong()
	if _, err := placeOrderCtx(long, svc); err != nil {
		t.Fatal(err)
	}
}

// A second charge is only sent when it could finish: with the request nearly used up the key is voided instead.
func TestCharge_NoSecondChargeWithoutEnoughTimeLeft(t *testing.T) {
	setForTest(t, &minChargeBudget, 10*time.Second)
	m := scripted([]chargeStep{{err: cut.err, delay: 600 * time.Millisecond}}, []keyStep{notRecorded}, []keyStep{voided})
	svc, cleanup := startMockServers(t, m)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), minChargeBudget+500*time.Millisecond)
	defer cancel()

	_, err := placeOrderCtx(ctx, svc)

	assertStatus(t, err, codes.Unavailable, "payment service is temporarily unavailable")
	assertEvents(t, m, strings.Fields(unclearStart+" VoidCharge "+failedFlow)...)
}
