package checkout

import (
	"context"
	"fmt"
	"strings"
	"time"

	pb "checkout-service/proto"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The charge, and what happens when its outcome is unclear. The contract is payment-service's (docs/api.md there,
// "Rules for the caller"). Every Charge carries idempotency_key = the order id, so payment-service charges at most once
// per order, and a Charge that ended without a clear answer can be asked about:
//
//	not enough of the request left (minChargeBudget)  -> no Charge at all
//	OK                                                -> paid
//	INVALID_ARGUMENT, card_declined,
//	insufficient_funds, UNAVAILABLE processing_error  -> this call took nothing (VoidCharge if an earlier attempt was unclear)
//	charge_voided, charge_refunded                    -> no money is held, the key is used up
//	ALREADY_EXISTS idempotency_key_reused             -> a bug: alert, no retry, the order stays PENDING
//	anything else: UNCLEAR -> GetChargeStatus
//	    CHARGED                                       -> paid; VoidCharge if the caller is not waiting any more
//	    REFUNDED, VOIDED                              -> no money is held
//	    NOT_RECORDED (not final)                      -> Charge again with the same key if there is time, else VoidCharge
//	    error, unknown state                          -> VoidCharge
//	    UNIMPLEMENTED, charge_records_disabled        -> a payment-service without charge records: nothing can be
//	                                                     concluded, the order fails as it did before keys existed
//
// An order with an unclear charge is failed only after VoidCharge answered OK (voidAttempts tries). If it never does,
// the order is neither paid nor unpaid: it stays PENDING and CHARGE UNRESOLVED is logged for manual follow-up.
// GetChargeStatus and VoidCharge run on a context detached from the caller's.

const (
	// chargeAttempts is the most Charge calls of one order: the second only after GetChargeStatus said NOT_RECORDED.
	chargeAttempts = 2
	// voidAttempts is the number of tries of VoidCharge.
	voidAttempts = 3
)

var (
	// voidBackoff is the pause before the 2nd and 3rd attempt of VoidCharge (a variable so tests are fast).
	voidBackoff = []time.Duration{1 * time.Second, 2 * time.Second}
	// minShipBudget is what must be left of the request to go on with an order whose charge turned out to have
	// happened; with less (or a caller that left) the money is given back.
	minShipBudget = 1 * time.Second
)

// The reasons payment-service puts in front of its status messages ("<reason>: <text>").
const (
	reasonCardDeclined      = "card_declined"
	reasonInsufficientFunds = "insufficient_funds"
	reasonProcessingError   = "processing_error"
	reasonChargeVoided      = "charge_voided"
	reasonChargeRefunded    = "charge_refunded"
	reasonKeyReused         = "idempotency_key_reused"
	reasonRecordsDisabled   = "charge_records_disabled"
)

const refundedNote = "your payment has been refunded"

// unclearChargesTotal counts the orders whose charge once had no clear answer, by how it ended.
var unclearChargesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "checkout_unclear_charges_total",
	Help: "Orders with an unclear charge by how it ended: paid, released (no money held), unsupported (payment-service without charge records), unresolved (money may be held, follow up by hand).",
}, []string{"result"})

func init() {
	for _, r := range []string{"paid", "released", "unsupported", "unresolved"} {
		unclearChargesTotal.WithLabelValues(r)
	}
}

// chargeFailure says why an order was not paid.
type chargeFailure struct {
	cause error  // the error of the charge; with notStarted the status PlaceOrder returns as it is
	note  string // appended to the message, "" for none
	// notStarted: no Charge was sent.
	notStarted bool
	// unresolved: money may be held under the order's key. The order must not be marked FAILED.
	unresolved bool
}

// status is the error PlaceOrder returns.
func (f *chargeFailure) status() error {
	if f.notStarted {
		return f.cause
	}
	st := toStatus(f.cause)
	if f.unresolved && f.note != "" {
		// Only the note, and ABORTED ("do not place it again", the same code as an order already in flight): the code of the
		// failed charge, typically UNAVAILABLE, makes a caller retry, and a new form carries a new key and would charge twice.
		return status.Error(codes.Aborted, f.note)
	}
	if f.note != "" {
		st = withNote(st, f.note)
	}
	return st
}

// chargeVerdict is what the error of one Charge call says about the money.
type chargeVerdict int

const (
	verdictUnclear     chargeVerdict = iota // nothing can be concluded
	verdictTookNothing                      // this call took nothing
	verdictKeyClosed                        // no money is held under the key and it is used up
	verdictKeyReused                        // the key holds a charge of another amount
)

func paymentReason(st *status.Status) string {
	reason, _, found := strings.Cut(st.Message(), ": ")
	if !found {
		return ""
	}
	return reason
}

func judgeCharge(err error) chargeVerdict {
	st, ok := status.FromError(err)
	if !ok {
		return verdictUnclear
	}
	reason := paymentReason(st)
	switch st.Code() {
	case codes.InvalidArgument, codes.Unimplemented:
		return verdictTookNothing
	case codes.FailedPrecondition:
		switch reason {
		case reasonCardDeclined, reasonInsufficientFunds:
			return verdictTookNothing
		case reasonChargeVoided, reasonChargeRefunded:
			return verdictKeyClosed
		}
	case codes.Unavailable:
		if reason == reasonProcessingError {
			return verdictTookNothing
		}
	case codes.AlreadyExists:
		if reason == reasonKeyReused {
			return verdictKeyReused
		}
	}
	return verdictUnclear
}

// noChargeRecords reports the answer of a payment-service that cannot tell anything about a key: an older release
// (UNIMPLEMENTED) or one without a database.
func noChargeRecords(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.Unimplemented || (st.Code() == codes.FailedPrecondition && paymentReason(st) == reasonRecordsDisabled)
}

// timeLeftFor reports whether ctx is alive and has at least d left (a context without a deadline has).
func timeLeftFor(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	deadline, ok := ctx.Deadline()
	return !ok || time.Until(deadline) >= d
}

// errNoTimeToCharge is the answer when so little of the request is left that a charge could not finish.
func errNoTimeToCharge(ctx context.Context) error {
	if ctx.Err() == context.Canceled {
		return status.Error(codes.Canceled, "request canceled")
	}
	return status.Error(codes.Unavailable, "there was not enough time left to take the payment, you have not been charged, please retry")
}

// chargeOrder takes the money for an order. It returns the transaction id of a paid order, or why it is not paid.
// It counts the outcome in checkout_payments_total, once per order that reached the charge.
func (s *Service) chargeOrder(ctx context.Context, orderID string, amount *pb.Money, card *pb.CreditCardInfo) (string, *chargeFailure) {
	fields := log.WithContext(ctx).WithField("order_id", orderID)
	if !timeLeftFor(ctx, minChargeBudget) {
		left := time.Duration(0)
		if deadline, ok := ctx.Deadline(); ok {
			left = time.Until(deadline)
		}
		fields.WithField("remaining_ms", left.Milliseconds()).Warnf("[PlaceOrder] not charging: less than %s of the request is left", minChargeBudget)
		trace.SpanFromContext(ctx).SetAttributes(attrOutcome.String("not_started"))
		return "", &chargeFailure{cause: errNoTimeToCharge(ctx), notStarted: true}
	}
	txID, failure := s.charge(ctx, orderID, amount, card)
	if failure != nil {
		paymentsTotal.WithLabelValues(chargeOutcome(failure.cause)).Inc()
		return "", failure
	}
	paymentsTotal.WithLabelValues(chargeOutcome(nil)).Inc()
	return txID, nil
}

func (s *Service) charge(ctx context.Context, orderID string, amount *pb.Money, card *pb.CreditCardInfo) (string, *chargeFailure) {
	fields := log.WithContext(ctx).WithField("order_id", orderID)
	var (
		unclear  bool // an earlier attempt ended without a clear answer
		answered bool // GetChargeStatus has answered OK: this payment-service keeps records
	)
	for attempt := 1; ; attempt++ {
		resp, err := s.chargeCard(ctx, orderID, amount, card)
		if err == nil {
			if unclear {
				unclearChargesTotal.WithLabelValues("paid").Inc()
				if !resp.GetIdempotencyRecorded() {
					fields.WithField("transaction_id", resp.GetTransactionId()).Error("CHARGE POSSIBLY TAKEN TWICE: a repeated charge was answered by a payment-service that did not record it, check the payments of this order")
				}
			}
			if !resp.GetIdempotencyRecorded() {
				fields.WithField("transaction_id", resp.GetTransactionId()).Info("payment is not recorded under the order id: a repeat of the charge would not be recognised")
			}
			return resp.GetTransactionId(), nil
		}
		cause := newCallError("payment", fmt.Errorf("could not charge the card: %w", err))

		switch judgeCharge(err) {
		case verdictTookNothing:
			if !unclear {
				return "", &chargeFailure{cause: cause}
			}
			return "", s.closeCharge(ctx, orderID, cause, answered)
		case verdictKeyClosed:
			if unclear {
				unclearChargesTotal.WithLabelValues("released").Inc()
			}
			return "", &chargeFailure{cause: cause}
		case verdictKeyReused:
			fields.WithError(err).Error("CHARGE KEY REUSED: payment-service holds a charge of another amount under this order id (checkout bug), the order stays PENDING and needs manual follow-up")
			unclearChargesTotal.WithLabelValues("unresolved").Inc()
			return "", &chargeFailure{cause: cause, unresolved: true}
		}

		unclear = true
		fields.WithError(err).Warn("[PlaceOrder] the outcome of the charge is unclear, asking payment-service")
		st, statusErr := s.chargeStatus(ctx, orderID)
		if statusErr != nil {
			if noChargeRecords(statusErr) && !answered {
				return "", asBeforeKeys(ctx, orderID, cause)
			}
			fields.WithError(statusErr).Warn("[PlaceOrder] GetChargeStatus failed")
			return "", s.closeCharge(ctx, orderID, cause, answered)
		}
		answered = true
		switch st.GetState() {
		case pb.ChargeState_CHARGE_STATE_CHARGED:
			if st.GetTransactionId() != "" && timeLeftFor(ctx, minShipBudget) {
				fields.WithField("transaction_id", st.GetTransactionId()).Info("[PlaceOrder] the charge had gone through, going on")
				unclearChargesTotal.WithLabelValues("paid").Inc()
				return st.GetTransactionId(), nil
			}
			fields.WithField("transaction_id", st.GetTransactionId()).Warn("[PlaceOrder] the charge had gone through but the caller is not waiting any more, giving the money back")
		case pb.ChargeState_CHARGE_STATE_REFUNDED:
			unclearChargesTotal.WithLabelValues("released").Inc()
			return "", &chargeFailure{cause: cause, note: refundedNote}
		case pb.ChargeState_CHARGE_STATE_VOIDED:
			unclearChargesTotal.WithLabelValues("released").Inc()
			return "", &chargeFailure{cause: cause}
		case pb.ChargeState_CHARGE_STATE_NOT_RECORDED:
			if attempt < chargeAttempts && timeLeftFor(ctx, minChargeBudget) {
				fields.Info("[PlaceOrder] nothing recorded yet, charging again with the same key")
				continue
			}
		}
		return "", s.closeCharge(ctx, orderID, cause, answered)
	}
}

// asBeforeKeys ends an unclear charge against a payment-service without charge records: the order fails with the
// error of the charge, as it did before checkout sent keys. Whether money was taken is unknown.
func asBeforeKeys(ctx context.Context, orderID string, cause error) *chargeFailure {
	log.WithContext(ctx).WithField("order_id", orderID).Warn("[PlaceOrder] payment-service keeps no charge records, the outcome of the charge stays unknown; failing the order")
	unclearChargesTotal.WithLabelValues("unsupported").Inc()
	return &chargeFailure{cause: cause}
}

func (s *Service) chargeCard(ctx context.Context, orderID string, amount *pb.Money, card *pb.CreditCardInfo) (*pb.ChargeResponse, error) {
	ctx, cancel := withTimeout(ctx, chargeTimeout)
	defer cancel()
	// The key is the order id: never the session id or anything else that is a credential (payment-service logs it).
	return pb.NewPaymentServiceClient(s.PaymentConn).Charge(ctx, &pb.ChargeRequest{
		Amount:         amount,
		CreditCard:     card,
		IdempotencyKey: orderID,
	})
}

// chargeStatus asks what is recorded under the order's key, whether or not the caller is still there.
func (s *Service) chargeStatus(ctx context.Context, orderID string) (*pb.ChargeStatusResponse, error) {
	ctx, span, endStep := startStep(ctx, "check_charge", orderID, false)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chargeCheckTimeout)
	defer cancel()
	resp, err := pb.NewPaymentServiceClient(s.PaymentConn).GetChargeStatus(ctx, &pb.GetChargeStatusRequest{IdempotencyKey: orderID})
	if err == nil {
		span.SetAttributes(attrOutcome.String(resp.GetState().String()))
	}
	endStep(err)
	return resp, err
}

// closeCharge makes sure no money is held for an order that is about to fail: VoidCharge until it answers OK, at most
// voidAttempts times, detached from the caller. answered says that this payment-service has shown that it keeps records.
func (s *Service) closeCharge(ctx context.Context, orderID string, cause error, answered bool) *chargeFailure {
	ctx, span, endStep := startStep(ctx, "void_charge", orderID, true)
	ctx = context.WithoutCancel(ctx)
	var resp *pb.ChargeStatusResponse
	attempts := 0
	err := retry(voidAttempts, voidBackoff, func() error {
		attempts++
		actx, cancel := context.WithTimeout(ctx, chargeCheckTimeout)
		defer cancel()
		var err error
		resp, err = pb.NewPaymentServiceClient(s.PaymentConn).VoidCharge(actx, &pb.VoidChargeRequest{IdempotencyKey: orderID})
		return err
	}, func(err error) bool {
		return status.Code(err) != codes.InvalidArgument && (answered || !noChargeRecords(err))
	})
	span.SetAttributes(attrAttempts.Int(attempts))
	if err == nil {
		span.SetAttributes(attrOutcome.String(resp.GetState().String()))
	}
	endStep(err)
	fields := log.WithContext(ctx).WithField("order_id", orderID)
	switch {
	case err == nil:
		unclearChargesTotal.WithLabelValues("released").Inc()
		failure := &chargeFailure{cause: cause}
		if resp.GetState() == pb.ChargeState_CHARGE_STATE_REFUNDED {
			failure.note = refundedNote
			fields.WithFields(logrus.Fields{"transaction_id": resp.GetTransactionId(), "refund_id": resp.GetRefundId()}).Info("charge voided: it had gone through and is refunded")
		} else {
			fields.Info("charge voided: nothing was taken")
		}
		return failure
	case noChargeRecords(err) && !answered:
		return asBeforeKeys(ctx, orderID, cause)
	}
	unclearChargesTotal.WithLabelValues("unresolved").Inc()
	fields.WithError(err).Errorf("CHARGE UNRESOLVED order=%s: the outcome of the charge is unknown and VoidCharge did not succeed (%d attempts); the order stays PENDING, check the charge with the order id as idempotency key", orderID, attempts)
	return &chargeFailure{
		cause:      cause,
		note:       fmt.Sprintf("we could not confirm whether your payment (reference %s) was taken", orderID),
		unresolved: true,
	}
}
