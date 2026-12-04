package checkout

import (
	"context"
	"fmt"
	"strings"
	"testing"

	pb "checkout-service/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The same value as the frontend writes for this session id (sessionFingerprint in its middleware).
func TestSessionFingerprint(t *testing.T) {
	if got := sessionFingerprint("12345678-1234-1234-1234-123456789123"); got != "6152984a" {
		t.Errorf("fingerprint = %q", got)
	}
}

// OB-13: no log line and no span of a checkout, failed or successful, with or without an idempotency key, holds the
// session id (PlaceOrderRequest.user_id).
func TestPlaceOrder_SessionIDInNoLogLineAndNoSpan(t *testing.T) {
	const session = "5e55104e-0000-4000-8000-c0ffee000001"
	logs := captureLogs(t)
	rec := recordSpans(t)

	for _, shipErr := range []error{nil, status.Error(codes.Unavailable, "carrier down")} {
		m := sagaMocks()
		m.shipping.shipErr = shipErr
		svc, cleanup := startMockServers(t, m)
		for _, key := range []string{"", "key-1"} {
			_, _ = svc.PlaceOrder(context.Background(), &pb.PlaceOrderRequest{
				UserId: session, UserCurrency: "USD", Address: defaultAddress(), Email: "user@example.com",
				CreditCard: defaultCard(), IdempotencyKey: key,
			})
		}
		cleanup()
	}

	if !strings.Contains(logs.String(), `"session":"`+sessionFingerprint(session)+`"`) &&
		!strings.Contains(logs.String(), "session="+sessionFingerprint(session)) {
		t.Errorf("the fingerprint is not logged:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), session) {
		t.Errorf("the session id is in the log:\n%s", logs.String())
	}
	spans := rec.Ended()
	if len(spans) == 0 {
		t.Fatal("no spans recorded")
	}
	for _, s := range spans {
		dump := s.Name() + " " + s.Status().Description
		attrs := s.Attributes()
		for _, e := range s.Events() {
			dump += " " + e.Name
			attrs = append(attrs, e.Attributes...)
		}
		for _, kv := range attrs {
			dump += fmt.Sprintf(" %s=%s", kv.Key, kv.Value.String())
		}
		if strings.Contains(dump, session) {
			t.Errorf("the session id is in span %q: %s", s.Name(), dump)
		}
	}
}
