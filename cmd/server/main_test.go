package main

import (
	"testing"
	"time"

	"checkout-service/internal/checkout"
	"checkout-service/internal/obs"
)

// The drain must cover everything PlaceOrder still does after it has started a charge, and the whole shutdown must fit
// the grace period that docs/operations.md and docs/kubernetes.md ask of the pod: preStop sleep, drain, Kafka producer
// flush and telemetry flush (both bounded by obs.DefaultShutdownTimeout), and 2 s of margin. Change them together.
func TestShutdownBudgets(t *testing.T) {
	const (
		documentedBudget = 58 * time.Second
		documentedGrace  = 75 * time.Second
		preStop          = 5 * time.Second
		margin           = 2 * time.Second
	)
	budget := checkout.PostChargeBudget()
	if budget != documentedBudget {
		t.Errorf("PostChargeBudget = %s, the documentation says %s", budget, documentedBudget)
	}
	if drainTimeout < budget {
		t.Errorf("drainTimeout %s is shorter than the work after a charge can take (%s)", drainTimeout, budget)
	}
	if worst := preStop + drainTimeout + 2*obs.DefaultShutdownTimeout + margin; worst > documentedGrace {
		t.Errorf("worst-case shutdown %s exceeds the documented grace period %s", worst, documentedGrace)
	}
}
