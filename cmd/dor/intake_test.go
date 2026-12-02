package main

import (
	"context"
	"testing"

	"github.com/ankojh/dor/internal/budget"
	"github.com/ankojh/dor/internal/intake"
)

// Paused intake must refuse every jev call before any money is reserved, and
// resuming must hand admission back to the real budget.
func TestPausableBudgetRefusesJevWhilePaused(t *testing.T) {
	ctx := context.Background()
	t.Cleanup(func() { _ = intake.Set(ctx, false) })
	b := pausableBudget{jevTestBudget()}
	req := budget.Request{API: "jev", Priority: budget.PriorityDefault, EstimatedInputTokens: 800, EstimatedUSD: 0.0001}

	if err := intake.Set(ctx, true); err != nil {
		t.Fatal(err)
	}
	verdict, err := b.Check(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if verdict.Allowed || verdict.Reservation != nil {
		t.Fatalf("paused intake admitted a jev call: %+v", verdict)
	}

	if err := intake.Set(ctx, false); err != nil {
		t.Fatal(err)
	}
	verdict, err = b.Check(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !verdict.Allowed {
		t.Fatalf("resumed intake still refused jev: %+v", verdict)
	}
}
