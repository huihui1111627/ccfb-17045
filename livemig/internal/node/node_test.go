package node

import (
	"testing"

	"livemig/internal/vm"
)

// TestExtraMemoryCap enforces requirement 1: migration-side buffering on
// the source node can never exceed the fixed cap, and reservations are
// returned correctly.
func TestExtraMemoryCap(t *testing.T) {
	limit := int64(4) * vm.PageSize
	n := New("n", limit)

	r1, err := n.AcquireExtra(2 * vm.PageSize)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	if _, err := n.AcquireExtra(3 * vm.PageSize); err == nil {
		t.Fatal("expected cap violation error, got nil")
	}
	r2, err := n.AcquireExtra(2 * vm.PageSize)
	if err != nil {
		t.Fatalf("second acquire within cap: %v", err)
	}
	cur, hw, gotLimit := n.ExtraMemory()
	if cur != limit {
		t.Fatalf("current = %d, want %d", cur, limit)
	}
	if hw != limit {
		t.Fatalf("high water = %d, want %d", hw, limit)
	}
	if gotLimit != limit {
		t.Fatalf("limit = %d, want %d", gotLimit, limit)
	}
	r1()
	r2()
	if cur, _, _ := n.ExtraMemory(); cur != 0 {
		t.Fatalf("after release current = %d, want 0", cur)
	}
}

// TestExtraMemoryRejectOversize ensures a single buffer larger than the
// cap is rejected rather than silently blowing the budget.
func TestExtraMemoryRejectOversize(t *testing.T) {
	n := New("n", vm.PageSize)
	if _, err := n.AcquireExtra(2 * vm.PageSize); err == nil {
		t.Fatal("oversize buffer should be rejected")
	}
}

// TestReleaseIsIdempotent guards against double-release corrupting the
// accounting (the migration path releases each batch exactly once).
func TestReleaseIsIdempotent(t *testing.T) {
	n := New("n", 4*vm.PageSize)
	r, err := n.AcquireExtra(vm.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	r()
	r() // must not drive the counter negative
	if cur, _, _ := n.ExtraMemory(); cur != 0 {
		t.Fatalf("current = %d, want 0 after idempotent release", cur)
	}
}
