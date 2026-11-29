package queue

import (
	"testing"
	"time"

	"livemig/internal/estimate"
)

// TestPriorityByDowntime enforces requirement: multiple queued VMs are
// processed smallest predicted-downtime first, with FIFO tie-break.
func TestPriorityByDowntime(t *testing.T) {
	q := New()
	mk := func(name string, down time.Duration) *Item {
		return &Item{
			VMName:     name,
			Prediction: estimate.Prediction{EstimatedDowntime: down},
		}
	}
	q.Enqueue(mk("big", 100*time.Millisecond))
	q.Enqueue(mk("small", 5*time.Millisecond))
	q.Enqueue(mk("mid", 40*time.Millisecond))
	q.Enqueue(mk("small2", 5*time.Millisecond)) // tie: later enqueue

	want := []string{"small", "small2", "mid", "big"}
	for i, name := range want {
		it := q.Pop()
		if it == nil || it.VMName != name {
			t.Fatalf("position %d = %v, want %s", i, it, name)
		}
	}
	if q.Pop() != nil {
		t.Fatal("queue should be empty")
	}
}
