package queue

import (
	"sort"
	"sync"
	"time"

	"livemig/internal/estimate"
)

// Item is one queued migration request.
type Item struct {
	// VMID and names identify the work; the controller is chosen by the
	// orchestrator because source/target nodes differ per VM.
	VMID       int
	VMName     string
	SourceNode string
	TargetNode string
	EnqueuedAt time.Time
	// Prediction is computed at enqueue time from a live dirty-rate
	// sample, so the queue can order by predicted downtime.
	Prediction estimate.Prediction
	// CrashPlan carries the self-test fault injection through the queue.
	CrashKey string
	// Index keeps the sort stable for equal predictions (FIFO tie-break).
	seq int
}

// Queue is a priority queue: smallest predicted downtime migrates first
// (requirement: queue several VMs, order by estimated stop time).
type Queue struct {
	mu    sync.Mutex
	items []*Item
	seq   int
	// history keeps finished item ids for the UI's queue panel.
	done []string
}

// New creates an empty migration queue.
func New() *Queue { return &Queue{} }

// Enqueue adds a migration request and re-sorts.
func (q *Queue) Enqueue(it *Item) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seq++
	it.seq = q.seq
	it.EnqueuedAt = time.Now()
	q.items = append(q.items, it)
	q.sortLocked()
}

// Pop removes and returns the highest-priority item, or nil if empty.
func (q *Queue) Pop() *Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil
	}
	it := q.items[0]
	q.items = q.items[1:]
	return it
}

// Len returns the number of waiting items.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// List returns a snapshot of waiting items in priority order.
func (q *Queue) List() []Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Item, 0, len(q.items))
	for _, it := range q.items {
		out = append(out, *it)
	}
	return out
}

// MarkDone records a finished migration id for the UI.
func (q *Queue) MarkDone(vmName string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.done = append(q.done, vmName)
}

// DoneHistory returns the finished names.
func (q *Queue) DoneHistory() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]string, len(q.done))
	copy(out, q.done)
	return out
}

// sortLocked orders by predicted downtime, then enqueue order (FIFO).
func (q *Queue) sortLocked() {
	sort.SliceStable(q.items, func(i, j int) bool {
		a, b := q.items[i], q.items[j]
		if a.Prediction.EstimatedDowntime != b.Prediction.EstimatedDowntime {
			return a.Prediction.EstimatedDowntime < b.Prediction.EstimatedDowntime
		}
		return a.seq < b.seq
	})
}
