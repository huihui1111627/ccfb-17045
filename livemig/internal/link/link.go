package link

import (
	"sync"
	"time"
)

// Link simulates the network path between two nodes: bandwidth, latency
// and per-send scheduling. It is deliberately simple and deterministic
// enough for repeated self-tests: sending n bytes costs n/Bandwidth
// worth of simulated time, plus one fixed latency per batch.
type Link struct {
	mu        sync.Mutex
	Bandwidth int64         // bytes per second
	Latency   time.Duration // per batch
	// MinSleep keeps the demo clock visible while making tests fast:
	// simulated time below MinSleep is not slept at all.
	MinSleep time.Duration
	MaxSleep time.Duration

	BytesSent  int64
	Batches    int64
	TotalDelay time.Duration
}

// New creates a link with sensible demo defaults: 1 Gbit/s, 1ms latency.
func New(bandwidth int64, latency time.Duration) *Link {
	if bandwidth <= 0 {
		bandwidth = 125_000_000
	}
	return &Link{
		Bandwidth: bandwidth,
		Latency:   latency,
		MinSleep:  0,
		MaxSleep:  20 * time.Millisecond,
	}
}

// Send blocks for the time transferring n bytes should take and returns
// the delay applied and bytes accounted.
func (l *Link) Send(n int) (time.Duration, int) {
	if n <= 0 {
		return 0, 0
	}
	delay := time.Duration(float64(n) / float64(l.Bandwidth) * float64(time.Second))
	delay += l.Latency
	l.mu.Lock()
	minS, maxS := l.MinSleep, l.MaxSleep
	l.BytesSent += int64(n)
	l.Batches++
	l.TotalDelay += delay
	l.mu.Unlock()

	if maxS > 0 && delay > maxS {
		delay = maxS
	}
	if delay >= minS && delay > 0 {
		time.Sleep(delay)
	}
	return delay, n
}
func (l *Link) Snapshot() (bytes int64, batches int64, delay time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.BytesSent, l.Batches, l.TotalDelay
}
