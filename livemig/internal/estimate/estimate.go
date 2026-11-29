package estimate

import (
	"time"

	"livemig/internal/vm"
)

// Inputs is everything the pre-migration estimator needs.
type Inputs struct {
	ResidentPages int           // pages currently allocated
	PageSize      int           // bytes per page
	Bandwidth     int64         // link bytes/sec
	Latency       time.Duration // per round/batch
	// DirtyPagesPerMs is the measured dirty rate (distinct pages dirtied
	// per millisecond) taken from a live sampling window before migration.
	DirtyPagesPerMs float64
	MaxRounds       int // convergence guard
}

// Prediction is the estimate shown next to the real numbers afterwards.
type Prediction struct {
	Rounds             int           `json:"rounds"`
	TotalPages         int           `json:"totalPages"`
	TotalBytes         int64         `json:"totalBytes"`
	StopAndCopyPages   int           `json:"stopAndCopyPages"`
	StopAndCopyBytes   int64         `json:"stopAndCopyBytes"`
	EstimatedDowntime  time.Duration `json:"estimatedDowntime"`
	EstimatedTotalXfer time.Duration `json:"estimatedTotalTransferTime"`
	Converged          bool          `json:"converged"`
	// DirtyPerRound is the projected dirty count feeding each round.
	ProjectedDirty []int `json:"projectedDirty"`
}

// timeFor is the link time for moving n bytes, including one latency.
func timeFor(bytes int64, bw int64, latency time.Duration) time.Duration {
	if bytes <= 0 {
		return 0
	}
	return time.Duration(float64(bytes)/float64(bw)*float64(time.Second)) + latency
}

// Predict simulates the pre-copy sequence from measured dirty rate.
//
// Round 1 ships every resident page. While a round is on the wire the
// workload keeps dirtying pages at the sampled rate; round 2 ships those,
// and so on. The loop converges when a round finishes faster than the
// time needed to dirty the pages it just shipped — the remaining dirty
// set then shrinks. Whatever is still dirty after the last round is the
// stop-and-copy set, and its transfer time is the predicted downtime.
func Predict(in Inputs) Prediction {
	if in.MaxRounds <= 0 {
		in.MaxRounds = 30
	}
	if in.PageSize <= 0 {
		in.PageSize = vm.PageSize
	}
	p := Prediction{
		TotalPages: in.ResidentPages,
	}

	remaining := in.ResidentPages
	var totalPages int
	round := 0
	for {
		round++
		totalPages += remaining
		p.ProjectedDirty = append(p.ProjectedDirty, remaining)

		roundTime := timeFor(int64(remaining)*int64(in.PageSize), in.Bandwidth, in.Latency)
		// Pages the workload will dirty while this round is transferring.
		dirtied := int(in.DirtyPagesPerMs * float64(roundTime.Milliseconds()))
		if dirtied > in.ResidentPages {
			dirtied = in.ResidentPages
		}
		if dirtied < remaining {
			// Converging: the next round's set is strictly smaller.
			remaining = dirtied
		}
		if remaining == 0 || round >= in.MaxRounds || dirtied >= remaining {
			if remaining == 0 {
				p.Converged = true
			}
			break
		}
	}

	p.Rounds = round
	p.StopAndCopyPages = remaining
	p.StopAndCopyBytes = int64(remaining) * int64(in.PageSize)
	p.TotalBytes = int64(totalPages) * int64(in.PageSize)
	p.EstimatedDowntime = timeFor(p.StopAndCopyBytes, in.Bandwidth, in.Latency)
	p.EstimatedTotalXfer = timeFor(p.TotalBytes, in.Bandwidth, in.Latency)
	return p
}

// SampleDirtyRate watches a running VM for window and returns the number
// of distinct pages dirtied per millisecond. The VM keeps running; this
// is observation only and never pauses it.
func SampleDirtyRate(v *vm.VM, window time.Duration) (pagesPerMs float64) {
	startGen := v.Mem.CurrentGen()
	startCount := v.Mem.DirtyCountSince(startGen)
	time.Sleep(window)
	endCount := v.Mem.DirtyCountSince(startGen)
	dirty := endCount - startCount
	if dirty < 0 {
		dirty = 0
	}
	ms := float64(window.Milliseconds())
	if ms <= 0 {
		ms = 1
	}
	return float64(dirty) / ms
}
