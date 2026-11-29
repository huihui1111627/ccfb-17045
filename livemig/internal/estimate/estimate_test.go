package estimate

import (
	"testing"
	"time"
)

// TestPredictConvergence sanity-checks the pre-migration predictor:
// a zero dirty rate must converge with a tiny stop-and-copy set, while a
// furious dirty rate leaves a large stop-and-copy set.
func TestPredictConvergence(t *testing.T) {
	base := Inputs{
		ResidentPages: 1000,
		PageSize:      4096,
		Bandwidth:     100 * 1024 * 1024,
		Latency:       time.Millisecond,
		MaxRounds:     30,
	}

	cold := base
	cold.DirtyPagesPerMs = 0
	pCold := Predict(cold)
	if !pCold.Converged || pCold.StopAndCopyPages != 0 {
		t.Fatalf("cold workload should converge with zero stop-and-copy, got %+v", pCold)
	}

	hot := base
	hot.DirtyPagesPerMs = 100000 // pages dirtied far faster than the link
	pHot := Predict(hot)
	if pHot.StopAndCopyPages <= pCold.StopAndCopyPages {
		t.Fatalf("hot workload should leave a larger stop-and-copy set, cold=%d hot=%d",
			pCold.StopAndCopyPages, pHot.StopAndCopyPages)
	}
	if pHot.EstimatedDowntime <= 0 {
		t.Fatal("hot workload downtime estimate should be positive")
	}
	if pHot.TotalBytes < int64(base.ResidentPages)*int64(base.PageSize) {
		t.Fatal("total transfer must at least cover the first full round")
	}
}
