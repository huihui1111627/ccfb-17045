package migrate

import (
	"time"

	"livemig/internal/estimate"
)

// RoundStat records one pre-copy round for the UI timeline and replay.
type RoundStat struct {
	Index      int           `json:"index"`
	PagesSent  int           `json:"pagesSent"`
	BytesSent  int64         `json:"bytesSent"`
	PagesDirty int           `json:"pagesDirty"` // distinct pages re-dirtied during this round
	Duration   time.Duration `json:"duration"`
	StartedAt  time.Time     `json:"startedAt"`
	EndedAt    time.Time     `json:"endedAt"`
	GenAtStart int64         `json:"genAtStart"`
	GenAtEnd   int64         `json:"genAtEnd"`
	// SamplePageIDs makes the replay viewable: which pages (first N) were
	// in this round's transfer set.
	SamplePageIDs []int `json:"samplePageIds"`
}

// FileTransferStat records incremental file state transfer.
type FileTransferStat struct {
	BytesSent   int           `json:"bytesSent"`
	OpsReplayed int           `json:"opsReplayed"`
	Duration    time.Duration `json:"duration"`
}

// Result is the complete record of one (possibly retried) migration.
type Result struct {
	MigrationID string `json:"migrationId"`
	VMID        int    `json:"vmId"`
	VMName      string `json:"vmName"`
	SourceNode  string `json:"sourceNode"`
	TargetNode  string `json:"targetNode"`

	Status   string `json:"status"` // succeeded, failed, aborted
	Attempts int    `json:"attempts"`

	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`

	// Pre-migration prediction vs. measured reality (requirement 3).
	Prediction estimate.Prediction `json:"prediction"`

	// Measured pre-copy detail.
	Rounds []RoundStat `json:"rounds"`

	// Stop-and-copy downtime: vCPU paused -> running on target.
	Downtime         time.Duration `json:"downtime"`
	StopAndCopyPages int           `json:"stopAndCopyPages"`
	StopAndCopyBytes int64         `json:"stopAndCopyBytes"`

	// File and CPU transfer detail.
	FileStat FileTransferStat `json:"fileStat"`

	// Network continuity detail.
	MessagesBuffered int `json:"messagesBuffered"`
	MessagesFlushed  int `json:"messagesFlushed"`

	// Totals.
	TotalPagesSent int           `json:"totalPagesSent"`
	TotalBytesSent int64         `json:"totalBytesSent"`
	TotalDuration  time.Duration `json:"totalDuration"`

	// Source-side teardown (requirement 2).
	SourceReleaseDuration time.Duration `json:"sourceReleaseDuration"`
	SourceResidentAfter   int64         `json:"sourceResidentAfter"`
	SourceExtraHighWater  int64         `json:"sourceExtraHighWater"`
	SourceExtraLimit      int64         `json:"sourceExtraLimit"`

	// Baseline comparison: a full stop-and-copy migration would have sent
	// the entire resident memory in one blocked transfer.
	ColdCopyBytes    int64         `json:"coldCopyBytes"`
	ColdCopyDowntime time.Duration `json:"coldCopyDowntime"`

	// Correctness evidence.
	SourceHashBefore uint64 `json:"sourceHashBefore"`
	TargetHashAfter  uint64 `json:"targetHashAfter"`
	HashesEqual      bool   `json:"hashesEqual"`

	// Failure bookkeeping.
	FailurePhase Phase  `json:"failurePhase,omitempty"`
	FailureCause string `json:"failureCause,omitempty"`

	// Attempt-level events for the replay timeline (requirement 5).
	Events []Event `json:"events"`
}

// CrashPlan controls fault injection for one migration attempt.
type CrashPlan struct {
	// CrashSourceAt / CrashTargetAt fire when the controller reaches the
	// given phase. Empty phase = no crash.
	CrashSourceAt Phase
	CrashTargetAt Phase
	// CrashAttempt is the 1-based attempt number on which the fault fires.
	// A crash is a one-off event: after it fires, retries run clean, which
	// models a real daemon recovering on restart. Zero means attempt 1.
	CrashAttempt int
	fired        bool
}

// ShouldCrash is consulted by the controller at each phase boundary.
// side is "source" or "target". The fault fires only on the configured
// attempt and only once, so a crash never makes success impossible.
func (c *CrashPlan) ShouldCrash(side string, phase Phase, attempt int) bool {
	if c.fired {
		return false
	}
	want := c.CrashAttempt
	if want <= 0 {
		want = 1
	}
	if attempt != want {
		return false
	}
	var hit bool
	if side == "source" && c.CrashSourceAt == phase {
		hit = true
	}
	if side == "target" && c.CrashTargetAt == phase {
		hit = true
	}
	if hit {
		c.fired = true
	}
	return hit
}
