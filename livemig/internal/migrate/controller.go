package migrate

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"livemig/internal/estimate"
	"livemig/internal/link"
	"livemig/internal/node"
	"livemig/internal/vm"
	"livemig/internal/vnet"
)

// ErrCrash simulates a migration daemon dying on a node. The VM itself is
// a separate process-equivalent and is never touched by a daemon crash.
var ErrCrash = errors.New("simulated migration-daemon crash")

// ErrAborted marks a migration given up after retries.
var ErrAborted = errors.New("migration aborted")

// PageBatch is the unit of sender-side buffering: at most this many page
// copies exist outside the page table at any time, keeping source extra
// memory under the node's fixed cap.
const PageBatch = 8

// Controller runs migrations of one VM at a time between two nodes.
type Controller struct {
	mu sync.Mutex

	source *node.Node
	target *node.Node
	sw     *vnet.Switch
	link   *link.Link

	// MaxRounds bounds pre-copy before forcing stop-and-copy.
	MaxRounds int
	// MaxAttempts bounds crash retries.
	MaxAttempts int
}

// NewController wires a controller to its world.
func NewController(src, dst *node.Node, sw *vnet.Switch, lk *link.Link) *Controller {
	return &Controller{
		source:      src,
		target:      dst,
		sw:          sw,
		link:        lk,
		MaxRounds:   30,
		MaxAttempts: 4,
	}
}

// Migrate runs the full pre-copy migration with crash retries. The source
// VM keeps running until the final stop-and-copy no matter what fails.
func (c *Controller) Migrate(migrationID string, vmID int, crash *CrashPlan) (*Result, error) {
	started := time.Now()
	srcVM := c.source.VM(vmID)
	if srcVM == nil {
		return nil, fmt.Errorf("vm %d not found on source %s", vmID, c.source.Name)
	}

	logger := NewLogger()
	res := &Result{
		MigrationID: migrationID,
		VMID:        vmID,
		VMName:      srcVM.Name,
		SourceNode:  c.source.Name,
		TargetNode:  c.target.Name,
		StartedAt:   started,
	}

	// Phase 0: estimate while the VM is happily running.
	logger.Info(PhaseEstimate, "sampling dirty rate and predicting", nil)
	prediction, err := c.estimate(srcVM)
	if err != nil {
		return nil, err
	}
	res.Prediction = prediction
	logger.Info(PhaseEstimate, "prediction ready", map[string]any{
		"rounds":     prediction.Rounds,
		"totalBytes": prediction.TotalBytes,
		"downtimeMs": prediction.EstimatedDowntime.Milliseconds(),
	})

	// Cold-copy baseline: stop everything and ship all resident pages once.
	res.ColdCopyBytes = srcVM.Mem.ResidentBytes()
	res.ColdCopyDowntime = time.Duration(float64(res.ColdCopyBytes)/
		float64(c.link.Bandwidth)*float64(time.Second)) + c.link.Latency

	var lastErr error
	for attempt := 1; attempt <= c.MaxAttempts; attempt++ {
		res.Attempts = attempt
		logger.Info(PhaseReserve, "migration attempt starting",
			map[string]any{"attempt": attempt})
		if crash.ShouldCrash("source", PhaseReserve, attempt) {
			logger.Error(PhaseReserve, "source daemon crashed before any state moved",
				map[string]any{"attempt": attempt})
			return c.fail(res, logger, PhaseReserve,
				fmt.Errorf("%w: source daemon at %s", ErrCrash, c.source.Name), false)
		}
		if crash.ShouldCrash("target", PhaseReserve, attempt) {
			lastErr = c.simulateTargetCrash(logger, PhaseReserve, attempt)
			continue
		}

		err := c.runAttempt(res, srcVM, crash, logger, attempt)
		if err == nil {
			res.Status = "succeeded"
			res.FinishedAt = time.Now()
			res.TotalDuration = res.FinishedAt.Sub(res.StartedAt)
			res.Events = logger.Events()
			return res, nil
		}
		if errors.Is(err, ErrCrash) {
			// Target daemon crash: source VM untouched, retry allowed.
			lastErr = err
			logger.Warn(PhaseAborted, "attempt failed, source VM still running",
				map[string]any{"attempt": attempt, "err": err.Error()})
			continue
		}
		// Anything else is a hard abort: never risk the source VM.
		return c.fail(res, logger, res.FailurePhase, err, true)
	}

	return c.fail(res, logger, PhaseAborted,
		fmt.Errorf("%w: %v", ErrAborted, lastErr), true)
}

// runAttempt executes one end-to-end attempt and stamps res as it goes.
func (c *Controller) runAttempt(res *Result, srcVM *vm.VM, crash *CrashPlan, logger *Logger, attempt int) error {
	// Target shell: dormant VM with the same architectural spec. It never
	// executes instructions until Resume.
	dstVM := vm.NewDormantVM(srcVM.ID, srcVM.Name, srcVM.Spec)
	c.target.AddVM(dstVM)
	cleanup := true
	defer func() {
		// On a failed attempt the half-populated shell is removed so the
		// next retry starts clean. The source VM is never removed here.
		if cleanup {
			c.target.RemoveVM(dstVM.ID)
		}
	}()

	// ---- Pre-copy rounds, source VM running the whole time ----
	if err := c.preCopy(res, srcVM, dstVM, crash, logger, attempt); err != nil {
		return err
	}

	// ---- Stop-and-copy: freeze the vCPU ----
	if crash.ShouldCrash("target", PhaseStopAndCopy, attempt) {
		return c.simulateTargetCrash(logger, PhaseStopAndCopy, attempt)
	}
	logger.Info(PhaseStopAndCopy, "pausing source vCPU", nil)
	downStart := time.Now()
	srcVM.Pause()
	res.SourceHashBefore = srcVM.StateHash()
	logger.Info(PhaseStopAndCopy, "source vCPU paused",
		map[string]any{"step": srcVM.Step})

	// Switch begins buffering messages for this VM.
	c.sw.BeginMigration(srcVM.ID)

	// Final dirty scan after the vCPU is paused: every page stamped at or
	// after the last pre-copy bump changed after its last transfer. With
	// the vCPU frozen this set is final and complete.
	lastGen := int64(1)
	if n := len(res.Rounds); n > 0 {
		lastGen = res.Rounds[n-1].GenAtEnd
	}
	finalPages := srcVM.Mem.SnapshotPagesSince(lastGen)
	res.StopAndCopyPages = len(finalPages)
	res.StopAndCopyBytes = int64(len(finalPages)) * vm.PageSize
	if err := c.sendPages(srcVM, dstVM, finalPages, logger, PhaseStopAndCopy); err != nil {
		srcVM.Resume()
		return err
	}
	logger.Info(PhaseStopAndCopy, "final pages transferred",
		map[string]any{"pages": len(finalPages)})

	// ---- File tail sync ----
	if err := c.syncFile(srcVM, dstVM, res, crash, logger, attempt); err != nil {
		srcVM.Resume()
		return err
	}

	// ---- CPU architectural state ----
	if crash.ShouldCrash("target", PhaseCPUState, attempt) {
		srcVM.Resume()
		return c.simulateTargetCrash(logger, PhaseCPUState, attempt)
	}
	cpu := srcVM.SnapshotCPU()
	dstVM.InstallCPU(cpu)
	logger.Info(PhaseCPUState, "registers and PRNG installed on target",
		map[string]any{"step": cpu.Step, "rng": cpu.RNGState})

	// ---- Network reroute under the same connection id ----
	before := c.sw.SnapshotStats()
	flushed, err := c.sw.Reroute(srcVM.ID, c.target.Name)
	if err != nil {
		srcVM.Resume()
		return err
	}
	res.MessagesFlushed = flushed
	if st, ok := before[srcVM.Spec.ConnID]; ok {
		res.MessagesBuffered = st.Buffered
	}
	logger.Info(PhaseNetworkReroute, "switch rerouted, buffered messages flushed",
		map[string]any{"flushed": flushed, "node": c.target.Name})

	// ---- Resume target: downtime ends here ----
	dstVM.Resume()
	dstVM.Start()
	res.Downtime = time.Since(downStart)
	logger.Info(PhaseResume, "target vCPU running, downtime over",
		map[string]any{"downtimeMs": res.Downtime.Milliseconds()})

	// ---- Commit: hash check before tearing down the source ----
	res.TargetHashAfter = dstVM.StateHash()
	res.HashesEqual = res.TargetHashAfter == res.SourceHashBefore
	if !res.HashesEqual {
		// Target is wrong; resume the source and refuse to release it.
		srcVM.Resume()
		return fmt.Errorf("state hash mismatch: source=%d target=%d",
			res.SourceHashBefore, res.TargetHashAfter)
	}
	logger.Info(PhaseCommit, "state hashes match",
		map[string]any{"hash": res.TargetHashAfter})

	// ---- Release source memory completely ----
	rel := srcVM.Release()
	res.SourceReleaseDuration = rel
	c.source.RemoveVM(srcVM.ID)
	res.SourceResidentAfter = c.source.ResidentBytes()
	_, hw, lim := c.source.ExtraMemory()
	res.SourceExtraHighWater = hw
	res.SourceExtraLimit = lim
	logger.Info(PhaseSourceRelease, "source VM memory released",
		map[string]any{
			"releaseMs":      rel.Milliseconds(),
			"residentAfter":  res.SourceResidentAfter,
			"extraHighWater": hw,
			"extraLimit":     lim,
		})

	// Totals.
	res.TotalPagesSent = 0
	res.TotalBytesSent = 0
	for _, r := range res.Rounds {
		res.TotalPagesSent += r.PagesSent
		res.TotalBytesSent += r.BytesSent
	}
	res.TotalPagesSent += res.StopAndCopyPages
	res.TotalBytesSent += res.StopAndCopyBytes + int64(res.FileStat.BytesSent)

	// Target shell now owns the VM: keep it.
	cleanup = false
	return nil
}

// preCopy runs the iterative dirty-page rounds while the VM is live.
//
// Generation protocol (snapshot-then-bump):
//   - Round 1 ships every resident page, then bumps the generation to G1.
//     Writes during/after round 1 stamp their page G1.
//   - Round i (i>1) ships pages stamped >= G(i-1), i.e. exactly the pages
//     dirtied since the previous bump, then bumps to Gi.
//   - The final stop-and-copy (vCPU paused) ships pages stamped >= the
//     last bump G_last. Because no writes can happen after the pause,
//     that set is complete: every page changed after its last transfer
//     is re-sent exactly once, and no clean page is re-sent.
func (c *Controller) preCopy(res *Result, srcVM, dstVM *vm.VM, crash *CrashPlan, logger *Logger, attempt int) error {
	// sinceGen is the threshold for the current round's snapshot.
	sinceGen := int64(0)
	for i := 1; i <= c.MaxRounds; i++ {
		if crash.ShouldCrash("target", PhasePreCopy, attempt) {
			return c.simulateTargetCrash(logger, PhasePreCopy, attempt)
		}
		roundStart := time.Now()
		// Snapshot first: round 1 takes all resident pages, later rounds
		// take only pages stamped at/after the previous generation.
		var pages []*vm.Page
		if i == 1 {
			pages = srcVM.Mem.SnapshotAllPages()
		} else {
			pages = srcVM.Mem.SnapshotPagesSince(sinceGen)
		}
		if len(pages) == 0 {
			break
		}
		// Bump immediately after the snapshot: any write that races with
		// the transfer now stamps the new generation and is caught by the
		// next round or by stop-and-copy.
		genAtBump := srcVM.Mem.BumpGen()
		if err := c.sendPages(srcVM, dstVM, pages, logger, PhasePreCopy); err != nil {
			return err
		}
		// Pages re-dirtied during this round carry the bumped generation.
		dirty := srcVM.Mem.DirtyCountSince(genAtBump)

		sample := make([]int, 0, 10)
		for j, p := range pages {
			if j >= 10 {
				break
			}
			sample = append(sample, p.ID)
		}
		rs := RoundStat{
			Index:         i,
			PagesSent:     len(pages),
			BytesSent:     int64(len(pages)) * vm.PageSize,
			PagesDirty:    dirty,
			Duration:      time.Since(roundStart),
			StartedAt:     roundStart,
			EndedAt:       time.Now(),
			GenAtStart:    sinceGen,
			GenAtEnd:      genAtBump,
			SamplePageIDs: sample,
		}
		res.Rounds = append(res.Rounds, rs)
		logger.Info(PhasePreCopy, "round complete", map[string]any{
			"round": i, "sent": len(pages), "redirtied": dirty,
			"durationMs": rs.Duration.Milliseconds(),
		})

		// Next round ships pages stamped >= this round's bumped generation.
		sinceGen = genAtBump
		// Convergence: the dirty set left behind is smaller than half of
		// what we just shipped, so the final stop-and-copy stays small.
		if dirty == 0 || dirty < len(pages)/2 || i == c.MaxRounds {
			break
		}
	}
	return nil
}

// sendPages transfers page copies in bounded batches. Every batch is
// separately accounted against the source node's extra-memory cap and
// released before the next batch is built, so the high-water mark never
// exceeds PageBatch pages of in-flight copies.
func (c *Controller) sendPages(srcVM, dstVM *vm.VM, pages []*vm.Page, logger *Logger, phase Phase) error {
	for len(pages) > 0 {
		n := PageBatch
		if n > len(pages) {
			n = len(pages)
		}
		batchBytes := int64(n) * vm.PageSize
		release, err := c.source.AcquireExtra(batchBytes)
		if err != nil {
			return err
		}
		batch := pages[:n]
		pages = pages[n:]
		// The held copies are the only extra memory billed to migration.
		copies := make([]*vm.Page, 0, n)
		for _, p := range batch {
			copies = append(copies, &vm.Page{ID: p.ID, Data: append([]byte(nil), p.Data...), Gen: p.Gen})
		}
		c.link.Send(int(batchBytes))
		for _, cp := range copies {
			dstVM.Mem.InstallPage(cp)
		}
		release()
	}
	return nil
}

// syncFile streams the open file's missing tail with its write journal,
// so the target can prove no append was lost or duplicated.
func (c *Controller) syncFile(srcVM, dstVM *vm.VM, res *Result, crash *CrashPlan, logger *Logger, attempt int) error {
	if srcVM.File == nil {
		return nil
	}
	if crash.ShouldCrash("target", PhaseFileSync, attempt) {
		return c.simulateTargetCrash(logger, PhaseFileSync, attempt)
	}
	start := time.Now()
	srcVM.File.Lock()
	have := 0
	if dstVM.File != nil {
		have = dstVM.File.Size()
	}
	total := srcVM.File.ContentLen()
	if total < have {
		srcVM.File.Unlock()
		return fmt.Errorf("target file longer than source: %d > %d", have, total)
	}
	tail, ops := srcVM.File.TailAndJournal(have)
	srcVM.File.Unlock()

	if len(tail) > 0 {
		release, err := c.source.AcquireExtra(int64(len(tail)))
		if err != nil {
			return err
		}
		c.link.Send(len(tail))
		release()
		if err := dstVM.File.AppendFrom(tail, ops); err != nil {
			return err
		}
	}
	res.FileStat = FileTransferStat{
		BytesSent:   len(tail),
		OpsReplayed: len(ops),
		Duration:    time.Since(start),
	}
	logger.Info(PhaseFileSync, "open file tail synced", map[string]any{
		"bytes": len(tail), "ops": len(ops),
	})
	return nil
}

// estimate runs the live dirty-rate sample and prediction.
func (c *Controller) estimate(v *vm.VM) (estimate.Prediction, error) {
	rate := estimate.SampleDirtyRate(v, 50*time.Millisecond)
	in := estimate.Inputs{
		ResidentPages:   v.Mem.ResidentPages(),
		PageSize:        vm.PageSize,
		Bandwidth:       c.link.Bandwidth,
		Latency:         c.link.Latency,
		DirtyPagesPerMs: rate,
		MaxRounds:       c.MaxRounds,
	}
	return estimate.Predict(in), nil
}

func (c *Controller) simulateTargetCrash(logger *Logger, phase Phase, attempt int) error {
	logger.Error(phase, "target migration daemon crashed; source VM unaffected",
		map[string]any{"attempt": attempt, "node": c.target.Name})
	return fmt.Errorf("%w: target daemon at %s during %s", ErrCrash, c.target.Name, phase)
}

// fail closes a result as failed/aborted and guarantees the source VM is
// left running. Returns the record alongside the error for callers that
// want full detail (self-test, UI).
func (c *Controller) fail(res *Result, logger *Logger, phase Phase, err error, aborted bool) (*Result, error) {
	res.FailurePhase = phase
	res.FailureCause = err.Error()
	if aborted {
		res.Status = "aborted"
		logger.Error(phase, "migration aborted", map[string]any{"err": err.Error()})
	} else {
		res.Status = "failed"
		logger.Error(phase, "migration failed", map[string]any{"err": err.Error()})
	}
	res.FinishedAt = time.Now()
	res.TotalDuration = res.FinishedAt.Sub(res.StartedAt)
	res.Events = logger.Events()
	// Defensive: any source VM we touched must be running again.
	if v := c.source.VM(res.VMID); v != nil && v.IsPaused() {
		v.Resume()
	}
	return res, err
}
