package selftest

import (
	"fmt"
	"sync"
	"time"

	"livemig/internal/link"
	"livemig/internal/migrate"
	"livemig/internal/node"
	"livemig/internal/vm"
	"livemig/internal/vnet"
)

// Profile describes one point on the dirty-rate spectrum.
type Profile struct {
	Name      string
	DirtyProb float64
	HotPages  int
	MaxBurst  int
}

// Profiles span "rarely changes" to "writes like crazy".
func Profiles() []Profile {
	return []Profile{
		{Name: "cold", DirtyProb: 0.02, HotPages: 8, MaxBurst: 64},
		{Name: "light", DirtyProb: 0.15, HotPages: 16, MaxBurst: 128},
		{Name: "medium", DirtyProb: 0.45, HotPages: 32, MaxBurst: 256},
		{Name: "hot", DirtyProb: 0.8, HotPages: 48, MaxBurst: 512},
		{Name: "frenzy", DirtyProb: 1.0, HotPages: 64, MaxBurst: vm.PageSize},
	}
}

// crashPhases are the phases at which a fault may be injected. An empty
// phase means "no crash", giving the no-fault baseline case too.
var crashPhases = []migrate.Phase{
	"",
	migrate.PhaseReserve,
	migrate.PhasePreCopy,
	migrate.PhaseStopAndCopy,
	migrate.PhaseFileSync,
	migrate.PhaseCPUState,
}

// CaseResult is one migration run's measured outcome.
type CaseResult struct {
	Index      int
	Seed       uint64
	Profile    string
	CrashSide  string
	CrashPhase migrate.Phase
	OK         bool
	// SourceCrashed marks the deliberate source-daemon fault case. Such a
	// migration cannot complete, but requirement 6 demands the source VM
	// keep running unaffected; that survival is itself a passing outcome.
	SourceCrashed    bool
	SourceVMSurvived bool
	HashEqual        bool
	FileEqual        bool
	Attempts         int
	Rounds           int
	DowntimeMS       int64
	TotalBytes       int64
	ColdBytes        int64
	ColdDowntimeMS   int64
	ReleaseUS        int64
	ExtraHighWater   int64
	ExtraLimit       int64
	SourceResident   int64
	Buffered         int
	Flushed          int
	MsgsSent         int
	MsgsDelivered    int
	MsgsDropped      int
	ConnUnbroken     bool
	PredDowntimeMS   int64
	PredBytes        int64
	Error            string
}

// Summary aggregates the whole self-test campaign.
type Summary struct {
	Cases          int
	Passed         int
	Failed         int
	SourceCrashes  int // source-daemon fault cases
	SourceSurvived int // of those, how many left the VM running
	WithinMemCap   bool
	SourceFreed    bool
	MaxDowntimeMS  int64
	// Aggregate transfer stats for the report.
	TotalBytes     int64
	TotalColdBytes int64
	// Per-profile average downtime and bytes.
	ByProfile map[string]*ProfileAgg
	Failures  []CaseResult
}

// ProfileAgg aggregates per dirty-profile.
type ProfileAgg struct {
	Cases     int
	AvgDownMS float64
	AvgBytes  float64
	AvgRounds float64
	MaxDownMS int64
}

// Options controls campaign size and timing.
type Options struct {
	Cases      int
	PageCount  int
	Steps      int64
	ExtraLimit int64
	Bandwidth  int64
	Latency    time.Duration
	SeedBase   uint64
	// Progress, if set, is called after each case.
	Progress func(done, total int, r CaseResult)
}

// Run executes the full deterministic campaign.
//
// For every case we build TWO identical VMs from the same seed and spec:
// a reference VM that runs to completion without ever migrating, and a
// migrant VM that we live-migrate under a random (but seed-derived) crash
// plan. At the end both must hash identically — that is the correctness
// gate proving computation survives migration with no lost or duplicated
// state. Determinism means a fixed seed reproduces the exact run.
func Run(opts Options) (*Summary, error) {
	if opts.Cases <= 0 {
		opts.Cases = 300
	}
	if opts.PageCount <= 0 {
		opts.PageCount = 256
	}
	if opts.Steps <= 0 {
		opts.Steps = 4000
	}
	if opts.ExtraLimit <= 0 {
		opts.ExtraLimit = int64(vm.PageSize) * 16
	}
	if opts.Bandwidth <= 0 {
		opts.Bandwidth = 125_000_000
	}

	profiles := Profiles()
	sum := &Summary{
		Cases:        opts.Cases,
		ByProfile:    map[string]*ProfileAgg{},
		WithinMemCap: true,
		SourceFreed:  true,
	}
	var mu sync.Mutex

	for i := 0; i < opts.Cases; i++ {
		seed := opts.SeedBase + uint64(i)*1000003
		rng := vm.NewPRNG(seed)
		prof := profiles[rng.Intn(len(profiles))]

		// Deterministic fault selection from the same RNG.
		side := rng.Intn(3) // 0 none, 1 source, 2 target
		phase := crashPhases[rng.Intn(len(crashPhases))]
		crash := migrate.CrashPlan{}
		sideName := "none"
		if side == 1 && phase != "" {
			crash.CrashSourceAt = phase
			sideName = "source"
		} else if side == 2 && phase != "" {
			crash.CrashTargetAt = phase
			sideName = "target"
		}

		res := runOne(i, seed, prof, crash, sideName, phase, opts)

		mu.Lock()
		if res.OK {
			sum.Passed++
		} else {
			sum.Failed++
			sum.Failures = append(sum.Failures, res)
		}
		if res.SourceCrashed {
			sum.SourceCrashes++
			if res.SourceVMSurvived {
				sum.SourceSurvived++
			}
		}
		if res.ExtraHighWater > res.ExtraLimit {
			sum.WithinMemCap = false
		}
		if res.SourceResident != 0 {
			sum.SourceFreed = false
		}
		if res.DowntimeMS > sum.MaxDowntimeMS {
			sum.MaxDowntimeMS = res.DowntimeMS
		}
		sum.TotalBytes += res.TotalBytes
		sum.TotalColdBytes += res.ColdBytes
		agg := sum.ByProfile[res.Profile]
		if agg == nil {
			agg = &ProfileAgg{}
			sum.ByProfile[res.Profile] = agg
		}
		agg.Cases++
		agg.AvgDownMS += float64(res.DowntimeMS)
		agg.AvgBytes += float64(res.TotalBytes)
		agg.AvgRounds += float64(res.Rounds)
		if res.DowntimeMS > agg.MaxDownMS {
			agg.MaxDownMS = res.DowntimeMS
		}
		mu.Unlock()

		if opts.Progress != nil {
			opts.Progress(i+1, opts.Cases, res)
		}
	}

	// The invariant flags start true and are flipped by any violating
	// case in the loop above. Finalize per-profile averages.
	for _, agg := range sum.ByProfile {
		if agg.Cases > 0 {
			agg.AvgDownMS /= float64(agg.Cases)
			agg.AvgBytes /= float64(agg.Cases)
			agg.AvgRounds /= float64(agg.Cases)
		}
	}
	return sum, nil
}

// runOne builds reference + migrant worlds and performs one migration.
func runOne(idx int, seed uint64, prof Profile, crash migrate.CrashPlan, sideName string, phase migrate.Phase, opts Options) CaseResult {
	out := CaseResult{
		Index: idx, Seed: seed, Profile: prof.Name,
		CrashSide: sideName, CrashPhase: phase, ExtraLimit: opts.ExtraLimit,
	}

	spec := vm.WorkloadSpec{
		Seed:      seed,
		Steps:     opts.Steps,
		PageCount: opts.PageCount,
		HotPages:  prof.HotPages,
		DirtyProb: prof.DirtyProb,
		MaxBurst:  prof.MaxBurst,
		FileEvery: opts.Steps / 20,
		PeerEvery: opts.Steps / 25,
		FileName:  "reconstruction.chk",
		PeerID:    900,
		ConnID:    fmt.Sprintf("conn-%d", seed),
	}

	// Reference world: one VM, no migration.
	refNet := vnet.NewSwitch()
	refNet.RegisterPeer(900, "peer")
	ref := vm.NewVM(1, "ref", spec)
	ref.AttachNetwork(refNet)
	refNet.RegisterVM(1, "ref-node")
	ref.Start()

	// Migrant world: two nodes and a switch.
	sw := vnet.NewSwitch()
	sw.RegisterPeer(900, "peer-node")
	src := node.New("node-a", opts.ExtraLimit)
	dst := node.New("node-b", opts.ExtraLimit)
	lk := link.New(opts.Bandwidth, opts.Latency)
	migrant := vm.NewVM(1, "migrant", spec)
	migrant.AttachNetwork(sw)
	src.AddVM(migrant)
	sw.RegisterVM(1, "node-a")
	migrant.Start()

	// Let both VMs do some work before migrating, so memory is populated.
	waitSteps(migrant, opts.Steps/4)

	ctrl := migrate.NewController(src, dst, sw, lk)
	res, err := ctrl.Migrate(fmt.Sprintf("case-%d", idx), 1, &crash)

	if err != nil || res == nil {
		out.Error = errString(err)
		if sideName == "source" {
			// Deliberate source-daemon fault at reserve: no VM state has
			// been touched yet, so the VM must be untouched — never paused,
			// never released, and (if work remains) still advancing.
			before := migrant.CurrentStep()
			time.Sleep(5 * time.Millisecond)
			after := migrant.CurrentStep()
			st := migrant.CurrentStatus()
			out.SourceCrashed = true
			untouched := !migrant.IsPaused() && st != vm.StatusReleased
			advancing := st == vm.StatusStopped || after > before
			out.SourceVMSurvived = untouched && advancing
			out.OK = out.SourceVMSurvived
			if !out.OK {
				out.Error = "source VM did not survive daemon crash: " + out.Error
			}
		}
		finalizeReference(ref)
		migrant.Stop()
		return out
	}

	// The migration may have retried; record what happened.
	out.Attempts = res.Attempts
	out.Rounds = len(res.Rounds)
	out.DowntimeMS = res.Downtime.Milliseconds()
	out.TotalBytes = res.TotalBytesSent
	out.ColdBytes = res.ColdCopyBytes
	out.ColdDowntimeMS = res.ColdCopyDowntime.Milliseconds()
	out.ReleaseUS = res.SourceReleaseDuration.Microseconds()
	out.ExtraHighWater = res.SourceExtraHighWater
	out.SourceResident = res.SourceResidentAfter
	out.Buffered = res.MessagesBuffered
	out.Flushed = res.MessagesFlushed
	out.PredDowntimeMS = res.Prediction.EstimatedDowntime.Milliseconds()
	out.PredBytes = res.Prediction.TotalBytes

	// Let both finish the full workload.
	targetVM := dst.VM(1)
	finalizeReference(ref)
	waitSteps(targetVM, opts.Steps)
	targetVM.Stop()

	// Correctness gate 1: full architectural+memory hash equality.
	out.HashEqual = targetVM.StateHash() == ref.StateHash()
	// Correctness gate 2: open file byte-identical and journal intact.
	out.FileEqual = filesEqual(ref, targetVM)
	// Correctness gate 3: network connection survived with no loss and
	// strict ordering. The peer saw one continuous stream on the same
	// connection id — no reconnect, no gap, no duplicate.
	out.ConnUnbroken, out.MsgsSent, out.MsgsDelivered, out.MsgsDropped =
		checkConnection(sw, spec.ConnID)
	out.OK = res.Status == "succeeded" && out.HashEqual && out.FileEqual &&
		out.ConnUnbroken && res.HashesEqual && res.SourceResidentAfter == 0 &&
		res.SourceExtraHighWater <= opts.ExtraLimit
	if !out.OK && err == nil {
		out.Error = fmt.Sprintf("gate failed hash=%v file=%v conn=%v freed=%v cap=%v",
			out.HashEqual, out.FileEqual, out.ConnUnbroken,
			res.SourceResidentAfter == 0,
			res.SourceExtraHighWater <= opts.ExtraLimit)
	}
	return out
}

// waitSteps blocks until the VM reaches at least target step or finishes.
func waitSteps(v *vm.VM, target int64) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if v.CurrentStep() >= target {
			return
		}
		if v.CurrentStatus() == vm.StatusStopped {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// finalizeReference waits for the reference VM to run all steps.
func finalizeReference(ref *vm.VM) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if ref.CurrentStep() >= ref.Spec.Steps || ref.CurrentStatus() == vm.StatusStopped {
			ref.Stop()
			return
		}
		time.Sleep(time.Millisecond)
	}
	ref.Stop()
}

func filesEqual(a, b *vm.VM) bool {
	if a.File == nil || b.File == nil {
		return a.File == nil && b.File == nil
	}
	sa, sb := a.File.Snapshot(), b.File.Snapshot()
	if len(sa.Content) != len(sb.Content) {
		return false
	}
	for i := range sa.Content {
		if sa.Content[i] != sb.Content[i] {
			return false
		}
	}
	if len(sa.Journal) != len(sb.Journal) {
		return false
	}
	for i := range sa.Journal {
		if sa.Journal[i] != sb.Journal[i] {
			return false
		}
	}
	return true
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// checkConnection verifies one connection's delivery log is gap-free and
// in sequence and matches the switch's sent/dropped counters.
func checkConnection(sw *vnet.Switch, connID string) (unbroken bool, sent, delivered, dropped int) {
	log := sw.Delivered(connID)
	stats := sw.SnapshotStats()
	delivered = len(log)
	if st, ok := stats[connID]; ok {
		sent = st.Sent
		dropped = st.Dropped
	}
	if dropped != 0 || sent != delivered {
		return false, sent, delivered, dropped
	}
	for i, dg := range log {
		// Seq is per-connection and 1-based; must arrive 1,2,3,...
		if dg.Seq != i+1 {
			return false, sent, delivered, dropped
		}
	}
	return true, sent, delivered, dropped
}
