package migrate

import (
	"testing"
	"time"

	"livemig/internal/link"
	"livemig/internal/node"
	"livemig/internal/vm"
	"livemig/internal/vnet"
)

func buildWorld(t *testing.T, spec vm.WorkloadSpec, limit int64) (*node.Node, *node.Node, *vnet.Switch, *link.Link, *vm.VM) {
	t.Helper()
	sw := vnet.NewSwitch()
	sw.RegisterPeer(900, "peer")
	src := node.New("node-a", limit)
	dst := node.New("node-b", limit)
	lk := link.New(50*1024*1024, time.Millisecond)
	v := vm.NewVM(1, "vm", spec)
	v.AttachNetwork(sw)
	src.AddVM(v)
	sw.RegisterVM(1, "node-a")
	v.Start()
	return src, dst, sw, lk, v
}

func baseSpec(seed uint64) vm.WorkloadSpec {
	return vm.WorkloadSpec{
		Seed: seed, Steps: 3000, PageCount: 128, HotPages: 24,
		DirtyProb: 0.6, MaxBurst: 256, FileEvery: 100, PeerEvery: 80,
		FileName: "recon.chk", PeerID: 900, ConnID: "conn-1",
	}
}

func waitStep(v *vm.VM, target int64) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && v.CurrentStep() < target {
		time.Sleep(time.Millisecond)
	}
}

// TestMigrateHappyPath runs a clean migration and checks every headline
// requirement on the produced result.
func TestMigrateHappyPath(t *testing.T) {
	limit := int64(8) * vm.PageSize
	src, dst, sw, lk, v := buildWorld(t, baseSpec(777), limit)
	waitStep(v, 800)

	ctrl := NewController(src, dst, sw, lk)
	res, err := ctrl.Migrate("m1", 1, &CrashPlan{})
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if res.Status != "succeeded" || !res.HashesEqual {
		t.Fatalf("bad result status=%s hash=%v", res.Status, res.HashesEqual)
	}
	if res.SourceResidentAfter != 0 {
		t.Fatalf("source resident after = %d, want 0", res.SourceResidentAfter)
	}
	if res.SourceExtraHighWater > limit {
		t.Fatalf("extra high water %d exceeds cap %d", res.SourceExtraHighWater, limit)
	}
	if res.Downtime <= 0 || res.Downtime > res.ColdCopyDowntime {
		t.Fatalf("downtime %v vs cold %v unexpected", res.Downtime, res.ColdCopyDowntime)
	}
	if res.TotalBytesSent < res.ColdCopyBytes/2 {
		t.Fatal("pre-copy transferred implausibly little")
	}
	// Target VM is live and continues advancing unless it already finished.
	tv := dst.VM(1)
	if tv == nil || tv.CurrentStatus() == vm.StatusDormant {
		t.Fatal("target VM is not live after migration")
	}
	if tv.CurrentStatus() != vm.StatusStopped && tv.CurrentStep() < tv.Spec.Steps {
		step := tv.CurrentStep()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) && tv.CurrentStep() <= step {
			if tv.CurrentStatus() == vm.StatusStopped {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if tv.CurrentStep() <= step && tv.CurrentStatus() != vm.StatusStopped {
			t.Fatal("target VM did not advance after resume")
		}
	}
	// Source no longer hosts the VM.
	if src.VM(1) != nil {
		t.Fatal("source still hosts the migrated VM")
	}
}

// TestMigrateTargetCrashRetries injects a target daemon crash mid
// pre-copy and asserts the retry succeeds with the source VM intact.
func TestMigrateTargetCrashRetries(t *testing.T) {
	limit := int64(8) * vm.PageSize
	src, dst, sw, lk, v := buildWorld(t, baseSpec(888), limit)
	waitStep(v, 800)

	ctrl := NewController(src, dst, sw, lk)
	crash := &CrashPlan{CrashTargetAt: PhasePreCopy, CrashAttempt: 1}
	res, err := ctrl.Migrate("m2", 1, crash)
	if err != nil {
		t.Fatalf("migration should recover via retry, got %v", err)
	}
	if res.Attempts < 2 || !res.HashesEqual || res.Status != "succeeded" {
		t.Fatalf("retry did not converge: attempts=%d status=%s hash=%v",
			res.Attempts, res.Status, res.HashesEqual)
	}
}

// TestMigrateSourceCrashLeavesVMRunning injects a source daemon crash
// before any state moves; the migration fails but the VM must survive.
func TestMigrateSourceCrashLeavesVMRunning(t *testing.T) {
	limit := int64(8) * vm.PageSize
	src, dst, sw, lk, v := buildWorld(t, baseSpec(999), limit)
	waitStep(v, 800)

	ctrl := NewController(src, dst, sw, lk)
	crash := &CrashPlan{CrashSourceAt: PhaseReserve}
	res, err := ctrl.Migrate("m3", 1, crash)
	if err == nil {
		t.Fatal("source crash must fail the migration")
	}
	if res == nil || res.Status == "succeeded" {
		t.Fatal("failed migration must still return a record marked failed")
	}
	if v.IsPaused() || v.CurrentStatus() == vm.StatusReleased {
		t.Fatalf("source VM harmed: paused=%v status=%s", v.IsPaused(), v.CurrentStatus())
	}
	if src.VM(1) == nil {
		t.Fatal("source VM must remain registered on its node")
	}
}

// TestMigrateFileAndNetwork verifies the open file and connection survive.
func TestMigrateFileAndNetwork(t *testing.T) {
	limit := int64(8) * vm.PageSize
	spec := baseSpec(1010)
	src, dst, sw, lk, v := buildWorld(t, spec, limit)
	waitStep(v, 1000)

	ctrl := NewController(src, dst, sw, lk)
	if _, err := ctrl.Migrate("m4", 1, &CrashPlan{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	tv := dst.VM(1)
	if tv.File == nil || tv.File.Size() == 0 {
		t.Fatal("open file did not migrate with content")
	}
	if len(tv.File.Journal) == 0 {
		t.Fatal("file write journal missing after migration")
	}
	// Connection delivery log must be gap-free and drop-free.
	log := sw.Delivered(spec.ConnID)
	for i, dg := range log {
		if dg.Seq != i+1 {
			t.Fatalf("connection ordering broken at %d", i)
		}
	}
	if st := sw.SnapshotStats()[spec.ConnID]; st.Dropped != 0 {
		t.Fatalf("connection dropped %d messages", st.Dropped)
	}
}
