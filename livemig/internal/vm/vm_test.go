package vm

import "testing"

// TestFileAppendJournal proves requirement 7 at the file layer: appends
// are recorded with exact offsets and replayed without loss or duplicate.
func TestFileAppendJournal(t *testing.T) {
	f := NewVFile(0, "out.chk")
	for step := int64(0); step < 5; step++ {
		f.Append([]byte{byte(step), byte(step + 1)}, step)
	}
	if f.Size() != 10 {
		t.Fatalf("size = %d, want 10", f.Size())
	}
	if len(f.Journal) != 5 {
		t.Fatalf("journal len = %d, want 5", len(f.Journal))
	}
	for i, op := range f.Journal {
		if op.Offset != i*2 || op.Length != 2 || op.Step != int64(i) {
			t.Fatalf("journal op %d = %+v", i, op)
		}
	}
}

// TestFileAppendFromRejectsGap enforces the no-gap/no-overlap invariant:
// a target refuses journal ops that do not begin at its current EOF, so
// duplicated or missing writes can never silently pass.
func TestFileAppendFromRejectsGap(t *testing.T) {
	dst := NewVFile(0, "out.chk")
	tail := []byte{1, 2, 3, 4}
	good := []FileOp{{Offset: 0, Length: 4, Step: 0}}
	if err := dst.AppendFrom(tail, good); err != nil {
		t.Fatalf("good append: %v", err)
	}
	// An op expecting a different offset must fail.
	bad := []FileOp{{Offset: 99, Length: 1, Step: 1}}
	if err := dst.AppendFrom([]byte{9}, bad); err == nil {
		t.Fatal("gap/overlap append should be rejected")
	}
	// Correct next append succeeds and extends exactly once.
	next := []FileOp{{Offset: 4, Length: 2, Step: 1}}
	if err := dst.AppendFrom([]byte{5, 6}, next); err != nil {
		t.Fatalf("next append: %v", err)
	}
	if dst.Size() != 6 {
		t.Fatalf("size = %d, want 6", dst.Size())
	}
	if len(dst.Journal) != 2 {
		t.Fatalf("journal len = %d, want 2 (no duplicate)", len(dst.Journal))
	}
}

// TestMemoryDirtyGeneration verifies the snapshot-then-bump protocol that
// pre-copy relies on: only pages written at/after a generation are seen.
func TestMemoryDirtyGeneration(t *testing.T) {
	m := NewMemory(8)
	m.WritePattern(1, 0, 4, 7)
	m.WritePattern(2, 0, 4, 8)
	g := m.BumpGen()           // writes after this stamp generation g
	m.WritePattern(1, 0, 4, 9) // page 1 re-dirtied; page 2 untouched
	dirty := m.DirtyPageIDsSince(g)
	if len(dirty) != 1 || dirty[0] != 1 {
		t.Fatalf("dirty since %d = %v, want [1]", g, dirty)
	}
	all := m.SnapshotAllPages()
	if len(all) != 2 {
		t.Fatalf("resident pages = %d, want 2", len(all))
	}
}

// TestMemoryReleaseFreesPages checks release empties the page table.
func TestMemoryReleaseFreesPages(t *testing.T) {
	m := NewMemory(4)
	m.WritePattern(0, 0, 4, 1)
	if m.ResidentPages() != 1 {
		t.Fatal("expected one resident page")
	}
	m.Release()
	if m.ResidentPages() != 0 || m.ResidentBytes() != 0 {
		t.Fatal("release did not free pages")
	}
}

// TestDeterministicWorkloadHash proves two VMs from the same seed/spec
// reach identical state independently — the foundation of the migration
// correctness gate.
func TestDeterministicWorkloadHash(t *testing.T) {
	spec := WorkloadSpec{
		Seed: 1234, Steps: 500, PageCount: 32, HotPages: 8,
		DirtyProb: 0.5, MaxBurst: 64, FileName: "a.chk", FileEvery: 50,
	}
	a := NewVM(1, "a", spec)
	b := NewVM(1, "b", spec)
	a.Start()
	b.Start()
	for a.CurrentStep() < spec.Steps {
	}
	for b.CurrentStep() < spec.Steps {
	}
	a.Stop()
	b.Stop()
	if a.StateHash() != b.StateHash() {
		t.Fatal("identical seeds produced different state hashes")
	}
}
