package vm

import (
	"fmt"
	"sync"
	"time"
)

// Status of a VM lifecycle.
type Status string

const (
	StatusRunning  Status = "running"
	StatusPaused   Status = "paused"
	StatusDormant  Status = "dormant" // target-side shell, receiving state
	StatusStopped  Status = "stopped" // finished its workload
	StatusReleased Status = "released"
)

// WorkloadSpec configures the deterministic "reconstruction computation".
// Everything that influences the computation is in here, so a VM built
// with the same spec and seed reaches the exact same final state on any
// node, migrated or not.
type WorkloadSpec struct {
	Seed      uint64
	Steps     int64   // total workload steps before the program completes
	PageCount int     // virtual memory size in pages
	HotPages  int     // size of the hot working set in pages
	DirtyProb float64 // probability a step performs a memory write
	MaxBurst  int     // max bytes written by one write (1..MaxBurst)
	FileEvery int64   // append a checkpoint record every N steps (0 = off)
	PeerEvery int64   // send a network datagram every N steps (0 = off)
	FileName  string
	PeerID    int    // endpoint id of the remote peer service
	ConnID    string // stable connection identity, survives migration
}

// CPUState is the migratable architectural state: registers, PRNG state
// and program counter (workload step).
type CPUState struct {
	Regs     [16]uint64
	RNGState uint64
	Step     int64
}

// Network is the switch abstraction a VM uses to talk to its peer.
// It is implemented by internal/vnet; the vm package must not depend on it.
type Network interface {
	// Send delivers one datagram from vmID to the endpoint toID.
	// During migration the switch buffers and reroutes it.
	Send(vmID, toID int, connID string, payload []byte) error
}

// VM is the small custom virtual machine: sparse paged memory, 16
// registers, one PRNG, one open output file and one network connection.
type VM struct {
	mu sync.Mutex // guards status, cpu, file, accounting, paused
	// paused is set by Pause and cleared by Resume. The run loop checks
	// it at every step boundary and parks on pauseCond while true, so a
	// Pause only ever takes effect between steps, never mid-instruction.
	paused    bool
	pauseCond *sync.Cond

	ID     int
	Name   string
	Spec   WorkloadSpec
	Mem    *Memory
	File   *VFile
	RNG    *PRNG
	Regs   [16]uint64
	Step   int64
	Status Status

	net Network

	stopCh  chan struct{}
	doneCh  chan struct{}
	started bool
	wg      sync.WaitGroup

	// TickDelay slows the demo so the eye can follow migration rounds.
	// Zero means run flat out (self-tests).
	TickDelay time.Duration

	// Accounting for the UI.
	Writes       int64
	BytesWritten int64
}

// NewVM creates a VM with an empty sparse memory and its output file open.
func NewVM(id int, name string, spec WorkloadSpec) *VM {
	if spec.HotPages <= 0 {
		spec.HotPages = 1
	}
	if spec.HotPages > spec.PageCount {
		spec.HotPages = spec.PageCount
	}
	if spec.MaxBurst <= 0 || spec.MaxBurst > PageSize {
		spec.MaxBurst = 256
	}
	v := &VM{
		ID:     id,
		Name:   name,
		Spec:   spec,
		Mem:    NewMemory(spec.PageCount),
		RNG:    NewPRNG(spec.Seed),
		Status: StatusRunning,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	v.pauseCond = sync.NewCond(&v.mu)
	if spec.FileName != "" {
		v.File = NewVFile(0, spec.FileName)
	}
	return v
}

// NewDormantVM builds the target-side shell: same spec, empty memory and
// no running vCPU. Migration fills it in and then starts it; until then
// it is paused so its run loop (launched on Start) blocks at the gate.
func NewDormantVM(id int, name string, spec WorkloadSpec) *VM {
	v := NewVM(id, name, spec)
	v.Status = StatusDormant
	v.paused = true
	return v
}

// AttachNetwork plugs the VM into the virtual switch.
func (v *VM) AttachNetwork(net Network) {
	v.mu.Lock()
	v.net = net
	v.mu.Unlock()
}

// Start launches the vCPU goroutine. It is idempotent: a dormant target
// VM is constructed without running, and the migration calls Start once
// when it resumes; calling Start again is a no-op.
func (v *VM) Start() {
	v.mu.Lock()
	if v.started {
		v.mu.Unlock()
		return
	}
	v.started = true
	v.mu.Unlock()
	v.wg.Add(1)
	go v.runLoop()
}

// Stop asks the vCPU to exit (used when tearing down a finished VM).
func (v *VM) Stop() {
	v.mu.Lock()
	v.paused = false
	v.mu.Unlock()
	v.pauseCond.Broadcast()
	select {
	case <-v.stopCh:
	default:
		close(v.stopCh)
	}
	v.wg.Wait()
}

// Done returns a channel closed when the workload completes.
func (v *VM) Done() <-chan struct{} { return v.doneCh }

// Pause freezes the vCPU at the next step boundary and returns once the
// vCPU is guaranteed not to touch any VM state. It is idempotent: calling
// Pause on an already-paused VM returns immediately.
func (v *VM) Pause() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.paused = true
	if v.Status == StatusRunning {
		v.Status = StatusPaused
	}
}

// Resume lets a paused or freshly migrated vCPU continue. Idempotent and
// safe to call even if the VM was never paused (e.g. an error-recovery
// path) — it only wakes the loop when something was actually waiting.
func (v *VM) Resume() {
	v.mu.Lock()
	wasPaused := v.paused
	v.paused = false
	if v.Status == StatusPaused || v.Status == StatusDormant {
		v.Status = StatusRunning
	}
	v.mu.Unlock()
	if wasPaused {
		v.pauseCond.Broadcast()
	}
}

// IsPaused reports whether the vCPU is currently frozen.
func (v *VM) IsPaused() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.paused || v.Status == StatusDormant
}

// waitIfPaused parks the run loop while paused. Caller must NOT hold mu.
func (v *VM) waitIfPaused() bool {
	v.mu.Lock()
	for v.paused {
		// Wake periodically so a Stop can interrupt an indefinite pause.
		v.pauseCond.Wait()
	}
	status := v.Status
	v.mu.Unlock()
	return status == StatusStopped
}

// CurrentStep returns the workload step reached so far.
func (v *VM) CurrentStep() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.Step
}

// CurrentStatus returns the lifecycle status.
func (v *VM) CurrentStatus() Status {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.Status
}

// SnapshotCPU copies architectural state. Only safe while paused/dormant.
func (v *VM) SnapshotCPU() CPUState {
	v.mu.Lock()
	defer v.mu.Unlock()
	return CPUState{Regs: v.Regs, RNGState: v.RNG.State, Step: v.Step}
}

// InstallCPU loads architectural state into a dormant target VM.
func (v *VM) InstallCPU(c CPUState) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.Regs = c.Regs
	v.RNG = &PRNG{State: c.RNGState}
	if c.RNGState == 0 {
		v.RNG.State = 1
	}
	v.Step = c.Step
}

func (v *VM) runLoop() {
	defer v.wg.Done()
	defer close(v.doneCh)
	for {
		select {
		case <-v.stopCh:
			return
		default:
		}
		// Park here while Pause holds the vCPU frozen.
		if v.IsPaused() {
			if stopped := v.waitIfPaused(); stopped {
				return
			}
			select {
			case <-v.stopCh:
				return
			default:
			}
			continue
		}
		v.mu.Lock()
		status := v.Status
		step := v.Step
		v.mu.Unlock()
		if status != StatusRunning {
			// Dormant target shell or finished: park briefly.
			select {
			case <-v.stopCh:
				return
			case <-time.After(time.Millisecond):
			}
			continue
		}
		if step >= v.Spec.Steps {
			v.mu.Lock()
			v.Status = StatusStopped
			v.mu.Unlock()
			return
		}
		v.stepOnce()
		if v.TickDelay > 0 {
			select {
			case <-v.stopCh:
				return
			case <-time.After(v.TickDelay):
			}
		}
	}
}

// stepOnce executes exactly one deterministic workload instruction
// sequence. The RNG draw order is fixed, so the state after N steps is
// identical on every run and every node.
//
// All architectural state (RNG, registers, step, counters) is mutated
// under v.mu so concurrent readers (UI, migration snapshots after Pause)
// never observe a torn state. Device I/O (memory page table, file,
// network) uses each device's own lock and is performed without v.mu.
func (v *VM) stepOnce() {
	spec := v.Spec

	v.mu.Lock()
	step := v.Step
	draw := v.RNG.Uint64()
	v.Regs[0] = draw
	v.Regs[int(step%16)] ^= draw

	var (
		doWrite         bool
		pid, burst, off int
		writeByte       byte
		fileRec         []byte
		netPayload      []byte
		net             Network
	)
	if v.RNG.Float64() < spec.DirtyProb {
		doWrite = true
		if spec.HotPages < spec.PageCount && v.RNG.Float64() < 0.8 {
			pid = v.RNG.Intn(spec.HotPages)
		} else {
			pid = v.RNG.Intn(spec.PageCount)
		}
		burst = 1 + v.RNG.Intn(spec.MaxBurst)
		if burst > PageSize {
			burst = PageSize
		}
		off = v.RNG.Intn(PageSize - burst + 1)
		writeByte = byte(v.RNG.Uint64())
	}
	if spec.FileEvery > 0 && spec.FileName != "" && step%spec.FileEvery == 0 {
		fileRec = make([]byte, 32)
		for i := range fileRec {
			fileRec[i] = byte(v.RNG.Uint64())
		}
	}
	if spec.PeerEvery > 0 && step%spec.PeerEvery == 0 {
		netPayload = make([]byte, 24)
		for i := range netPayload {
			netPayload[i] = byte(v.RNG.Uint64())
		}
		net = v.net
	}
	v.Step = step + 1
	v.mu.Unlock()

	// Device I/O outside v.mu; each device has its own lock.
	if doWrite {
		v.Mem.WritePattern(pid, off, burst, writeByte)
		v.mu.Lock()
		v.Writes++
		v.BytesWritten += int64(burst)
		v.mu.Unlock()
	}
	if fileRec != nil {
		v.File.Append(fileRec, step)
	}
	if net != nil {
		// A blocked/buffering switch never breaks the workload.
		_ = net.Send(v.ID, spec.PeerID, spec.ConnID, netPayload)
	}
}

// StateHash folds every piece of architectural and device state into one
// number: memory pages, registers, PRNG, step counter and open file.
// Two VMs with equal hashes computed identically, migration included.
func (v *VM) StateHash() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	h := newFNV()
	h.WriteString(fmt.Sprintf("vm:%d:step:%d:rng:%d:", v.ID, v.Step, v.RNG.State))
	for i, r := range v.Regs {
		h.WriteString(fmt.Sprintf("r%d=%d;", i, r))
	}
	hm := v.Mem.Hash()
	h.WriteString(fmt.Sprintf("mem:%d:", hm))
	if v.File != nil {
		v.File.Hash(h)
	}
	return h.Sum64()
}

// Release frees all VM-owned memory on the source after a successful
// migration. Returns how long the release took (measured by the caller's
// wrapper, but the VM also stamps it for the UI).
func (v *VM) Release() time.Duration {
	start := time.Now()
	v.Stop()
	v.Mem.Release()
	if v.File != nil {
		v.File.mu.Lock()
		v.File.Content = nil
		v.File.Journal = nil
		v.File.mu.Unlock()
	}
	d := time.Since(start)
	v.mu.Lock()
	v.Status = StatusReleased
	v.mu.Unlock()
	return d
}
