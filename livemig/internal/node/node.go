package node

import (
	"fmt"
	"sync"

	"livemig/internal/vm"
)

// Node is one simulated cluster machine. It hosts VMs and accounts for
// the memory they occupy. The migration sender on a source node must stay
// under an explicit extra-memory budget (the bounded-buffer rule).
type Node struct {
	mu sync.Mutex

	Name string
	vms  map[int]*vm.VM
	// extraMemoryHighWater is the peak bytes used by in-flight migration
	// page copies on top of resident VM memory.
	extraMemory          int64
	extraMemoryHighWater int64
	extraMemoryLimit     int64
}

// New creates a node. extraMemoryLimit caps migration-side buffering.
func New(name string, extraMemoryLimit int64) *Node {
	return &Node{
		Name:             name,
		vms:              make(map[int]*vm.VM),
		extraMemoryLimit: extraMemoryLimit,
	}
}

// AddVM registers a VM on the node.
func (n *Node) AddVM(v *vm.VM) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.vms[v.ID] = v
}

// RemoveVM unregisters a VM.
func (n *Node) RemoveVM(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.vms, id)
}

// VM returns a hosted VM.
func (n *Node) VM(id int) *vm.VM {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.vms[id]
}

// VMIDs lists hosted VM ids.
func (n *Node) VMIDs() []int {
	n.mu.Lock()
	defer n.mu.Unlock()
	ids := make([]int, 0, len(n.vms))
	for id := range n.vms {
		ids = append(ids, id)
	}
	return ids
}

// ResidentBytes sums memory actually occupied by hosted VMs.
func (n *Node) ResidentBytes() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	var total int64
	for _, v := range n.vms {
		total += v.Mem.ResidentBytes()
	}
	return total
}

// ExtraMemoryLimit returns the configured cap on migration buffers.
func (n *Node) ExtraMemoryLimit() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.extraMemoryLimit
}

// AcquireExtra reserves bytes of migration buffer space, blocking the
// sender (via the returned release func) instead of exceeding the cap.
// It implements requirement 1: source-side extra memory can never pass
// the fixed limit, no matter how many pages are dirty.
func (n *Node) AcquireExtra(bytes int64) (release func(), err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if bytes > n.extraMemoryLimit {
		return nil, fmt.Errorf("node %s: single buffer %d exceeds extra-memory limit %d",
			n.Name, bytes, n.extraMemoryLimit)
	}
	if n.extraMemory+bytes > n.extraMemoryLimit {
		return nil, fmt.Errorf("node %s: extra memory %d+%d would exceed limit %d",
			n.Name, n.extraMemory, bytes, n.extraMemoryLimit)
	}
	n.extraMemory += bytes
	if n.extraMemory > n.extraMemoryHighWater {
		n.extraMemoryHighWater = n.extraMemory
	}
	released := false
	return func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if released {
			return
		}
		released = true
		n.extraMemory -= bytes
		if n.extraMemory < 0 {
			n.extraMemory = 0
		}
	}, nil
}

// ExtraMemory returns current and peak migration buffer usage.
func (n *Node) ExtraMemory() (current, highWater, limit int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.extraMemory, n.extraMemoryHighWater, n.extraMemoryLimit
}

// Snapshot is a UI DTO for node state.
type Snapshot struct {
	Name                 string `json:"name"`
	ResidentBytes        int64  `json:"residentBytes"`
	ExtraMemory          int64  `json:"extraMemory"`
	ExtraMemoryHighWater int64  `json:"extraMemoryHighWater"`
	ExtraMemoryLimit     int64  `json:"extraMemoryLimit"`
	VMCount              int    `json:"vmCount"`
}

// Snapshot reads node accounting for the web UI.
func (n *Node) Snapshot() Snapshot {
	n.mu.Lock()
	defer n.mu.Unlock()
	var resident int64
	for _, v := range n.vms {
		resident += v.Mem.ResidentBytes()
	}
	return Snapshot{
		Name:                 n.Name,
		ResidentBytes:        resident,
		ExtraMemory:          n.extraMemory,
		ExtraMemoryHighWater: n.extraMemoryHighWater,
		ExtraMemoryLimit:     n.extraMemoryLimit,
		VMCount:              len(n.vms),
	}
}
