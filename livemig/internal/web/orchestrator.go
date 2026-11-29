package web

import (
	"fmt"
	"sync"
	"time"

	"livemig/internal/estimate"
	"livemig/internal/link"
	"livemig/internal/migrate"
	"livemig/internal/node"
	"livemig/internal/queue"
	"livemig/internal/vm"
	"livemig/internal/vnet"
)

// Orchestrator owns the simulated cluster: nodes, the switch, the queue
// and the full migration history that powers the web UI and replay.
type Orchestrator struct {
	mu sync.Mutex

	nodes map[string]*node.Node
	// vmID -> current node name
	vmNode map[int]string
	// vmID -> VM
	vms map[int]*vm.VM
	// per ordered node-pair link, keyed "a->b"
	links map[string]*link.Link

	sw    *vnet.Switch
	queue *queue.Queue

	history []*migrate.Result
	// listeners are pushed a short event string when something changes,
	// so the web page can poll a lightweight event feed.
	listeners map[int]chan string
	nextLis   int

	extraMemLimit int64
	bandwidth     int64
	latency       time.Duration
}

// Config for a demo cluster.
type Config struct {
	NodeNames     []string
	ExtraMemLimit int64
	Bandwidth     int64
	Latency       time.Duration
}

// NewOrchestrator builds nodes, the switch and the queue.
func NewOrchestrator(cfg Config) *Orchestrator {
	o := &Orchestrator{
		nodes:         make(map[string]*node.Node),
		vmNode:        make(map[int]string),
		vms:           make(map[int]*vm.VM),
		links:         make(map[string]*link.Link),
		sw:            vnet.NewSwitch(),
		queue:         queue.New(),
		listeners:     make(map[int]chan string),
		extraMemLimit: cfg.ExtraMemLimit,
		bandwidth:     cfg.Bandwidth,
		latency:       cfg.Latency,
	}
	for _, n := range cfg.NodeNames {
		o.nodes[n] = node.New(n, cfg.ExtraMemLimit)
	}
	return o
}

// Switch exposes the virtual switch (peer registration, stats).
func (o *Orchestrator) Switch() *vnet.Switch { return o.sw }

// Nodes exposes the node map for the UI.
func (o *Orchestrator) Nodes() map[string]*node.Node { return o.nodes }

// linkFor returns (creating if needed) the simulated link between nodes.
func (o *Orchestrator) linkFor(a, b string) *link.Link {
	key := a + "->" + b
	if l, ok := o.links[key]; ok {
		return l
	}
	l := link.New(o.bandwidth, o.latency)
	o.links[key] = l
	return l
}

// CreateVM builds and starts a VM on a node and registers it everywhere.
func (o *Orchestrator) CreateVM(id int, name, nodeName string, spec vm.WorkloadSpec, tickDelay time.Duration) (*vm.VM, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, ok := o.nodes[nodeName]; !ok {
		return nil, fmt.Errorf("unknown node %s", nodeName)
	}
	if _, exists := o.vms[id]; exists {
		return nil, fmt.Errorf("vm id %d already exists", id)
	}
	v := vm.NewVM(id, name, spec)
	v.TickDelay = tickDelay
	v.AttachNetwork(o.sw)
	o.nodes[nodeName].AddVM(v)
	o.vms[id] = v
	o.vmNode[id] = nodeName
	o.sw.RegisterVM(id, nodeName)
	v.Start()
	return v, nil
}

// RegisterPeer adds a stationary network peer.
func (o *Orchestrator) RegisterPeer(id int, nodeName string) {
	o.sw.RegisterPeer(id, nodeName)
}

// NodeOf returns the node currently hosting a VM.
func (o *Orchestrator) NodeOf(vmID int) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.vmNode[vmID]
}

// VM returns a VM by id.
func (o *Orchestrator) VM(id int) *vm.VM {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.vms[id]
}

// EnqueueMigration predicts downtime and queues the request. The queue
// orders multiple requests by predicted downtime (smallest first).
func (o *Orchestrator) EnqueueMigration(vmID int, targetNode string, crash migrate.CrashPlan) (string, error) {
	o.mu.Lock()
	v, ok := o.vms[vmID]
	if !ok {
		o.mu.Unlock()
		return "", fmt.Errorf("unknown vm %d", vmID)
	}
	sourceNode := o.vmNode[vmID]
	if _, ok := o.nodes[targetNode]; !ok {
		o.mu.Unlock()
		return "", fmt.Errorf("unknown target node %s", targetNode)
	}
	if sourceNode == targetNode {
		o.mu.Unlock()
		return "", fmt.Errorf("vm %d already on %s", vmID, targetNode)
	}
	lk := o.linkFor(sourceNode, targetNode)
	o.mu.Unlock()

	rate := estimate.SampleDirtyRate(v, 40*time.Millisecond)
	pred := estimate.Predict(estimate.Inputs{
		ResidentPages:   v.Mem.ResidentPages(),
		PageSize:        vm.PageSize,
		Bandwidth:       lk.Bandwidth,
		Latency:         lk.Latency,
		DirtyPagesPerMs: rate,
		MaxRounds:       30,
	})
	id := fmt.Sprintf("mig-%d-%d", vmID, time.Now().UnixNano())
	o.queue.Enqueue(&queue.Item{
		VMID:       vmID,
		VMName:     v.Name,
		SourceNode: sourceNode,
		TargetNode: targetNode,
		Prediction: pred,
		CrashKey:   crashKey(crash),
	})
	o.broadcast(fmt.Sprintf("queued %s -> %s (pred downtime %s)", v.Name, targetNode, pred.EstimatedDowntime))
	return id, nil
}

// ProcessQueue runs all queued migrations sequentially in priority order.
// Each gets its own controller bound to the right node pair.
func (o *Orchestrator) ProcessQueue() {
	for {
		item := o.queue.Pop()
		if item == nil {
			return
		}
		o.runOne(item)
	}
}

// runOne executes a single queued migration and records the result.
func (o *Orchestrator) runOne(item *queue.Item) {
	o.mu.Lock()
	src := o.nodes[item.SourceNode]
	dst := o.nodes[item.TargetNode]
	lk := o.links[item.SourceNode+"->"+item.TargetNode]
	vmID := item.VMID
	o.mu.Unlock()

	ctrl := migrate.NewController(src, dst, o.sw, lk)
	crash := parseCrashKey(item.CrashKey)
	migID := fmt.Sprintf("mig-%d-%d", vmID, time.Now().UnixNano())

	o.broadcast(fmt.Sprintf("migrating %s: %s -> %s", item.VMName, item.SourceNode, item.TargetNode))
	res, err := ctrl.Migrate(migID, vmID, &crash)

	o.mu.Lock()
	if res != nil {
		o.history = append(o.history, res)
	}
	if err == nil && res != nil && res.Status == "succeeded" {
		// Update location bookkeeping; the new VM object lives on dst.
		o.vmNode[vmID] = item.TargetNode
		if newVM := dst.VM(vmID); newVM != nil {
			o.vms[vmID] = newVM
		}
		o.queue.MarkDone(item.VMName)
	}
	o.mu.Unlock()

	if err != nil {
		o.broadcast(fmt.Sprintf("migration of %s failed: %v", item.VMName, err))
	} else {
		o.broadcast(fmt.Sprintf("migration of %s succeeded in %s", item.VMName, res.Downtime))
	}
}

// History returns all migration records (newest last).
func (o *Orchestrator) History() []*migrate.Result {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]*migrate.Result, len(o.history))
	copy(out, o.history)
	return out
}

// ResultByID finds one migration record.
func (o *Orchestrator) ResultByID(id string) *migrate.Result {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, r := range o.history {
		if r.MigrationID == id {
			return r
		}
	}
	return nil
}

// QueueSnapshot exposes the waiting queue for the UI.
func (o *Orchestrator) QueueSnapshot() []queue.Item { return o.queue.List() }

// ClusterSnapshot is the JSON DTO for the dashboard.
type ClusterSnapshot struct {
	Nodes      map[string]node.Snapshot  `json:"nodes"`
	VMs        []VMSnapshot              `json:"vms"`
	QueueLen   int                       `json:"queueLen"`
	HistoryLen int                       `json:"historyLen"`
	ConnStats  map[string]vnet.ConnStats `json:"connStats"`
}

// VMSnapshot is the per-VM DTO.
type VMSnapshot struct {
	ID            int    `json:"id"`
	Name          string `json:"name"`
	Node          string `json:"node"`
	Status        string `json:"status"`
	Step          int64  `json:"step"`
	TotalSteps    int64  `json:"totalSteps"`
	ResidentPages int    `json:"residentPages"`
	ResidentBytes int64  `json:"residentBytes"`
	VirtualBytes  int64  `json:"virtualBytes"`
	Writes        int64  `json:"writes"`
	FileBytes     int    `json:"fileBytes"`
}

// Snapshot builds the dashboard payload.
func (o *Orchestrator) Snapshot() ClusterSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	snap := ClusterSnapshot{
		Nodes:      make(map[string]node.Snapshot),
		ConnStats:  o.sw.SnapshotStats(),
		QueueLen:   o.queue.Len(),
		HistoryLen: len(o.history),
	}
	for name, n := range o.nodes {
		snap.Nodes[name] = n.Snapshot()
	}
	for id, v := range o.vms {
		fb := 0
		if v.File != nil {
			fb = v.File.Size()
		}
		snap.VMs = append(snap.VMs, VMSnapshot{
			ID:            id,
			Name:          v.Name,
			Node:          o.vmNode[id],
			Status:        string(v.Status),
			Step:          v.Step,
			TotalSteps:    v.Spec.Steps,
			ResidentPages: v.Mem.ResidentPages(),
			ResidentBytes: v.Mem.ResidentBytes(),
			VirtualBytes:  v.Mem.VirtualBytes(),
			Writes:        v.Writes,
			FileBytes:     fb,
		})
	}
	return snap
}

// Subscribe returns a channel fed change events and a cancel func.
func (o *Orchestrator) Subscribe() (<-chan string, func()) {
	ch := make(chan string, 16)
	o.mu.Lock()
	id := o.nextLis
	o.nextLis++
	o.listeners[id] = ch
	o.mu.Unlock()
	return ch, func() {
		o.mu.Lock()
		delete(o.listeners, id)
		o.mu.Unlock()
	}
}

func (o *Orchestrator) broadcast(msg string) {
	o.mu.Lock()
	chans := make([]chan string, 0, len(o.listeners))
	for _, ch := range o.listeners {
		chans = append(chans, ch)
	}
	o.mu.Unlock()
	for _, ch := range chans {
		select {
		case ch <- msg:
		default: // never block the migration path on a slow UI
		}
	}
}

// crashKey / parseCrashKey ferry a CrashPlan through the queue item,
// which intentionally stays free of migrate-package types in its fields.
func crashKey(c migrate.CrashPlan) string {
	return string(c.CrashSourceAt) + "|" + string(c.CrashTargetAt)
}

func parseCrashKey(k string) migrate.CrashPlan {
	var c migrate.CrashPlan
	if k == "|" {
		return c
	}
	var s, t string
	for i := 0; i < len(k); i++ {
		if k[i] == '|' {
			s, t = k[:i], k[i+1:]
			break
		}
	}
	c.CrashSourceAt = migrate.Phase(s)
	c.CrashTargetAt = migrate.Phase(t)
	return c
}
