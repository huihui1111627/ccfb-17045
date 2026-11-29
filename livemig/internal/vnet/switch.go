package vnet

import (
	"fmt"
	"sync"
	"time"
)

// Datagram is one message delivered over a virtual connection.
type Datagram struct {
	Seq       int
	FromVM    int
	ToID      int
	ConnID    string
	Payload   []byte
	Timestamp time.Time
}

// Endpoint is either a VM (identified by its VM id) or a fixed peer
// service. Location says which simulated node currently hosts it.
type Endpoint struct {
	ID     int
	IsPeer bool
	Node   string
	// Buffered holds messages that arrived while the endpoint's VM was
	// in migration downtime. Flushed in order after the reroute.
}

// Switch is the whole virtual network. Peers never move; VMs move, and
// the switch keeps a connection table so peers keep using the same
// connection id without ever reconnecting.
type Switch struct {
	mu sync.Mutex

	endpoints map[int]*Endpoint
	// location[vmID] = node name; updated atomically on reroute.
	location map[int]string
	// connections: connID -> ordered list of delivered datagrams
	delivered map[string][]*Datagram
	// buffers keyed by vm id while it is in downtime
	buffers   map[int][]*Datagram
	migrating map[int]bool

	seq map[string]int

	// Stats per connection, for the UI and for correctness checks.
	Stats map[string]*ConnStats
}

// ConnStats counts what happened on one virtual connection.
type ConnStats struct {
	ConnID    string
	Sent      int
	Delivered int
	Buffered  int
	Reroutes  int
	Dropped   int
}

// NewSwitch creates an empty virtual switch.
func NewSwitch() *Switch {
	return &Switch{
		endpoints: make(map[int]*Endpoint),
		location:  make(map[int]string),
		delivered: make(map[string][]*Datagram),
		buffers:   make(map[int][]*Datagram),
		migrating: make(map[int]bool),
		seq:       make(map[string]int),
		Stats:     make(map[string]*ConnStats),
	}
}

// RegisterPeer adds a stationary peer service on a node.
func (s *Switch) RegisterPeer(id int, node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endpoints[id] = &Endpoint{ID: id, IsPeer: true, Node: node}
	s.location[id] = node
}

// RegisterVM records where a VM currently lives.
func (s *Switch) RegisterVM(vmID int, node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endpoints[vmID] = &Endpoint{ID: vmID, IsPeer: false, Node: node}
	s.location[vmID] = node
}

// Location returns the node currently hosting vmID.
func (s *Switch) Location(vmID int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.location[vmID]
}

// BeginMigration marks a VM as entering downtime: messages to it are
// buffered from now until Reroute completes.
func (s *Switch) BeginMigration(vmID int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.migrating[vmID] = true
}

// Reroute points a VM's connection at its new node and flushes everything
// buffered during downtime in original order. The peer side only observes
// that replies keep arriving on the same connection id — no reconnect.
func (s *Switch) Reroute(vmID int, newNode string) (flushed int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ep, ok := s.endpoints[vmID]
	if !ok {
		return 0, fmt.Errorf("switch: unknown vm %d", vmID)
	}
	ep.Node = newNode
	s.location[vmID] = newNode

	buf := s.buffers[vmID]
	delete(s.buffers, vmID)
	delete(s.migrating, vmID)

	// Re-deliver buffered messages through the normal path, preserving
	// ordering. The peer endpoint is stationary, so nothing can block.
	for _, dg := range buf {
		s.deliverLocked(dg)
	}
	return len(buf), nil
}

// Send implements vm.Network. A datagram from a migrating VM or to a
// migrating endpoint is buffered, never dropped.
func (s *Switch) Send(fromVM, toID int, connID string, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.endpoints[toID]; !ok {
		if st := s.Stats[connID]; st != nil {
			st.Dropped++
		}
		return fmt.Errorf("switch: unknown endpoint %d", toID)
	}
	s.seq[connID]++
	dg := &Datagram{
		Seq:       s.seq[connID],
		FromVM:    fromVM,
		ToID:      toID,
		ConnID:    connID,
		Payload:   append([]byte(nil), payload...),
		Timestamp: time.Now(),
	}
	st, ok := s.Stats[connID]
	if !ok {
		st = &ConnStats{ConnID: connID}
		s.Stats[connID] = st
	}
	st.Sent++

	// If either side is the migrating VM, hold the message.
	if s.migrating[fromVM] {
		s.buffers[fromVM] = append(s.buffers[fromVM], dg)
		st.Buffered++
		return nil
	}
	if s.migrating[toID] {
		s.buffers[toID] = append(s.buffers[toID], dg)
		st.Buffered++
		return nil
	}
	s.deliverLocked(dg)
	return nil
}

// deliverLocked appends to the connection's ordered delivery log.
func (s *Switch) deliverLocked(dg *Datagram) {
	s.delivered[dg.ConnID] = append(s.delivered[dg.ConnID], dg)
	st := s.Stats[dg.ConnID]
	if st == nil {
		st = &ConnStats{ConnID: dg.ConnID}
		s.Stats[dg.ConnID] = st
	}
	st.Delivered++
}

// Delivered returns the ordered datagrams received on a connection.
func (s *Switch) Delivered(connID string) []*Datagram {
	s.mu.Lock()
	defer s.mu.Unlock()
	log := s.delivered[connID]
	cp := make([]*Datagram, len(log))
	copy(cp, log)
	return cp
}

// SnapshotStats returns a copy of all connection stats for the UI.
func (s *Switch) SnapshotStats() map[string]ConnStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]ConnStats, len(s.Stats))
	for k, v := range s.Stats {
		out[k] = *v
	}
	return out
}

// IsMigrating reports whether a VM is currently in downtime.
func (s *Switch) IsMigrating(vmID int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.migrating[vmID]
}
