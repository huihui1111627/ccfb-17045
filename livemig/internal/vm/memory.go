package vm

import (
	"fmt"
	"sync"
)

// PageSize is the size of one virtual memory page in bytes.
const PageSize = 4096

// Page is a single memory page. Data is always a full PageSize byte slice;
// pages that have never been touched do not exist at all (sparse memory),
// so a multi-GB VM only costs memory for the pages it actually uses.
type Page struct {
	ID   int
	Data []byte
	// Gen is the "dirty generation": each pre-copy round bumps the
	// memory-wide generation counter, and writing a page stamps it with
	// the current generation. Pages whose Gen >= roundGen were dirtied
	// during or after that round.
	Gen int64
}

// Memory is the VM's sparse, dirty-tracked page table.
type Memory struct {
	mu      sync.RWMutex
	pageCnt int
	pages   map[int]*Page
	gen     int64
}

// NewMemory creates a page table spanning pageCount pages (virtual size
// pageCount*PageSize bytes). No backing storage is allocated up front.
func NewMemory(pageCount int) *Memory {
	return &Memory{
		pageCnt: pageCount,
		pages:   make(map[int]*Page),
		gen:     1,
	}
}

// PageCount returns the total number of pages in the address space.
func (m *Memory) PageCount() int { return m.pageCnt }

// VirtualBytes returns the configured virtual memory size in bytes.
func (m *Memory) VirtualBytes() int64 { return int64(m.pageCnt) * PageSize }

// ResidentPages returns how many pages are currently allocated.
func (m *Memory) ResidentPages() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.pages)
}

// ResidentBytes returns the currently allocated byte count (excluding map
// overhead, matching what a real migration would account for).
func (m *Memory) ResidentBytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int64(len(m.pages)) * PageSize
}

// BumpGen starts a new dirty-tracking generation and returns it. Every
// subsequent write stamps its page with this generation.
func (m *Memory) BumpGen() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gen++
	return m.gen
}

// CurrentGen returns the current dirty generation.
func (m *Memory) CurrentGen() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.gen
}

// LoadByte reads one byte, allocating nothing. Unmapped memory reads as 0.
func (m *Memory) LoadByte(addr int) byte {
	pid := addr / PageSize
	off := addr % PageSize
	m.mu.RLock()
	p := m.pages[pid]
	m.mu.RUnlock()
	if p == nil {
		return 0
	}
	return p.Data[off]
}

// StoreByte writes one byte, allocating the page on first touch and
// stamping the current dirty generation.
func (m *Memory) StoreByte(addr int, val byte) {
	pid := addr / PageSize
	off := addr % PageSize
	m.mu.Lock()
	p, ok := m.pages[pid]
	if !ok {
		p = &Page{ID: pid, Data: make([]byte, PageSize), Gen: m.gen}
		m.pages[pid] = p
	}
	p.Data[off] = val
	p.Gen = m.gen
	m.mu.Unlock()
}

// WritePattern fills part of a page with a deterministic byte pattern.
// It is the workload's main write path.
func (m *Memory) WritePattern(pid, off, length int, b byte) {
	if pid < 0 || pid >= m.pageCnt {
		panic(fmt.Sprintf("page id %d out of range [0,%d)", pid, m.pageCnt))
	}
	if off < 0 || off+length > PageSize {
		panic("write crosses page boundary")
	}
	m.mu.Lock()
	p, ok := m.pages[pid]
	if !ok {
		p = &Page{ID: pid, Data: make([]byte, PageSize), Gen: m.gen}
		m.pages[pid] = p
	}
	for i := off; i < off+length; i++ {
		p.Data[i] = b
	}
	p.Gen = m.gen
	m.mu.Unlock()
}

// SnapshotPage returns a defensive copy of one page plus its dirty
// generation. Returns nil if the page has never been allocated. The copy
// is what gets handed to the network sender, so the sender never holds a
// reference into the live page table.
func (m *Memory) SnapshotPage(pid int) *Page {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pages[pid]
	if !ok {
		return nil
	}
	cp := make([]byte, PageSize)
	copy(cp, p.Data)
	return &Page{ID: pid, Data: cp, Gen: p.Gen}
}

// SnapshotPagesSince returns copies of every page whose dirty generation
// is >= sinceGen. Used for pre-copy rounds and the final stop-and-copy
// scan. The returned generation map says when each page was last dirtied.
func (m *Memory) SnapshotPagesSince(sinceGen int64) (pages []*Page) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, p := range m.pages {
		if p.Gen >= sinceGen {
			cp := make([]byte, PageSize)
			copy(cp, p.Data)
			pages = append(pages, &Page{ID: p.ID, Data: cp, Gen: p.Gen})
		}
	}
	return pages
}

// SnapshotAllPages returns copies of every resident page (stop-and-copy
// after the vCPU is paused, plus the cold full-copy baseline comparison).
func (m *Memory) SnapshotAllPages() []*Page {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Page, 0, len(m.pages))
	for _, p := range m.pages {
		cp := make([]byte, PageSize)
		copy(cp, p.Data)
		out = append(out, &Page{ID: p.ID, Data: cp, Gen: p.Gen})
	}
	return out
}

// DirtyPageIDsSince lists page ids whose generation is >= sinceGen.
func (m *Memory) DirtyPageIDsSince(sinceGen int64) []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []int
	for id, p := range m.pages {
		if p.Gen >= sinceGen {
			ids = append(ids, id)
		}
	}
	return ids
}

// DirtyCountSince returns how many distinct pages were dirtied at/after
// the given generation. A page written ten times in a round counts once.
func (m *Memory) DirtyCountSince(sinceGen int64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := 0
	for _, p := range m.pages {
		if p.Gen >= sinceGen {
			n++
		}
	}
	return n
}

// InstallPage is the target-side receiver: put an incoming page copy into
// this (dormant) page table, overwriting any earlier round's version.
func (m *Memory) InstallPage(p *Page) {
	if p.ID < 0 || p.ID >= m.pageCnt {
		panic(fmt.Sprintf("install page id %d out of range", p.ID))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.pages[p.ID]
	if !ok {
		existing = &Page{ID: p.ID, Data: make([]byte, PageSize)}
		m.pages[p.ID] = existing
	}
	copy(existing.Data, p.Data)
	existing.Gen = p.Gen
}

// Release drops every backing page. After Release the memory is empty;
// callers measure the wall time this takes for the UI's "free duration".
func (m *Memory) Release() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pages = make(map[int]*Page)
}

// Hash folds all resident page contents and their ids into one FNV-1a
// hash so two VMs can be compared for exact memory equality.
func (m *Memory) Hash() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h := newFNV()
	// Iterate in id order so the hash does not depend on map ordering.
	ids := make([]int, 0, len(m.pages))
	for id := range m.pages {
		ids = append(ids, id)
	}
	// small insertion-sort-free sort
	sortInts(ids)
	for _, id := range ids {
		p := m.pages[id]
		h.WriteString(fmt.Sprintf("%d:", id))
		h.Write(p.Data)
	}
	return h.Sum64()
}
