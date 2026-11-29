package vm

import (
	"fmt"
	"sync"
)

// VFile is a VM's view of an open file. The workload only appends
// (reconstruction pipelines write checkpoints/results sequentially), so
// migration can transfer the file incrementally: the target receives the
// bytes it is missing, in order, exactly once.
type VFile struct {
	mu      sync.Mutex
	ID      int
	Name    string
	Content []byte
	// Journal records every append as (offset, length). It is the
	// authoritative write history; the target replays it to prove no
	// write is lost or duplicated.
	Journal []FileOp
	Closed  bool
}

// FileOp is one recorded append/seek operation.
type FileOp struct {
	Offset int
	Length int
	Step   int64 // workload step that issued the write
}

// NewVFile opens an empty virtual file.
func NewVFile(id int, name string) *VFile {
	return &VFile{ID: id, Name: name}
}

// Append appends bytes and journals the operation.
func (f *VFile) Append(data []byte, step int64) FileOp {
	f.mu.Lock()
	defer f.mu.Unlock()
	off := len(f.Content)
	f.Content = append(f.Content, data...)
	op := FileOp{Offset: off, Length: len(data), Step: step}
	f.Journal = append(f.Journal, op)
	return op
}

// Size returns the current file length.
func (f *VFile) Size() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.Content)
}

// Lock/Unlock expose the file's lock to the migration engine, which must
// read content and journal together as one consistent snapshot.
func (f *VFile) Lock()   { f.mu.Lock() }
func (f *VFile) Unlock() { f.mu.Unlock() }

// ContentLen returns the current content length under the caller's lock.
func (f *VFile) ContentLen() int { return len(f.Content) }

// TailAndJournal returns a copy of the bytes past offset `have` and the
// journal ops starting at/after that offset. Caller must hold f.Lock().
func (f *VFile) TailAndJournal(have int) (tail []byte, ops []FileOp) {
	tail = append(tail, f.Content[have:]...)
	for _, op := range f.Journal {
		if op.Offset >= have {
			ops = append(ops, op)
		}
	}
	return tail, ops
}

// Snapshot returns a deep copy for hashing/transfer.
func (f *VFile) Snapshot() *VFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := &VFile{ID: f.ID, Name: f.Name, Closed: f.Closed}
	cp.Content = append(cp.Content, f.Content...)
	cp.Journal = append(cp.Journal, f.Journal...)
	return cp
}

// AppendFrom appends bytes that must begin exactly at the target's current
// end of file. Any gap or overlap means migration bookkeeping is wrong, so
// it is a hard error rather than silent data corruption.
func (f *VFile) AppendFrom(data []byte, ops []FileOp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	expected := len(f.Content)
	for _, op := range ops {
		if op.Offset != expected {
			return fmt.Errorf("file %s journal gap: target offset %d, op expects %d",
				f.Name, expected, op.Offset)
		}
		if op.Offset+op.Length > len(data)+expected {
			return fmt.Errorf("file %s op overruns transferred chunk", f.Name)
		}
		expected = op.Offset + op.Length
	}
	if expected != len(f.Content)+len(data) {
		return fmt.Errorf("file %s length mismatch: ops cover %d bytes, chunk has %d",
			f.Name, expected-len(f.Content), len(data))
	}
	f.Content = append(f.Content, data...)
	f.Journal = append(f.Journal, ops...)
	return nil
}

// Hash folds name, content and journal into one hash.
func (f *VFile) Hash(h *fnvHash) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h.WriteString(fmt.Sprintf("file:%d:%s:", f.ID, f.Name))
	h.Write(f.Content)
	for _, op := range f.Journal {
		h.WriteString(fmt.Sprintf("op:%d:%d:%d;", op.Offset, op.Length, op.Step))
	}
}
