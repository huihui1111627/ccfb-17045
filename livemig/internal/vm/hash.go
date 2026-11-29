package vm

// FNV-1a 64-bit, implemented locally so no package outside the stdlib is
// needed and the exact hashing semantics stay under our control.
const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

type fnvHash struct{ state uint64 }

func newFNV() *fnvHash { return &fnvHash{state: fnvOffset64} }

func (h *fnvHash) Write(b []byte) {
	for _, c := range b {
		h.state ^= uint64(c)
		h.state *= fnvPrime64
	}
}

func (h *fnvHash) WriteString(s string) {
	for i := 0; i < len(s); i++ {
		h.state ^= uint64(s[i])
		h.state *= fnvPrime64
	}
}

func (h *fnvHash) Sum64() uint64 { return h.state }

// sortInts is an in-place ascending sort without pulling in sort package
// name collisions; simple heapsort, fine for the sizes we hash.
func sortInts(a []int) {
	n := len(a)
	for i := n/2 - 1; i >= 0; i-- {
		heapSift(a, n, i)
	}
	for i := n - 1; i > 0; i-- {
		a[0], a[i] = a[i], a[0]
		heapSift(a, i, 0)
	}
}

func heapSift(a []int, n, i int) {
	for {
		largest := i
		l := 2*i + 1
		r := 2*i + 2
		if l < n && a[l] > a[largest] {
			largest = l
		}
		if r < n && a[r] > a[largest] {
			largest = r
		}
		if largest == i {
			return
		}
		a[i], a[largest] = a[largest], a[i]
		i = largest
	}
}
