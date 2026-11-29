package vm

// PRNG is a deterministic xorshift64* pseudo-random number generator.
// Its state lives in VM registers so it is carried over during migration;
// given the same seed it produces the exact same sequence on every node.
type PRNG struct {
	State uint64
}

// NewPRNG creates a generator. A zero seed is remapped to 1 because
// xorshift would otherwise stay stuck at zero forever.
func NewPRNG(seed uint64) *PRNG {
	if seed == 0 {
		seed = 1
	}
	return &PRNG{State: seed}
}

// Uint64 returns the next 64-bit pseudo-random value (xorshift64*).
func (p *PRNG) Uint64() uint64 {
	x := p.State
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	p.State = x
	return x * 2685821657736338717
}

// Intn returns a non-negative pseudo-random int in [0, n). n must be > 0.
func (p *PRNG) Intn(n int) int {
	if n <= 0 {
		panic("Intn with non-positive bound")
	}
	return int(p.Uint64() % uint64(n))
}

// Float64 returns a pseudo-random float in [0, 1).
func (p *PRNG) Float64() float64 {
	return float64(p.Uint64()>>11) / float64(uint64(1)<<53)
}
