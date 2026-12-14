package paged

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
)

// Sorted keys define a binary radix tree. Suppress unary nodes, so a
// subtree can be represented by its first key and digest regardless of
// physical packing. Leaves and forks have distinct input widths.
type frontier struct {
	Last    [keyWidth]byte
	Top     [32]byte
	Left    [8 * keyWidth][32]byte
	Pending [keyWidth]byte
	Started bool
}

func commonBits(a, b []byte) int {
	for i, v := range a {
		if v != b[i] {
			return i*8 + bits.LeadingZeros8(v^b[i])
		}
	}
	return len(a) * 8
}

func (f *frontier) fold(depth int) {
	for i := keyWidth - 1; i >= depth/8; i-- {
		for f.Pending[i] != 0 {
			bit := bits.Len8(f.Pending[i]) - 1
			pos := 8*i + bit
			if pos < depth {
				return
			}
			var pair [64]byte
			copy(pair[:], f.Left[pos][:])
			copy(pair[32:], f.Top[:])
			f.Top = sha256.Sum256(pair[:])
			f.Pending[i] &^= 1 << bit
		}
	}
}

func (f *frontier) push(key []byte, hash [32]byte) {
	if f.Started {
		depth := commonBits(f.Last[:], key)
		f.fold(depth)
		f.Left[depth] = f.Top
		f.Pending[depth/8] |= 1 << (depth % 8)
	}
	copy(f.Last[:], key)
	f.Top = hash
	f.Started = true
}

func (f *frontier) record(r Record) {
	var raw [recordWidth]byte
	binary.Encode(raw[:], binary.BigEndian, r)
	f.push(raw[:], sha256.Sum256(raw[:]))
}

func (f *frontier) sum() [32]byte {
	if !f.Started {
		return sha256.Sum256(nil)
	}
	f.fold(0)
	return f.Top
}
