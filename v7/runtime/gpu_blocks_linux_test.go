package runtime

import (
	"fmt"
	"os"
	"testing"
)

// A new context needs one free 2 MiB block. How much is free in smaller ones,
// or in a zone the driver can't use, does not help it.
func TestFreeGPUBlocks(t *testing.T) {
	zone := func(name string, order, count int) string {
		s := "Node 0, zone " + name
		for i := range 14 {
			n := 0
			if i < 9 {
				n = 4000
			}
			if i == order {
				n = count
			}
			s += fmt.Sprintf(" %6d", n)
		}
		return s + "\n"
	}
	for _, tc := range []struct {
		name, info string
		free       int
		known      bool
	}{
		{"one", zone("DMA", 2, 0) + zone("Normal", 9, 1), 1, true},
		{"larger ones hold several", zone("Normal", 11, 2), 8, true},
		{"plenty, all smaller", zone("Normal", 8, 4400), 0, true},
		{"only where the driver can't go", zone("DMA", 13, 4) + zone("Normal", 8, 4000), 0, true},
		{"nothing says", "", 0, false},
	} {
		if free, known := freeBlocks(tc.info, 4096); free != tc.free || known != tc.known {
			t.Errorf("%s: %d free, known %t; want %d, %t", tc.name, free, known, tc.free, tc.known)
		}
	}
}

// The kernel can always say, and gives no more than it was asked for.
func TestMakeGPUBlocks(t *testing.T) {
	if os.Getpagesize() != 4096 {
		t.Skip("a huge page here is not one GPU block")
	}
	for _, n := range []int{1, 3} {
		if got := makeBlocks(n); got < 0 || got > n {
			t.Errorf("asked for %d, got %d", n, got)
		}
	}
}
