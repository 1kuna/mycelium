package env

import (
	"testing"

	"mycelium/v7/contract"
)

func TestMemoryBackedScratchChargesDeclaredBytes(t *testing.T) {
	s := contract.Spec{Run: contract.RunSpec{Command: []string{"true"}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, MinHostMemoryGB: 2}, Disk: &contract.DiskNeeds{ScratchBytes: 7 << 30, MemoryBackedScratch: true}}
	variants, err := Variants(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(variants) == 0 || !variants[0].MemoryBackedScratch || variants[0].MinScratch != 7<<30 || variants[0].MinHostBytes != 9<<30 {
		t.Fatalf("memory-backed scratch was not charged: %+v", variants)
	}
	s.Disk.MemoryBackedScratch = false
	variants, err = Variants(s, nil)
	if err != nil || variants[0].MinHostBytes != 2<<30 {
		t.Fatalf("ordinary scratch changed host memory: %+v %v", variants, err)
	}
}
