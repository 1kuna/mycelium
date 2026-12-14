package files

import (
	"slices"
	"testing"
)

func copyAt(machine string, set func(*CopyHolder)) CopyHolder {
	h := CopyHolder{Machine: machine, Hosts: []string{machine}, Present: true, Room: 100}
	if set != nil {
		set(&h)
	}
	return h
}

func keptCopy(h *CopyHolder)   { h.Kept = true }
func cachedCopy(h *CopyHolder) { h.Cached = true }
func goneCopy(h *CopyHolder)   { h.Kept, h.Present = true, false }

// settle applies decisions as the fleet would until nothing changes,
// failing if the file ever has fewer counted copies than it started with
// or than two.
func settle(t *testing.T, size uint64, hs []CopyHolder) []CopyHolder {
	t.Helper()
	count := func() int {
		return len(slices.DeleteFunc(slices.Clone(hs), func(h CopyHolder) bool { return !h.counts() }))
	}
	floor := min(count(), 2)
	for range 20 {
		d := PlaceCopies(size, false, hs)
		if d.Keep == "" && len(d.Drop) == 0 {
			return hs
		}
		for i := range hs {
			if hs[i].Machine == d.Keep {
				if !hs[i].Cached && len(d.Sources) == 0 {
					t.Fatalf("%s asked to keep with no source", d.Keep)
				}
				hs[i].Kept, hs[i].Cached = true, false
			}
			if slices.Contains(d.Drop, hs[i].Machine) {
				hs[i].Kept = false
			}
		}
		if count() < floor {
			t.Fatalf("copies fell to %d after %+v", count(), d)
		}
	}
	t.Fatal("placement did not settle")
	return nil
}

func keepers(hs []CopyHolder) []string {
	var out []string
	for _, h := range hs {
		if h.counts() {
			out = append(out, h.Machine)
		}
	}
	slices.Sort(out)
	return out
}

func TestPlaceCopies(t *testing.T) {
	tests := []struct {
		name string
		hs   []CopyHolder
		want []string
	}{
		{"the producer keeps what it already has, with nothing sent",
			[]CopyHolder{copyAt("queue", keptCopy), copyAt("producer", cachedCopy), copyAt("idle", func(h *CopyHolder) { h.Room = 1000 })},
			[]string{"producer", "queue"}},
		{"a lost holder is replaced from the survivor",
			[]CopyHolder{copyAt("a", goneCopy), copyAt("b", keptCopy), copyAt("c", nil)},
			[]string{"b", "c"}},
		{"a returning holder is trimmed back to two",
			[]CopyHolder{copyAt("a", keptCopy), copyAt("b", keptCopy), copyAt("c", func(h *CopyHolder) { h.Kept, h.Room = true, 1 })},
			[]string{"a", "b"}},
		{"one machine alone stays at one copy",
			[]CopyHolder{copyAt("only", keptCopy)},
			[]string{"only"}},
		{"a storage machine takes a copy from an unmarked holder",
			[]CopyHolder{copyAt("a", keptCopy), copyAt("b", func(h *CopyHolder) { h.Kept, h.Room = true, 1 }), copyAt("nas", func(h *CopyHolder) { h.Storage = true })},
			[]string{"a", "nas"}},
		{"a holder that wants out leaves after a replacement lands",
			[]CopyHolder{copyAt("a", func(h *CopyHolder) { h.Kept, h.WantsOut, h.Room = true, true, 1000 }), copyAt("b", keptCopy), copyAt("c", nil)},
			[]string{"b", "c"}},
		{"two machines on one host are one copy, so a third machine takes the second",
			[]CopyHolder{copyAt("worker", keptCopy), copyAt("share", func(h *CopyHolder) { h.Kept, h.Hosts = true, []string{"share", "worker"} }), copyAt("c", nil)},
			[]string{"c", "share"}},
		{"a full fleet leaves the survivor alone",
			[]CopyHolder{copyAt("a", keptCopy), copyAt("b", func(h *CopyHolder) { h.Room = 1 })},
			[]string{"a"}},
		{"a copy still being made is not duplicated",
			[]CopyHolder{copyAt("a", keptCopy), copyAt("b", func(h *CopyHolder) { h.Keeping = true }), copyAt("c", nil)},
			[]string{"a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := keepers(settle(t, 10, tt.hs)); !slices.Equal(got, tt.want) {
				t.Fatalf("kept on %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPlaceCopiesNeverDropsBelowTwo(t *testing.T) {
	// A releasing copy counts for nothing, so the other two stay.
	hs := []CopyHolder{copyAt("a", func(h *CopyHolder) { h.Kept, h.Releasing = true, true }), copyAt("b", keptCopy), copyAt("c", keptCopy)}
	if d := PlaceCopies(10, false, hs); len(d.Drop) != 0 {
		t.Fatalf("dropped %v with one copy already releasing", d.Drop)
	}
	// A holder that returns after its peers died keeps the last copy.
	hs = []CopyHolder{copyAt("a", keptCopy), copyAt("b", goneCopy), copyAt("c", goneCopy)}
	if d := PlaceCopies(10, false, hs); len(d.Drop) != 0 {
		t.Fatalf("dropped %v from the last present copy", d.Drop)
	}
	// Only a condemned file is dropped everywhere.
	if d := PlaceCopies(10, true, hs); !slices.Equal(d.Drop, []string{"a"}) {
		t.Fatalf("condemned file dropped on %v", d.Drop)
	}
}
