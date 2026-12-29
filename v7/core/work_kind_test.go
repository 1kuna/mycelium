package core

import (
	"mycelium/v7/contract"
	"slices"
	"testing"
)

func gpuStation(r *rig, name, os, arch, platform string) *station {
	s := r.station(name)
	s.Inventory.Kind = contract.MachineKind{OS: os, Arch: arch, Platforms: []string{"cpu", platform}, MemoryLayout: "unified"}
	s.Inventory.Devices = []contract.Device{{ID: name + "-0", Platform: platform, Fingerprint: "f", MemoryBytes: 32 << 30, Unified: true, Selector: "0"}}
	return s
}

// Pieces of one run that do different work are different kinds, and stay so
// when the queue loads them again.
func TestPiecesKeepTheirOwnKinds(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	s := spec("python", "run.py")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{
		{Key: "a", Args: []string{"train", "--seed", "1"}}, {Key: "b", Args: []string{"train", "--seed", "2"}}, {Key: "c", Args: []string{"score", "--seed", "1"}}}}
	parent := r.queue(t, s)
	kinds := func() (out []contract.WorkKey) {
		for _, id := range r.q.jobs[parent.ID].Children {
			out = append(out, r.q.program(r.q.jobs[id]))
		}
		return out
	}
	before := kinds()
	if len(before) != 3 || before[0] == "" || before[0] != before[1] || before[0] == before[2] {
		t.Fatalf("kinds %q", before)
	}
	r.restart(t)
	if after := kinds(); !slices.Equal(before, after) {
		t.Fatalf("before %q, after a restart %q", before, after)
	}
}
func forProductionAfter(job, piece string) contract.Spec {
	s := spec("python", "last.py")
	s.Class = "production"
	s.After = &contract.PieceDependency{Job: job, Piece: piece, Outputs: map[string]string{"in.json": "out.json"}}
	return s
}
func resumes(d *contract.Directive) int64 {
	if d.Launch.Resume == nil {
		return 0
	}
	return d.Launch.Resume.Generation
}
