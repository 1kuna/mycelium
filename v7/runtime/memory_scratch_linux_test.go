package runtime

import (
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestMemoryBackedScratchIsPrivateToSandbox(t *testing.T) {
	p := &plan{MemoryBackedScratchBytes: 7 << 30, Policy: policy{Sandbox: true, Enforcer: "bwrap", Tool: "/usr/bin/bwrap"}}
	argv, err := confineArgv(p, []string{"true"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"--size", "7516192768", "--tmpfs", "/dev/shm", "--dir", "/dev/shm/myce-scratch"}
	if !slices.Contains(argv, want[1]) || !slices.Contains(argv, want[5]) {
		t.Fatalf("missing bounded private scratch: %v", argv)
	}
	s := contract.ProcessSpec{Command: []string{"true"}, Isolation: "sandboxed", MemoryBackedScratchBytes: 7 << 30, Dirs: contract.AttemptDirs{Root: "/attempt", Work: "/attempt/work", Tmp: "/attempt/tmp", Scratch: "/attempt/scratch"}}
	plan, err := buildPlan(s, Config{}, "/usr/bin/myce", func(bool) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(plan.main().Env, contract.EnvScratch+"=/dev/shm/myce-scratch") {
		t.Fatalf("scratch environment: %v", plan.main().Env)
	}
}
