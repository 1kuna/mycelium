package wsl

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

type Probe struct {
	contract.Prober
	Guest *Client
}

func (p Probe) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	if err != nil {
		return inv, err
	}
	guest, err := p.Guest.Sample(ctx, true)
	if err != nil {
		return inv, fmt.Errorf("read WSL inventory: %w", err)
	}
	linux := contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"}
	if guest.Device != nil {
		linux.Platforms = append(linux.Platforms, "cuda")
		inv.Devices = append(inv.Devices, *guest.Device)
		inv.Fingerprint += ":" + guest.Device.Fingerprint
	}
	inv.Lanes = []contract.ExecutionLane{
		{Kind: linux, Sandbox: guest.Sandbox, RAMPool: RAMPool, ExclusiveGPU: true, PlainCommands: true},
		{Kind: inv.Kind, Sandbox: inv.Sandbox, Tools: inv.Tools, PlainCommands: true},
	}
	// A Windows Job Object cap exists only when requested and host RAM
	// and WSL RAM can both be under pressure.
	inv.Containment = "none"
	return inv, nil
}

func (p Probe) Sample(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s, err := p.Prober.Sample(ctx, attempts)
	return p.merge(ctx, s, err, true)
}

func (p Probe) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s, err := p.Prober.Memory(ctx, attempts)
	return p.merge(ctx, s, err, false)
}

func (p Probe) merge(ctx context.Context, s contract.Sample, err error, gpu bool) (contract.Sample, error) {
	if err != nil {
		return s, err
	}
	timeout := time.Second
	if gpu {
		timeout = 4 * time.Second // allow the guest's bounded NVIDIA query to return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	g, err := p.Guest.Sample(ctx, gpu)
	if err != nil {
		return s, nil // a missing guest pool blocks new guest placements
	}
	s.Pools = append(s.Pools, g.Memory)
	if g.Device != nil {
		s.Pools = append(s.Pools, g.VRAM)
	}
	return s, nil
}

func (p Probe) LaneTools(ctx context.Context, names []string) map[string][]string {
	out := map[string][]string{"windows": nil}
	for _, name := range names {
		if filepath.Base(name) != name {
			continue
		}
		if _, err := exec.LookPath(name); err == nil {
			out["windows"] = append(out["windows"], name)
		}
	}
	var guest []string
	if p.Guest.Call(ctx, "Tools", names, &guest) == nil {
		out["linux"] = guest
	}
	return out
}
