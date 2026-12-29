package wsl

import (
	"context"
	"fmt"
	"net/rpc"
	"runtime"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

type Probe struct {
	contract.Prober
	Guest  *Client
	native env.ToolProbe
}

func (p *Probe) Inventory(ctx context.Context) (contract.Inventory, error) {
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

func (p *Probe) Sample(ctx context.Context, attempts []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	return p.Prober.Sample(ctx, attempts, func(s contract.Sample) { memory(p.merge(ctx, s, true)) })
}

// CPUAfterExit retains the host's CPU-only reading when WSL contributes
// memory and accelerator readings through this wrapper.
func (p *Probe) CPUAfterExit(ctx context.Context) (contract.CPUInterval, error) {
	if host, ok := p.Prober.(contract.ExitCPUProber); ok {
		return host.CPUAfterExit(ctx)
	}
	return contract.CPUInterval{}, nil
}

func (p *Probe) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s, err := p.Prober.Memory(ctx, attempts)
	if err != nil {
		return s, err
	}
	return p.merge(ctx, s, false), nil
}

func (p *Probe) merge(ctx context.Context, s contract.Sample, gpu bool) contract.Sample {
	timeout := time.Second
	if gpu {
		timeout = 4 * time.Second // allow the guest's bounded NVIDIA query to return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	g, err := p.Guest.Sample(ctx, gpu)
	if err != nil {
		return s // a missing guest pool blocks new guest placements
	}
	s.Pools = append(s.Pools, g.Memory)
	if g.Device != nil {
		s.Pools = append(s.Pools, g.VRAM)
	}
	return s
}

func (p *Probe) LaneTools(ctx context.Context, req env.ToolCheck) map[string]map[string]string {
	out := map[string]map[string]string{"windows/" + runtime.GOARCH: p.native.Versions(ctx, req)}
	var guest map[string]string
	err := p.Guest.Call(ctx, "ToolVersions", req, &guest)
	if err == nil {
		out["linux/amd64"] = guest
	} else if err == rpc.ServerError("rpc: can't find method Guest.ToolVersions") {
		// An older guest can still run ordinary jobs during an upgrade.
		// Empty identities prevent a reference pass on presence alone.
		var names []string
		if p.Guest.Call(ctx, "Tools", req.Names, &names) == nil {
			out["linux/amd64"] = make(map[string]string, len(names))
			for _, name := range names {
				out["linux/amd64"][name] = ""
			}
		}
	}
	return out
}
