package plan

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

const gb = uint64(1) << 30

type card struct {
	id, platform string
	gib          uint64
}

func node(id string, cpus int, ramGiB uint64, cards ...card) contract.MachineView {
	m := contract.MachineView{ID: id, Session: "s-" + id, Role: "node", Fresh: true, Lending: true,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"},
			LogicalCPUs: cpus, RAMBytes: ramGiB * gb, Chassis: "server", Fingerprint: "fp"},
		Sample: contract.Sample{At: t0, FreeCPUs: float64(cpus),
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: ramGiB * gb, FreeBytes: ramGiB * gb, Contained: true}},
			Disk:  []contract.DiskVolume{{ID: "root", TotalBytes: 1000 * gb, FreeBytes: 500 * gb, FloorBytes: 40 * gb}}}}
	for _, c := range cards {
		m.Inventory.Devices = append(m.Inventory.Devices, contract.Device{ID: c.id, Platform: c.platform, MemoryBytes: c.gib * gb})
		m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: c.id, CapacityBytes: c.gib * gb, FreeBytes: c.gib * gb})
		if !strings.Contains(strings.Join(m.Inventory.Kind.Platforms, ","), c.platform) {
			m.Inventory.Kind.Platforms = append(m.Inventory.Kind.Platforms, c.platform)
		}
	}
	return m
}

func cpuJob(id string, cores int, ramGiB uint64) contract.JobView {
	return contract.JobView{ID: id, Project: "p", Class: "experiment", State: contract.StateQueued, Ready: true,
		Queued: t0.Add(-time.Hour), Work: contract.WorkKey("w-" + id),
		Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: cores, FirstRunHost: ramGiB * gb}}}
}

func cardJob(id, platform string, cards, cores int, ramGiB, cardGiB uint64) contract.JobView {
	j := cpuJob(id, cores, ramGiB)
	j.Variants[0].Target.Platform, j.Variants[0].Cards, j.Variants[0].FirstRunDevice = platform, cards, cardGiB*gb
	return j
}

// known gives a route measured evidence: duration, spread and success, with
// the first-run sizes as its peaks.
func known(j *contract.JobView, machine string, vi int, dur, spread time.Duration, success float64) {
	v := j.Variants[vi]
	e := contract.Estimate{Duration: dur, Spread: spread, Success: success, Samples: 5, PeakHost: v.FirstRunHost,
		PeakCard: v.FirstRunDevice, Cores: float64(v.CPUCores), SaveTime: contract.Unknown}
	if j.Estimates == nil {
		j.Estimates = map[contract.RouteKey]contract.Estimate{}
	}
	j.Estimates[contract.RouteKey{Variant: vi, Machine: machine}] = e
}

// run puts job j's attempt on machine m, holding its E and cores, read by
// the machine's sample at its E. It holds its cards whole as its grant
// would have: an exclusive variant, or a discrete card with no measured peak.
func run(m *contract.MachineView, j *contract.JobView, started time.Time, devices ...string) {
	v := j.Variants[0]
	exp := map[string]uint64{"ram": v.FirstRunHost}
	for _, d := range devices {
		exp[d] = v.FirstRunDevice
	}
	e, measured := j.Estimates[contract.RouteKey{Variant: 0, Machine: m.ID}]
	unmeasured := m.Inventory.Kind.MemoryLayout != "unified" && (!measured || e.PeakCard == contract.WholeCard)
	a := contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Machine: m.ID, Devices: devices,
		Whole: len(devices) > 0 && (v.Exclusive || unmeasured),
		Cores: float64(v.CPUCores), Expected: exp, StartedAt: started, Resumable: j.Resumable, Class: j.Class}
	j.State, j.Running = contract.StateRunning, &a
	m.Running = append(m.Running, a)
	m.Sample.Attempts = append(m.Sample.Attempts, contract.AttemptReading{Ref: a.Ref, Footprint: exp, HighWater: exp, Clean: true})
	m.Sample.FreeCPUs -= a.Cores
	for i, p := range m.Sample.Pools {
		if e, ok := exp[p.Name]; ok {
			m.Sample.Pools[i].FreeBytes -= min(e, p.FreeBytes)
		}
	}
}

func snapshot(ms []contract.MachineView, js ...contract.JobView) contract.Snapshot {
	return contract.Snapshot{Now: t0, Machines: ms, Jobs: js}
}

// planChecked plans and fails the test on any broken invariant.
func planChecked(t *testing.T, s contract.Snapshot) contract.Plan {
	t.Helper()
	p := New().Plan(s)
	for _, err := range Check(s, p) {
		t.Error(err)
	}
	return p
}

func startOf(p contract.Plan, job string) *contract.Start {
	for i := range p.Starts {
		if p.Starts[i].Job == job {
			return &p.Starts[i]
		}
	}
	return nil
}

// Decisions read time only through Snapshot.Now (spec §1 item 2).
func TestNoWallClock(t *testing.T) { lintClock(t, ".") }

func lintClock(t *testing.T, dir string) {
	files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if x, ok := sel.X.(*ast.Ident); ok && x.Name == "time" {
					switch sel.Sel.Name {
					case "Now", "Sleep", "After", "Tick", "NewTicker", "NewTimer", "Since", "Until", "AfterFunc":
						t.Errorf("%s uses time.%s", path, sel.Sel.Name)
					}
				}
			}
			return true
		})
	}
}
