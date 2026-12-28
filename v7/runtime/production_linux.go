package runtime

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
)

// One controller per runner. Use the existing boundaries: moving processes
// to a new parent would lose the RAM charged to them and break adoption.
type productionCPU struct {
	mu         sync.Mutex
	production int
	jobs       map[*cgroupGroup]*cpuJob
}

type cpuJob struct {
	cores      float64
	containers int
	applied    string
}

func (p *plan) ordinaryCPU() bool {
	return !p.Production && p.Share < contract.Share("interactive", "low") &&
		p.Ref.Attempt > 0 && !p.Policy.IsolatedBuild && p.GPUServer == "" &&
		!slices.ContainsFunc(p.Devices, func(d contract.Device) bool { return !d.Guest && d.Platform != "cpu" })
}

// watch runs for both new and adopted trees. The new worker reconstructs
// membership from their plans even if its predecessor never ran cleanup.
func (p *process) productionStarted() func() {
	h, ok := p.host.(linuxHost)
	g, managed := p.g.(*cgroupGroup)
	if !ok || !managed || h.cpu == nil || !p.plan.Production && !p.plan.ordinaryCPU() {
		return func() {}
	}
	return h.cpu.start(g, p.plan)
}

func (c *productionCPU) start(g *cgroupGroup, p *plan) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p.Production {
		c.production++
	} else {
		if c.jobs == nil {
			c.jobs = make(map[*cgroupGroup]*cpuJob)
		}
		c.jobs[g] = &cpuJob{cores: max(1, p.Cores)}
	}
	c.apply()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if p.Production {
			c.production--
		} else {
			delete(c.jobs, g)
		}
		c.apply()
	}
}

func (p *process) countContainers(n int) {
	h, ok := p.host.(linuxHost)
	g, managed := p.g.(*cgroupGroup)
	if !ok || !managed || h.cpu == nil {
		return
	}
	c := h.cpu
	c.mu.Lock()
	defer c.mu.Unlock()
	if j := c.jobs[g]; j != nil && j.containers != n {
		j.containers = n
		c.apply()
	}
}

const cpuPeriod = 100000 // Linux default, microseconds

func (c *productionCPU) apply() {
	total := 0.0
	for _, j := range c.jobs {
		total += j.cores
	}
	budget := float64(max(1, runtime.NumCPU()/4) * cpuPeriod)
	for g, j := range c.jobs {
		want := "max 100000"
		if c.production > 0 {
			// The engine runs each container in a separate scheduling domain.
			us := max(1000, int(budget*j.cores/total/float64(1+j.containers)))
			want = fmt.Sprintf("%d %d", us, cpuPeriod)
		}
		if want == j.applied {
			continue
		}
		path := filepath.Join(g.attemptPath(), "cpu.max")
		if j.applied == "" {
			b, err := os.ReadFile(path)
			if err != nil {
				continue
			}
			j.applied = strings.TrimSpace(string(b))
			if j.applied == want {
				continue
			}
		}
		if err := os.WriteFile(path, []byte(want), 0); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				log.Printf("worker: CPU share: %v", err)
			}
			continue
		}
		j.applied = want
	}
}
