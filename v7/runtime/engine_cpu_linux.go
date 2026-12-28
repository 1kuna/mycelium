package runtime

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// The daemon's scopes are outside the user's delegation. Only the supervisor
// that witnessed a successful create may update one. It also outlives worker
// restarts and releases the limits on any intentionally detached services.
func (e *engineProxy) followCPU(log io.Writer) func() {
	path, err := ownCgroup()
	if err != nil {
		return func() {}
	}
	path = filepath.Join((&cgroupGroup{path: path}).attemptPath(), "cpu.max")
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		limited := map[string]int64{}
		for {
			select {
			case <-stop:
				for id, last := range limited {
					if _, err := e.limitCPU(id, last, 0); err != nil {
						fmt.Fprintln(log, "mycelium: could not restore container CPU share", id[:12], err)
					}
				}
				return
			case <-tick.C:
				e.mu.Lock()
				ids := slices.Clone(e.ledger.IDs)
				e.mu.Unlock()
				if len(ids) == 0 {
					continue
				}
				b, err := os.ReadFile(path)
				if err != nil {
					continue
				}
				var quota int64
				if !strings.HasPrefix(string(b), "max ") {
					if _, err := fmt.Sscan(string(b), &quota); err != nil {
						continue
					}
				}
				for _, id := range ids {
					last := limited[id]
					if last == quota {
						continue
					}
					next, err := e.limitCPU(id, last, quota)
					if err != nil {
						continue
					}
					if next == 0 {
						delete(limited, id)
					} else {
						limited[id] = next
					}
				}
			}
		}
	}()
	return func() { close(stop); <-done }
}

// Do not replace a user limit or undo a later change by the owner. A
// negative quota is the engine's explicit request for unlimited CPU.
func (e *engineProxy) limitCPU(id string, last, quota int64) (int64, error) {
	if !fullID.MatchString(id) {
		return last, fmt.Errorf("invalid container identity")
	}
	base := "/v1.44/containers/" + id
	var info struct {
		ID         string
		HostConfig struct{ CPUQuota, CPUPeriod, NanoCPUs int64 }
	}
	const timeout = 2 * time.Second
	err := engineGet(nil, e.upstream, base+"/json", timeout, &info)
	if err == os.ErrNotExist {
		return 0, nil
	}
	if err != nil {
		return last, err
	}
	c := info.HostConfig
	if info.ID != id || c.NanoCPUs != 0 || c.CPUPeriod != 0 && c.CPUPeriod != cpuPeriod ||
		c.CPUQuota > 0 && c.CPUQuota != last || last > 0 && c.CPUQuota != last {
		return 0, nil
	}
	body := strings.NewReader(fmt.Sprintf(`{"CpuQuota":%d}`, quota))
	if quota == 0 {
		body = strings.NewReader(`{"CpuQuota":-1}`)
	}
	if err := engineRequest(nil, e.upstream, base+"/update", timeout, body, nil); err != nil && err != os.ErrNotExist {
		return last, err
	}
	return quota, nil
}
