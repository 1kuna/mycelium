package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

type measuredCache struct {
	contract.Environments
	sizes    map[string]uint64
	revision uint64
	scans    int
}

func (c *measuredCache) StagingRevision() [3]uint64                  { return [3]uint64{c.revision} }
func (c *measuredCache) IsolatedStaging() map[string]uint64          { panic("history entered heartbeat") }
func (c *measuredCache) StagingSnapshot() (map[string]uint64, error) { c.scans++; return c.sizes, nil }

func TestReplicatedStagingInventory(t *testing.T) {
	testReplicatedStaging(t, contract.StagingLeaf+1, 1024)
}

func testReplicatedStaging(t *testing.T, count, padding int) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		cache := &measuredCache{Environments: h.w.cfg.Envs, sizes: map[string]uint64{}}
		for i := range count {
			cache.sizes[fmt.Sprintf("%064x", i)] = uint64(i+1) << 30
		}
		h.w.cfg.Envs = cache
		h.w.cfg.Stager = cachedStager{h.w.cfg.Stager, []string{strings.Repeat("x", padding)}}
		allow := make(chan struct{})
		var reports []contract.WorkerEvidence
		h.w.cfg.PublishEvidence = func(ctx context.Context, raw []byte) (contract.WorkerVersion, error) {
			select {
			case <-allow:
			case <-ctx.Done():
				return contract.WorkerVersion{}, ctx.Err()
			}
			var report contract.WorkerEvidence
			if err := json.Unmarshal(raw, &report); err != nil {
				t.Error(err)
			}
			if len(raw) > contract.WorkerEvidenceLimit {
				t.Error("oversized report")
			}
			if report.Machine != "" {
				if report.StagingRoot == nil || report.BuildStaging != nil {
					t.Error("history copied into report")
				}
				reports = append(reports, report)
			} else if len(raw) > contract.StagingPageBytes {
				t.Error("oversized page")
			}
			return contract.VersionOf(raw), nil
		}
		cycle := func() contract.Checkin {
			h.clock.Advance(time.Second)
			h.cycle()
			synctest.Wait()
			c := api.last()
			if len(c.Frozen)+contract.ControlFraming > contract.ControlBytes || c.BuildStaging != nil {
				t.Fatal("oversized inventory")
			}
			return c
		}
		for range 3 {
			if !cycle().Incomplete {
				t.Fatal("used partial inventory")
			}
		}
		cache.revision++
		close(allow)
		synctest.Wait()
		for range 5 {
			cycle()
		}
		if c := cycle(); c.Incomplete || c.Evidence == nil || !c.LedgerComplete || cache.scans != 2 || len(reports) == 0 {
			t.Fatalf("round %d, scans %d reports %d", c.Round, cache.scans, len(reports))
		}
		first := *reports[len(reports)-1].StagingRoot
		cache.sizes[fmt.Sprintf("%064x", 0)] = 31 << 30
		cache.revision++
		for range 4 {
			cycle()
		}
		if c := cycle(); c.Incomplete || cache.scans != 3 || *reports[len(reports)-1].StagingRoot == first {
			t.Fatal("stale sizes after update")
		}
	})
}
