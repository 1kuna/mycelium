package myce

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestXPUDeviceSamplingCoverage(t *testing.T) {
	// Replay the retained summary for two 18-sample attempts (#2185).
	// The original timestamps between these landmarks were not retained.
	const (
		first     = 10*time.Second + 2926252*time.Nanosecond
		peak      = 80*time.Second + 4366898*time.Nanosecond
		gap       = 10*time.Second + 1730010*time.Nanosecond
		end       = 102*time.Second + 510316422*time.Nanosecond
		lateFirst = 15*time.Second + 3100964*time.Nanosecond
		longGap   = 15*time.Second + 927913*time.Nanosecond
		longEnd   = 111*time.Second + 517314318*time.Nanosecond
	)
	const pci = "0000:01:00.0"
	proc := t.TempDir()
	for pid, fdinfo := range map[int]string{
		7: xeAttemptFD("7", pci, 192876, 0),
		8: xeAttemptFD("8", pci, 5175680, 0),
	} {
		dir := filepath.Join(proc, fmt.Sprint(pid), "fdinfo")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "3"), []byte(fdinfo), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name                             string
		first, peak, gap, lastCycle, end time.Duration
		want                             bool
	}{
		{"one missed cycle with jitter", first, peak, gap, 100 * time.Second, end, true},
		{"end with jitter", first, peak, gap, 100 * time.Second, 110*time.Second + 5*time.Millisecond, true},
		{"missing start and interior samples", lateFirst, 95*time.Second + 2540734*time.Nanosecond, longGap, 110 * time.Second, longEnd, false},
		{"stalled mid-run", first, peak, longGap, 105 * time.Second, 107 * time.Second, false},
		{"missing end samples", first, peak, gap, 100 * time.Second, 115 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type reading struct {
				at  time.Duration
				pid int
			}
			// There is no observation before the first reading and a tick
			// is also missed between the peak and the next reading.
			polls := []reading{{tc.first, 7}}
			for at := tc.first.Truncate(time.Second) + 5*time.Second; at < tc.peak.Truncate(time.Second); at += 5 * time.Second {
				polls = append(polls, reading{at + 3*time.Millisecond, 7})
			}
			polls = append(polls, reading{tc.peak, 8}, reading{tc.peak + tc.gap, 7})
			for at := (tc.peak + tc.gap).Truncate(time.Second) + 5*time.Second; at <= tc.lastCycle; at += 5 * time.Second {
				polls = append(polls, reading{at + 3*time.Millisecond, 7})
			}
			start := time.Unix(100, 0)
			clock := &workerFakeClock{now: start}
			w := Worker{Machine: Machine{GPU: "xpu"}, selectedDevice: &MachineDevice{pciAddress: pci}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ticks := make(chan time.Time, len(polls)+1)
			for range cap(ticks) {
				ticks <- start
			}
			i := 0
			done := w.observeDeviceMemory(ctx, func() (map[int]bool, map[int]bool, error) {
				if i == len(polls) {
					clock.Advance(start.Add(tc.end).Sub(clock.Now()))
					cancel()
					return nil, nil, nil
				}
				p := polls[i]
				i++
				clock.Advance(start.Add(p.at).Sub(clock.Now()))
				return map[int]bool{p.pid: true}, nil, nil
			}, gpuHostFS{memoryFS: osMemoryFS{}, proc: proc}, deviceMemorySamplePeriod, clock, nil, ticks)
			select {
			case r := <-done:
				s := r.peak.DeviceSampling
				if s == nil || s.Samples != 18 || s.FirstAtSeconds != tc.first.Seconds() || s.PeakAtSeconds != tc.peak.Seconds() ||
					s.MaxIntervalSeconds != tc.gap.Seconds() || s.ElapsedSeconds != tc.end.Seconds() || s.Complete != tc.want {
					t.Fatalf("device coverage = %+v, want complete=%t with 18 samples", s, tc.want)
				}
				shadow := shadowFootprintSampler{platform: shadowLinuxDiscrete}
				shadow.state.Store(&shadowAttemptReading{})
				card := shadow.finishPeak(r.peak, clock.Now(), attemptMemorySamplePeriod).Learned.Card
				if card.Complete != tc.want || tc.want && card.PeakGB != s.MaxGB {
					t.Fatalf("terminal card peak = %+v, want complete=%t with peak %g", card, tc.want, s.MaxGB)
				}
			case <-time.After(testWaitTimeout):
				t.Fatal("device sampler did not finish")
			}
		})
	}
}

func TestXPUCardCoverageControlsLearning(t *testing.T) {
	const pci, budget, peak = "0000:01:00.0", 30.046, 8
	dir := t.TempDir()
	proc := filepath.Join(dir, "proc")
	for path, body := range map[string]string{
		"7/fdinfo/3": xeAttemptFD("1", pci, peak<<20, 0),
		"8/fdinfo/3": "pos:\t0\n",
		"8/fdinfo/4": xeAttemptFD("1", "0000:02:00.0", 28<<20, 0),
		"9/fdinfo/3": "drm-client-id: 9\ndrm-pdev: " + pci + "\n",
	} {
		dst := filepath.Join(proc, path)
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cgroup := filepath.Join(dir, "cgroup")
	if err := os.Mkdir(cgroup, 0700); err != nil {
		t.Fatal(err)
	}
	attempt := memoryAttempt{path: cgroup, fs: gpuHostFS{memoryFS: osMemoryFS{}, proc: proc}}
	w := Worker{Machine: Machine{GPU: "xpu"}, selectedDevice: &MachineDevice{pciAddress: pci}}
	q, qClock := fixture(t)
	m := sharedDiscreteMachine("xpu")
	d := &m.Devices[0]
	d.TotalMemoryGB, d.BudgetGB, d.FreeMemoryGB = budget, budget, budget
	pool := MemoryShadowPool{Name: "card/0", CapacityGB: budget, FreeGB: shadowGB(budget)}
	spec := sharedSpec("experiment", budget)
	spec.Needs.Platform = Platform{Required: []string{"xpu"}}
	check := func(runs ...*Job) Reply {
		qClock.Advance(time.Second)
		return r5Check(t, q, m, pool, runs...)
	}

	// Run all the incomplete cases through the same evidence key first.
	// Each subsequent job must still be admitted with exclusive custody.
	for _, tc := range []struct {
		name, failure string
		first, gap    float64
		peak          float64
	}{
		{"late startup", "startup sample gap", 20, 5, peak},
		{"gap inside run", "inter-sample gap", 5, 25, peak},
		{"inventory unreadable", deviceMemoryInventory, 5, 10, peak},
		{"fdinfo unreadable", deviceMemoryDRMRead, 5, 10, peak},
		{"client counter absent", deviceMemoryDRMCounter, 5, 10, peak},
		{"never opened card", "", 5, 5, 0},
		{"verified zero before and between clients", "", 5, 5, peak},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(100, 0)
			clock := &workerFakeClock{now: start}
			if tc.first == 20 {
				clock.Advance(15 * time.Second) // Launch finished before the observer came up.
			}
			launch := memoryAttempt{payloadStartedAt: start}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ticks := make(chan time.Time, 17)
			for range cap(ticks) {
				ticks <- start
			}
			second := 0
			done := w.observeDeviceMemory(ctx, func() (map[int]bool, map[int]bool, error) {
				// Between positive readings at 40s and 65s, both no-client
				// and unobserved cases have the same raw positive peak.
				second += 5
				if second == 5 && tc.first == 20 {
					second = 20
				}
				if second == 45 && tc.gap == 25 {
					second = 65
				}
				clock.Advance(start.Add(time.Duration(second) * time.Second).Sub(clock.Now()))
				if second == 85 {
					cancel()
					return nil, nil, nil
				}
				pids := "7\n"
				if second < 20 || second > 40 && second < 65 || tc.peak == 0 {
					pids = "8\n"
				}
				if second == 5 {
					pids = "" // A readable empty attempt cgroup has no clients.
				}
				if second == 45 {
					switch tc.failure {
					case deviceMemoryInventory:
						pids = "malformed"
					case deviceMemoryDRMRead:
						pids = "7\n10\n" // Another readable client cannot hide this missing PID.
					case deviceMemoryDRMCounter:
						pids = "9\n"
					}
				}
				if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(pids), 0600); err != nil {
					return nil, nil, err
				}
				ids := map[int]bool{}
				return ids, nil, attempt.processIDs(ids)
			}, attempt.fs, deviceMemorySamplePeriod, clock, &launch, ticks)

			var measured *AttemptMemoryPeak
			select {
			case r := <-done:
				shadow := shadowFootprintSampler{platform: shadowLinuxDiscrete}
				shadow.state.Store(&shadowAttemptReading{})
				measured = shadow.finishPeak(r.peak, clock.Now(), attemptMemorySamplePeriod)
			case <-time.After(testWaitTimeout):
				t.Fatal("device sampler did not finish")
			}
			coverage := measured.DeviceSampling
			if coverage == nil || coverage.FirstAtSeconds != tc.first || coverage.MaxIntervalSeconds != tc.gap ||
				coverage.MaxGB != tc.peak || coverage.Complete != (tc.failure == "") ||
				!strings.HasPrefix(coverage.CoverageError, tc.failure) || tc.failure == "" && coverage.CoverageError != "" ||
				measured.Learned.Card.Complete != coverage.Complete || measured.constrained() {
				t.Fatalf("device coverage = %+v, learned = %+v", coverage, measured.Learned)
			}
			cold := submit(t, q, spec)
			run := r5Start(t, q, check(), cold.ID)
			if card := run.Memory.Card; card == nil || !card.Alone || card.ChargeGB != budget || card.Evidence.Runs != 0 {
				t.Fatalf("incomplete or zero evidence displaced exclusive custody: %+v", card)
			}
			qClock.Advance(time.Duration(coverage.ElapsedSeconds) * time.Second)
			r := result(run, true)
			r.MemoryPeak = measured
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			status := job(t, q, cold.ID).MemoryAttempts
			if len(status) != 1 || status[0].Attempt != run.Attempt || status[0].MemoryPeak == nil ||
				status[0].MemoryPeak.DeviceSampling == nil || *status[0].MemoryPeak.DeviceSampling != *coverage {
				t.Fatalf("missing exact-attempt coverage in job status: %+v", status)
			}
		})
	}
	firstQueued := submit(t, q, spec)
	first := r5Start(t, q, check(), firstQueued.ID)
	secondQueued := submit(t, q, spec)
	second := r5Start(t, q, check(first), secondQueued.ID)
	for _, run := range []*Job{first, second} {
		if card := run.Memory.Card; card == nil || card.Alone || card.ChargeGB != peak || card.Evidence.Runs != 1 ||
			len(run.AllocatedDevices) != 1 || run.AllocatedDevices[0] != "0" {
			t.Fatalf("comparable repeat did not share from the one usable peak: %+v", run.Memory)
		}
	}
}

func (w Worker) observeDeviceMemory(ctx context.Context, inventory func() (map[int]bool, map[int]bool, error), fs memoryFS, period time.Duration, clock Clock, a *memoryAttempt, ticks ...<-chan time.Time) <-chan deviceMemoryResult {
	return w.observeDeviceMemoryWith(ctx, inventory, fs, period, clock, a, nil, ticks...)
}
