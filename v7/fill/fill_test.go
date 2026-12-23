package fill

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// run simulates a machine whose output is output(threads) with jobs of one
// thread each, starting as many as the verdict allows, and returns how many
// ran when it settled.
func run(t *testing.T, cpus int, output func(jobs int) float64, seconds int) (int, contract.Fill) {
	t.Helper()
	var m Meter
	rng := rand.New(rand.NewPCG(1, 2))
	now := time.Unix(0, 0)
	jobs, first := 0, 0 // jobs first..first+jobs run; the oldest ends every other second
	cpu, instructions := map[int]float64{}, map[int]float64{}
	waited := 0.0
	var last contract.Fill
	total, settled := 0, 0
	for second := range seconds {
		now = now.Add(time.Second)
		s := contract.Sample{At: now, FreeCPUs: float64(max(0, cpus-jobs)), Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: 60 << 30}}}
		running := map[contract.AttemptRef]bool{}
		waited += float64(max(0, jobs-cpus))
		w := waited
		s.Waited = &w
		for i := first; i < first+jobs; i++ {
			ref := contract.AttemptRef{Job: fmt.Sprint(i), Attempt: 1}
			cpu[i] += min(1, float64(cpus)/float64(jobs))
			noise := 1 + 0.03*(rng.Float64()*2-1)
			instructions[i] += noise * output(jobs) / float64(jobs) * 1e9
			s.Attempts = append(s.Attempts, contract.AttemptReading{Ref: ref, CPUSeconds: cpu[i], Instructions: uint64(instructions[i]) + 1,
				Footprint: map[string]uint64{"ram": 1 << 26}})
			running[ref] = true
		}
		m.Memory.Observe(&s, nil, nil)
		m.Observe(&s, cpus, running)
		last = s.Fill
		jobs += s.Fill.Starts
		if second%2 == 0 && jobs > 1 {
			first, jobs = first+1, jobs-1
		}
		if second > seconds/2 {
			total, settled = total+jobs, settled+1
		}
	}
	return (total + settled/2) / settled, last
}

func TestFillsEveryCoreThenStops(t *testing.T) {
	jobs, f := run(t, 10, func(n int) float64 { return float64(min(n, 10)) }, 200)
	if jobs < 9 || jobs > 11 {
		t.Fatalf("%d jobs on 10 cores: %+v", jobs, f)
	}
}

// Output stops at six jobs although four cores stay idle, as with work that
// saturates memory bandwidth.
func TestStopsWhenOutputStopsRisingBesideIdleCores(t *testing.T) {
	jobs, f := run(t, 16, func(n int) float64 { return float64(min(n, 6)) }, 200)
	if jobs < 6 || jobs > 9 {
		t.Fatalf("%d jobs: %+v", jobs, f)
	}
}

func TestMemoryStillExpected(t *testing.T) {
	ref := contract.AttemptRef{Job: "a", Attempt: 1}
	pool := contract.Pool{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 8 << 30}
	grow := func(shape func(i int) uint64, known map[contract.AttemptRef]map[string]uint64) *Memory {
		var m Memory
		for i := range 40 {
			s := contract.Sample{At: time.Unix(int64(i), 0), Attempts: []contract.AttemptReading{{Ref: ref, Footprint: map[string]uint64{"ram": shape(i)}}}}
			m.Observe(&s, known, nil)
		}
		return &m
	}
	climbing := grow(func(i int) uint64 { return uint64(i) << 27 }, nil)
	if got, size := climbing.Ahead(ref, "ram"), uint64(39)<<27; got < size*4/10 || got > size*6/10 {
		t.Errorf("a steady climb expects about half its size again, got %d of %d", got, size)
	}
	level := grow(func(i int) uint64 { return uint64(min(i, 5)) << 30 }, nil)
	if got := level.Ahead(ref, "ram"); got != 0 {
		t.Errorf("a level job expects nothing more, got %d", got)
	}
	// It climbed for 20 s, was frozen for 20 and has just gone on: the time it
	// was held does not make it level.
	var held Memory
	for i := range 42 {
		s := contract.Sample{At: time.Unix(int64(i), 0), Attempts: []contract.AttemptReading{{Ref: ref, Footprint: map[string]uint64{"ram": uint64(min(i, 20)+max(0, i-40)) << 27}}}}
		held.Observe(&s, nil, map[contract.AttemptRef]bool{ref: i > 20 && i <= 40})
	}
	if got, size := held.Ahead(ref, "ram"), uint64(21)<<27; got < size*4/10 {
		t.Errorf("a climbing job that was held is expected to climb on, got %d of %d", got, size)
	}
	known := grow(func(int) uint64 { return 1 << 30 }, map[contract.AttemptRef]map[string]uint64{ref: {"ram": 5 << 30}})
	if got := known.Ahead(ref, "ram"); got != 4<<30 {
		t.Errorf("a learned 5 GiB job at 1 GiB still takes 4, got %d", got)
	}
	if got := known.Room(pool); got != 4<<30 {
		t.Errorf("room = %d", got)
	}
}
