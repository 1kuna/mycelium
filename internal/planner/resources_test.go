package planner

import (
	"reflect"
	"testing"
)

func TestPlaceUsesOneLedgerPerPool(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Machine, *Job)
		want      int
	}{
		{"unified", func(m *Machine, j *Job) {
			d := testDevice("card-a", 100)
			d.Unified = true
			m.Devices = []Device{d}
			j.Variants[0].Backend = d.Backend
		}, 2},
		{"discrete sharding", func(m *Machine, j *Job) {
			m.Devices = []Device{testDevice("card-a", 20), testDevice("card-b", 20)}
			j.Variants[0].Backend = "accelerator"
			j.Variants[0].DeviceRAM.Peak, j.Variants[0].Devices = 11, 2
		}, 1},
		{"first run claims whole discrete card", func(m *Machine, j *Job) {
			d := testDevice("card-a", 20)
			d.Memory.Free = 19
			m.Devices = []Device{d}
			j.Variants[0].Backend, j.Variants[0].DeviceRAM.Hint = d.Backend, 1
		}, 0},
		{"fixed card budget fits one first run", func(m *Machine, j *Job) {
			d := testDevice("card-a", 20)
			d.Memory.Measured, d.Memory.Fixed = false, true
			m.Devices = []Device{d}
			j.Variants[0].Backend = d.Backend
		}, 1},
		{"measured peak too large for device", func(m *Machine, j *Job) {
			m.Devices = []Device{testDevice("card-a", 20)}
			j.Variants[0].Backend, j.Variants[0].DeviceRAM.Peak = "accelerator", 21
		}, 0},
		{"present footprint and pending assignments", func(_ *Machine, _ *Job) {}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, j := testHost("worker"), testJob("one", 25)
			tc.configure(&m, &j)
			a := Attempt{Machine: m.ID, RAM: Footprint{Resident: 15, HighWater: 20, Expected: 30}}
			pending := Attempt{Machine: m.ID, RAM: Footprint{Expected: 10}}
			other, third := j, j
			other.ID, third.ID = "two", "three"
			s := Snapshot{Machines: []Machine{m}, Jobs: []Job{third, other, j}, Running: []Attempt{a, pending}}
			clock := &testClock{}
			p := Place(s, clock)
			if len(p.Starts) != tc.want || len(p.Waiting) != 3-tc.want || clock.reads != 1 {
				t.Fatalf("want %d starts with one clock read: %+v", tc.want, p)
			}
			if again := Place(s, clock); !reflect.DeepEqual(again, p) {
				t.Fatalf("same snapshot produced different plans: %+v and %+v", p, again)
			}
		})
	}
}
