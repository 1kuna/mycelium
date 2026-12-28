package store

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// A queue is updated under live jobs. What each machine refused them, in the
// separate records of before, still counts, and is stored once from then on.
func TestReadsOldRefusals(t *testing.T) {
	at := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	old := `{"id":"j","state":"queued","refused":{"a":3,"b":2},
		"launch_failures":{"a":{"cpu":{"session":"s","version":"v","fingerprint":"f","detail":"no installer","until":"2026-12-24T12:04:00Z","failures":3,"setup":true}},
			"c":{"cpu":{"session":"s","detail":"no such platform","unsupported":true}}},
		"disk_retries":{"a":{"at":"2026-12-24T12:00:00Z","room":{"x":5},"need":{"x":9},"tried":{"x":6},"reason":"full","after":60000000000,"kept":2,"kept_at":"2026-12-24T12:00:00Z"}},
		"ram_retries":{"a":{"at":"2026-12-24T12:00:00Z","usable":7,"blocked":true,"reason":"tight"},"b":{"at":"2026-12-24T12:00:00Z","reason":"ran out","needs":11}}}`
	tx := &Tx{}
	j, err := tx.DecodeJob([]byte(old))
	if err != nil {
		t.Fatal(err)
	}
	worker := contract.WorkerID{Session: "s", Version: "v", Fingerprint: "f"}
	for _, want := range []contract.Refusal{
		{Machine: "a", Variant: "cpu", Kind: contract.RefusedSetup, Reason: "no installer", At: at, After: 4 * time.Minute, Times: 3, Worker: worker},
		{Machine: "a", Kind: contract.RefusedDisk, Reason: "full", At: at, Room: map[string]uint64{"x": 5}, Need: map[string]uint64{"x": 9}, Tried: map[string]uint64{"x": 6}, After: time.Minute, Kept: 2, KeptAt: at},
		{Machine: "a", Kind: contract.RefusedRAM, Reason: "tight", At: at, Room: map[string]uint64{"ram": 0}},
		{Machine: "b", Kind: contract.RefusedRAM, Reason: "ran out", At: at, Need: map[string]uint64{"ram": 11}},
		{Machine: "b", Kind: contract.RefusedOnce, Times: 2},
		{Machine: "c", Variant: "cpu", Kind: contract.RefusedPlatform, Reason: "no such platform", Worker: contract.WorkerID{Session: "s"}},
	} {
		found := false
		for _, got := range j.Refusals {
			found = found || reflect.DeepEqual(got, want)
		}
		if !found {
			t.Errorf("missing %+v", want)
		}
	}
	if len(j.Refusals) != 6 || j.Refusals.Times("a") != 3 || j.Refusals.Times("b") != 2 {
		t.Errorf("got %+v", j.Refusals)
	}
	data, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := tx.DecodeJob(data); err != nil || !reflect.DeepEqual(again.Refusals, j.Refusals) {
		t.Errorf("stored and read again: %+v, %v", again.Refusals, err)
	}

	var m Machine
	if err := json.Unmarshal([]byte(`{"id":"a","load_failures":{"engine":{"cuda":{"session":"s","detail":"won't load","until":"2026-12-24T12:01:00Z","failures":1}}}}`), &m); err != nil {
		t.Fatal(err)
	}
	if got := m.Refusals["engine"].Launch("", "cuda"); got.Reason != "won't load" || got.Times != 1 || !got.At.Equal(at) {
		t.Errorf("engine refusal %+v", got)
	}
}

func TestOldRAMRefusalKeepsReturnedMemoryHold(t *testing.T) {
	const gib = 1 << 30
	tx := &Tx{}
	job, err := tx.DecodeJob([]byte(`{"id":"job","state":"queued","ram_retries":{"worker":{"at":"2026-01-01T00:00:00Z","usable":2147483648,"held":12884901888,"reason":"tight"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	r := job.Refusals.RAM("worker")
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := contract.MachineView{Sample: contract.Sample{
		At:    at.Add(time.Second),
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 16 * gib, FreeBytes: 8 * gib}},
	}}
	if !r.Stands(&m, m.Sample.At) {
		t.Error("refusal cleared when only the job's own RAM came back")
	}
	m.Sample.At = at.Add(16 * time.Second)
	if r.Stands(&m, m.Sample.At) {
		t.Error("refusal held after the retry delay")
	}
}
