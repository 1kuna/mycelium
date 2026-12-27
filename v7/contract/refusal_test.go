package contract

import (
	"testing"
	"time"
)

// Refusals close together double the delay; hours apart they start over.
func TestDiskDelayFades(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	last := Refusal{Kind: RefusedDisk, At: at}
	for i, step := range []struct{ since, want time.Duration }{
		{time.Minute, time.Minute},
		{2 * time.Minute, 2 * time.Minute},
		{3 * time.Minute, 4 * time.Minute},
		{5 * time.Minute, 8 * time.Minute},
		{9 * time.Minute, 16 * time.Minute},
		{17 * time.Minute, 32 * time.Minute},
		{33 * time.Minute, 32 * time.Minute},
		{32*time.Minute + 2*maxDiskDelay, 16 * time.Minute},
		{6 * time.Hour, 0},
		{2 * time.Hour, 0},
	} {
		at = at.Add(step.since)
		last = Refusal{Kind: RefusedDisk, At: at}.Following(last, at, false)
		if last.After != step.want {
			t.Fatalf("refusal %d waits %v, want %v", i+2, last.After, step.want)
		}
		if again := (Refusal{Kind: RefusedDisk, At: at}).Following(last, at, false); again.After != step.want {
			t.Fatalf("the same refusal reported twice waits %v, want %v", again.After, step.want)
		}
	}
}

// Production tries again soon however often it was refused. Only more room on
// the volume that was short ends a delay early.
func TestDiskDelayEnds(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reading := func(after time.Duration, state, cache uint64) *MachineView {
		return &MachineView{Sample: Sample{At: at.Add(after), DiskAt: at.Add(after), Disk: []DiskVolume{
			{ID: "state", StateRoot: true, RoomBytes: state << 30}, {ID: "cache", CacheRoot: true, RoomBytes: cache << 30}, {ID: "other", RoomBytes: 100 << 30}}}}
	}
	last := Refusal{Kind: RefusedDisk, At: at.Add(-time.Minute), After: 32 * time.Minute}
	unknown := reading(0, 10, 200).Sample.OutOfDisk("").Following(last, at, false)
	sized := unknown
	sized.Need = map[string]uint64{"cache": 1 << 30}
	urgent := sized.Following(last, at, true)
	for name, c := range map[string]struct {
		retry Refusal
		on    *MachineView
		want  bool
	}{
		"nothing changed":            {unknown, reading(5*time.Minute, 10, 200), true},
		"growth on another volume":   {unknown, reading(5*time.Minute, 10, 900), true},
		"growth where it was short":  {unknown, reading(5*time.Minute, 20, 200), false},
		"growth at once":             {unknown, reading(time.Second, 20, 200), true},
		"growth on the named volume": {sized, reading(5*time.Minute, 10, 300), false},
		"growth beside it":           {sized, reading(5*time.Minute, 90, 200), true},
		"production, at once":        {urgent, reading(time.Minute, 10, 200), true},
		"production, soon":           {urgent, reading(3*time.Minute, 10, 200), false},
	} {
		if got := c.retry.Lacks(c.on); got != c.want {
			t.Errorf("%s: waits %v, want %v", name, got, c.want)
		}
	}
}

// A machine makes room a few times for work it keeps refusing, then ever more
// rarely. Refusals in room that was only free by chance change nothing.
func TestDiskPressEnds(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	last := Refusal{Kind: RefusedDisk, At: at}
	pressed := 0
	for m := range 24 * 60 {
		now := at.Add(time.Duration(m+1) * time.Minute)
		if last.Presses(now) {
			pressed++
		} else if m%40 != 0 {
			continue
		}
		last = Refusal{Kind: RefusedDisk, At: now}.Following(last, now, true)
	}
	if pressed < 6 || pressed > 9 {
		t.Errorf("made room %d times in a day", pressed)
	}
}
