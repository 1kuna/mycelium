package contract

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestShareFollowsClassAndPriority(t *testing.T) {
	for _, class := range JobClasses() {
		low := Share(class, "low")
		normal := Share(class, "normal")
		urgent := Share(class, "urgent")
		if low < 1 || low >= normal || normal >= urgent || urgent >= 1000 || Share(class, "") != normal {
			t.Errorf("%s shares (low, normal, urgent) = %d, %d, %d", class, low, normal, urgent)
		}
		switch class {
		case "production":
			if low < 100 || low <= Share("interactive", "urgent") {
				t.Errorf("low production's share is %d", low)
			}
		case "interactive":
		default:
			if urgent >= Share("interactive", "low") {
				t.Errorf("urgent %s, at %d, overtook interactive", class, urgent)
			}
		}
	}
}

func TestSubmissionReceiverClassFilter(t *testing.T) {
	r := Receiver{Event: EventSubmitted, Class: "production"}
	if !r.ValidSubscription() || !r.MatchesSubmission("production") || r.MatchesSubmission("experiment") {
		t.Fatal("production subscription must match production alone")
	}
	r.Class = ""
	if !r.ValidSubscription() || !r.MatchesSubmission("experiment") || !r.MatchesSubmission("production") {
		t.Fatal("an empty class filter must match every class")
	}
	r.Class = "typo"
	if r.ValidSubscription() {
		t.Fatal("a class filter must use a supported job class")
	}
	if (Receiver{}).MatchesSubmission("experiment") || (Receiver{Class: "production"}).ValidSubscription() {
		t.Fatal("legacy completion registrations must neither match submissions nor accept a class filter")
	}
}

// The documented job examples' specs decode into Spec with unknown fields
// refused: the wire field set matches r6.77's documented surface.
func TestSpecDecodesDocumentedExamples(t *testing.T) {
	paths, _ := filepath.Glob("../../docs/schemas/examples/job-*.json")
	if len(paths) == 0 {
		t.Fatal("no documented job examples found")
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var reply struct {
			Spec json.RawMessage `json:"spec"`
		}
		if err := json.Unmarshal(data, &reply); err != nil {
			t.Fatal(path, err)
		}
		decoder := json.NewDecoder(bytes.NewReader(reply.Spec))
		decoder.DisallowUnknownFields()
		var spec Spec
		if err := decoder.Decode(&spec); err != nil {
			t.Errorf("%s: %v", filepath.Base(path), err)
		}
	}
}

func TestReasonInvariant(t *testing.T) {
	by := time.Unix(100, 0)
	for _, c := range []struct {
		r  Reason
		ok bool
	}{
		{Reason{Code: ReasonWaitingForRoom, Owner: OwnerMycelium, Clears: "room frees", By: &by}, true},
		{Reason{Code: ReasonWaitingForRoom, Owner: OwnerMycelium, Clears: "room frees"}, true}, // nobody can say when
		{Reason{Code: ReasonReleasing, Owner: OwnerMycelium, Clears: "it has left"}, false},
		{Reason{Code: ReasonPaused, Owner: OwnerYou, Clears: "resumed", Next: "myce resume ID"}, true},
		{Reason{Code: ReasonPaused, Owner: OwnerMycelium, Clears: "resumed", By: &by}, false},
		{Reason{Code: ReasonCantRunAnywhere, Owner: OwnerYou, Clears: "a variant fits", Next: "add a variant", Machine: "m1"}, false},
		{Reason{Code: "host_cooldown", Owner: OwnerMycelium, Clears: "timer", By: &by}, false},
	} {
		if err := c.r.Validate(); (err == nil) != c.ok {
			t.Errorf("%+v: got %v", c.r, err)
		}
	}
}

func TestFakeClockFiresDueTimers(t *testing.T) {
	c := NewFakeClock(time.Unix(0, 0))
	late, early := c.After(2*time.Second), c.After(time.Second)
	c.Advance(time.Second)
	select {
	case <-early:
	default:
		t.Fatal("due timer did not fire")
	}
	select {
	case <-late:
		t.Fatal("future timer fired")
	default:
	}
}

func TestEstimateT(t *testing.T) {
	e := Estimate{Duration: time.Hour, Setup: time.Minute, Success: 0.5}
	if got := e.T(time.Minute); got != 2*time.Hour+2*time.Minute {
		t.Fatal(got)
	}
	if (Estimate{Duration: Unknown, Success: 1}).T(0) != Unknown {
		t.Fatal("unknown duration must give unknown T")
	}
}

func TestStallStringKeepsFractionalSeconds(t *testing.T) {
	got := (Stall{QuietSeconds: 1.5, LongestRunSeconds: 2.25, Runs: 2, Machine: "m"}).String()
	want := "stalled: no CPU, disk, GPU or output for 1.5s on m; 2 finished runs took at most 2.25s"
	if got != want {
		t.Fatalf("stall text = %q, want %q", got, want)
	}
}

// What a Mac builds for its own jobs is no use to one in a Linux guest, whose
// environment another machine lends.
func TestAGuestsEnvironmentIsNotBuiltByItsHost(t *testing.T) {
	mac := MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu"}}
	linux := MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu"}}
	inv := Inventory{Kind: mac, IsolatedEnvironmentBuilds: "ready", TargetedIsolatedStaging: true, Lanes: []ExecutionLane{{Kind: mac}, {Kind: linux, From: "lender"}}}
	for os, want := range map[string]string{"darwin": "image", "linux": "plain"} {
		v := Variant{Target: ExecutionTarget{OS: os, Arch: "arm64", Platform: "cpu"}, Environment: &EnvironmentRecipe{Key: "plain", ImageKey: "image"}}
		if got := v.ForInventory(inv).Environment.Key; got != want {
			t.Errorf("%s: %s environment, want the %s one", os, got, want)
		}
	}
}
