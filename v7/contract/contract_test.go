package contract

import (
	"bytes"
	"encoding/json"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDiskWeightFollowsClassAndPriority(t *testing.T) {
	for _, class := range JobClasses() {
		low := DiskWeight(class, "low")
		normal := DiskWeight(class, "normal")
		urgent := DiskWeight(class, "urgent")
		if low < 1 || low >= normal || normal >= urgent || urgent >= 1000 || DiskWeight(class, "") != normal {
			t.Errorf("%s disk weights (low, normal, urgent) = %d, %d, %d", class, low, normal, urgent)
		}
		switch class {
		case "production":
			if low < 100 || low <= DiskWeight("interactive", "urgent") {
				t.Errorf("low production weight %d lost its disk share", low)
			}
		case "interactive":
		default:
			if urgent >= DiskWeight("interactive", "low") {
				t.Errorf("urgent %s weight %d overtook interactive", class, urgent)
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
		{Reason{Code: ReasonWaitingForRoom, Owner: OwnerMycelium, Clears: "room frees"}, false},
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

// No v7 package imports the old tree.
func TestNoV7PackageImportsOldTree(t *testing.T) {
	root := ".."
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			if strings.HasPrefix(strings.Trim(spec.Path.Value, `"`), "mycelium/internal/") {
				t.Errorf("%s imports %s", path, spec.Path.Value)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
