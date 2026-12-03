package placement_test

import (
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"mycelium/internal/myce"
	"mycelium/internal/scenario"
)

// The differential test runs one seeded script against the current queue
// (internal/myce, the reference) and the planner harness, and compares their
// decisions step by step: offers with host, card and size, stops with their
// victim, cause and session, job states and, with -differential.holds, who
// acts next on each waiting job. Every divergence is a planner bug or a
// census entry (testdata/census.tsv) that explains it.
//
// The quick gate runs the fixed fast seeds. A sweep:
//
//	go test ./internal/placement -run TestDifferential -differential.seeds=2000
//
// A failing seed prints its script; replay it with -differential.replay=FILE.
var (
	diffSeeds  = flag.Int("differential.seeds", 0, "seeds to sweep (0 runs the fixed fast seeds)")
	diffFrom   = flag.Int64("differential.from", 1, "first seed of a sweep")
	diffSteps  = flag.Int("differential.steps", 60, "generated steps per seed")
	diffReplay = flag.String("differential.replay", "", "replay a script file a failing seed printed")
	diffHolds  = flag.Bool("differential.holds", false, "also compare who acts next on waiting jobs")
	diffQuiet  = flag.Bool("differential.summary", false, "report divergence classes without failing")
	diffTrace  = flag.Bool("differential.trace", false, "log both traces up to a divergence")
)

// fastSeeds is the quick gate's fixed sample.
var fastSeeds = []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

type known struct {
	step  int
	class string
}

// readBaseline reads the fast seeds' recorded first divergences.
func readBaseline(t *testing.T) map[int64]known {
	data, err := os.ReadFile(filepath.Join("testdata", "differential_baseline.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]known{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
		var seed int64
		var k known
		f := strings.Split(line, "\t")
		if len(f) != 3 {
			t.Fatalf("baseline row %q", line)
		}
		if _, err := fmt.Sscan(f[0], &seed); err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Sscan(f[1], &k.step); err != nil {
			t.Fatal(err)
		}
		k.class = f[2]
		out[seed] = k
	}
	return out
}

// openReference opens the current queue the way its own scenario test does,
// and reads its worker freshness classification for the harness.
func openReference(root string, clock *scenario.Clock, hosts []string) (scenario.Backend, func() map[string]bool, error) {
	queue, err := myce.Open(filepath.Join(root, "state", "queue.db"), filepath.Join(root, "checkpoints"), clock,
		myce.WithCheckpointAvailability(func() bool { return true }),
		myce.WithFileStore(filepath.Join(root, "files"), 1<<30, true))
	if err != nil {
		return scenario.Backend{}, nil, err
	}
	suspect := func() map[string]bool {
		out := map[string]bool{}
		for _, host := range hosts {
			status, err := queue.HostMaintenanceStatus(host)
			if err != nil {
				continue
			}
			for _, w := range status.Workers {
				out[w.Machine.ID] = w.Machine.Suspect
			}
		}
		return out
	}
	return scenario.Backend{Handler: myce.API{Queue: queue, Token: scenario.Token}.Handler(), Tick: queue.Tick, Close: queue.Close}, suspect, nil
}

// divergence is the first step where the planner decided differently.
type divergence struct {
	seed      int64
	step      int
	op        string
	reference []string
	candidate []string
	class     string
	explained string // The census row that explains it, if any.
}

func (d divergence) String() string {
	return fmt.Sprintf("seed %d step %d (%s), class %s\n  main:    %q\n  planner: %q", d.seed, d.step, d.op, d.class, d.reference, d.candidate)
}

// differ replays the script against both and returns the first divergence.
func differ(t *testing.T, s scenario.Script, holds bool) (*divergence, error) {
	hosts := make([]string, len(s.Machines))
	for i, m := range s.Machines {
		hosts[i] = m.ID
	}
	var suspect func() map[string]bool
	ref, err := scenario.Replay(t.Context(), t.TempDir(), func(root string, clock *scenario.Clock) (scenario.Backend, error) {
		b, read, err := openReference(root, clock, hosts)
		suspect = read
		return b, err
	}, s, scenario.ReplayOptions{ReadSuspect: func() map[string]bool { return suspect() }, Holds: holds})
	if err != nil {
		return nil, fmt.Errorf("main: %w", err)
	}
	var mu sync.Mutex
	current := map[string]bool{}
	cand, err := scenario.Replay(t.Context(), t.TempDir(), func(root string, clock *scenario.Clock) (scenario.Backend, error) {
		return openHarnessWith(root, clock, func() map[string]bool {
			mu.Lock()
			defer mu.Unlock()
			return current
		})
	}, s, scenario.ReplayOptions{Reference: &ref, Holds: holds, UseSuspect: func(m map[string]bool) {
		mu.Lock()
		defer mu.Unlock()
		current = m
	}})
	if err != nil {
		return nil, fmt.Errorf("planner: %w", err)
	}
	if *diffTrace {
		for i, st := range ref.Steps {
			var got []string
			if i < len(cand.Steps) {
				got = cand.Steps[i].Events
			}
			step := s.Steps[i]
			desc := step.Op + " " + step.Label + " " + step.Machine
			if step.Job != nil {
				desc += fmt.Sprintf(" %+v", *step.Job)
			}
			t.Logf("%3d %s\n      main:    %q\n      planner: %q", i, desc, st.Events, got)
			if !slices.Equal(st.Events, got) {
				break
			}
		}
		for _, m := range s.Machines {
			t.Logf("machine %+v", m)
		}
	}
	for i := range ref.Steps {
		var got []string
		if i < len(cand.Steps) {
			got = cand.Steps[i].Events
		}
		if !slices.Equal(ref.Steps[i].Events, got) {
			d := &divergence{seed: s.Seed, step: i, op: s.Steps[i].Op, reference: ref.Steps[i].Events, candidate: got}
			d.class = classify(d.reference, d.candidate)
			d.explained = explain(s, d)
			return d, nil
		}
	}
	return nil, nil
}

// classify names a divergence by the first event the two sides disagree on,
// and for an offer to the same job, by the field that differs.
func classify(ref, cand []string) string {
	only := func(a, b []string) []string {
		var out []string
		for _, e := range a {
			if !slices.Contains(b, e) {
				out = append(out, e)
			}
		}
		return out
	}
	kind := func(e string) string { return strings.Fields(e)[0] }
	r, c := only(ref, cand), only(cand, ref)
	switch {
	case len(r) > 0 && len(c) > 0 && kind(r[0]) == "offer" && kind(c[0]) == "offer":
		a, b := strings.Fields(r[0]), strings.Fields(c[0])
		if a[1] != b[1] {
			return "offer to another job"
		}
		names := []string{"", "", "", "machine", "devices"}
		for i := 3; i < min(len(a), len(b)); i++ {
			if a[i] != b[i] {
				if i < len(names) {
					return "offer " + names[i] + " differs"
				}
				return "offer " + strings.SplitN(a[i], "=", 2)[0] + " differs"
			}
		}
		return "offer size fields differ"
	case len(r) > 0 && len(c) > 0 && kind(r[0]) == kind(c[0]):
		return kind(r[0]) + " differs"
	case len(r) > 0:
		return kind(r[0]) + " only on main"
	case len(c) > 0:
		return kind(c[0]) + " only on planner"
	}
	return "order"
}

// explain returns the census row that accounts for a divergence, if one does.
func explain(s scenario.Script, d *divergence) string {
	for _, e := range explanations {
		if e.match(s, d) {
			return e.row
		}
	}
	return ""
}

// explanation ties a census row to the divergences it accounts for.
type explanation struct {
	row   string
	match func(scenario.Script, *divergence) bool
}

var explanations = []explanation{}

func TestDifferential(t *testing.T) {
	// The reference queue logs every slow request; the trace is the evidence.
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	if *diffReplay != "" {
		data, err := os.ReadFile(*diffReplay)
		if err != nil {
			t.Fatal(err)
		}
		s, err := scenario.ParseScript(data)
		if err != nil {
			t.Fatal(err)
		}
		d, err := differ(t, s, *diffHolds)
		if err != nil {
			t.Fatal(err)
		}
		if d != nil {
			t.Fatalf("%s\nexplained by: %q", d, d.explained)
		}
		return
	}
	seeds := fastSeeds
	// The fast seeds ratchet against testdata/differential_baseline.tsv:
	// each known divergence may move later or vanish, never earlier, and a
	// matching seed may not start to diverge.
	baseline := readBaseline(t)
	fast := *diffSeeds == 0
	if !fast {
		seeds = nil
		for i := range *diffSeeds {
			seeds = append(seeds, *diffFrom+int64(i))
		}
	}
	var mu sync.Mutex
	matched, total := 0, 0
	classes := map[string][]int64{}
	explained := map[string][]int64{}
	t.Run("seeds", func(t *testing.T) {
		for _, seed := range seeds {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				s := scenario.GenerateScript(seed, *diffSteps)
				d, err := differ(t, s, *diffHolds)
				if err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				defer mu.Unlock()
				total += len(s.Steps)
				if d == nil {
					matched += len(s.Steps)
					if _, known := baseline[seed]; fast && known {
						t.Logf("seed %d now matches main: remove it from the baseline", seed)
					}
					return
				}
				matched += d.step
				if b, known := baseline[seed]; fast && known && d.step >= b.step {
					t.Logf("known divergence (baseline step %d, class %s): %s", b.step, b.class, d)
					classes[d.class] = append(classes[d.class], seed)
					return
				}
				if d.explained != "" {
					explained[d.explained] = append(explained[d.explained], seed)
					return
				}
				classes[d.class] = append(classes[d.class], seed)
				switch {
				case *diffTrace:
					t.Errorf("%s", d)
				case !*diffQuiet:
					t.Errorf("%s\nreplay: save this script and run -differential.replay=FILE\n%s", d, s.JSON())
				}
			})
		}
	})
	report := func(title string, m map[string][]int64) {
		keys := make([]string, 0, len(m))
		total := 0
		for k, v := range m {
			keys = append(keys, k)
			total += len(v)
		}
		sort.Strings(keys)
		t.Logf("%s: %d of %d seeds", title, total, len(seeds))
		for _, k := range keys {
			v := m[k]
			slices.Sort(v)
			t.Logf("  %-40s %4d  e.g. seeds %v", k, len(v), v[:min(len(v), 8)])
		}
	}
	t.Logf("steps matched before the first divergence: %d of %d", matched, total)
	report("unexplained divergences", classes)
	report("explained by the census", explained)
}
