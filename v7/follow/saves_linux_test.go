package follow

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
)

// A save reaches the machine whole and before its marker, and the worker's
// answers reach the job. What the job or the worker is done with goes.
func TestSavesPassBothWays(t *testing.T) {
	theirs, mine := t.TempDir(), t.TempDir()+"/saves"
	marker := func(n int) string {
		b, _ := json.Marshal(map[string]any{"protocol": "p", "myce_checkpoint": map[string]any{"generation": n}})
		return string(b)
	}
	write(t, theirs+"/generation-1/state", "one")
	write(t, theirs+"/generation.json", marker(1))
	write(t, theirs+"/.myce-accepted.json", `{"generation":1}`)
	s, err := newSaves(mine, theirs, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	is := func(p, want string) {
		t.Helper()
		if b, err := os.ReadFile(p); string(b) != want {
			t.Errorf("%s: %q, %v", strings.TrimPrefix(p, theirs), b, err)
		}
	}
	round := func() {
		t.Helper()
		s.told = s.told.Add(-1 << 40)
		if err := s.round(); err != nil {
			t.Fatal(err)
		}
	}
	is(mine+"/generation-1/state", "one")
	write(t, mine+"/generation-2/Data", "a")
	write(t, mine+"/generation-2/data", "bb")
	round()
	if _, err := os.Stat(theirs + "/generation-2"); err == nil {
		t.Error("an unfinished save is there")
	}
	is(theirs+"/"+savesProgress, `{"generation":2,"hashed":0,"written":3}`)
	write(t, mine+"/generation.json", marker(2))
	round()
	is(theirs+"/generation-2/Data", "a")
	is(theirs+"/generation-2/data", "bb")
	is(theirs+"/generation.json", marker(2))
	write(t, theirs+"/.myce-sending.json", marker(2))
	write(t, theirs+"/.myce-accepted.json", `{"generation":2}`)
	round()
	is(mine+"/.myce-sending.json", marker(2))
	is(mine+"/.myce-accepted.json", `{"generation":2}`)
	for _, p := range []string{theirs, mine} {
		if _, err := os.Stat(p + "/generation-1"); err == nil {
			t.Error("the save before the accepted one is still in", p)
		}
	}
	// What the machine's disk takes for one name ends the job; it never keeps one of the two.
	write(t, theirs+"/"+savesFresh, "")
	if err := s.copy(s.mine, "generation-2", s.theirs, savesFresh); !errors.Is(err, errNames) {
		t.Error("a name that was taken:", err)
	}
}
