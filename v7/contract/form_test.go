package contract

import "testing"

func TestProgramRecipe(t *testing.T) {
	job := func(command ...string) Spec { return Spec{Project: "p", Run: RunSpec{Command: command}} }
	base := job("python", "train.py", "--seed", "1", "--lr=0.1", "a.json")
	edited, sent := base, base
	edited.Files = FileManifest{"train.py": {SHA256: "new"}}
	sent.Files = FileManifest{"a.json": {SHA256: "data"}}
	other := base
	other.Environment.Name = "torch"
	for _, tc := range []struct {
		name string
		a, b Spec
		same bool
	}{
		{"values", base, job("python", "train.py", "--lr=9", "--seed", "-2", "b.json"), true},
		{"inputs", base, sent, true},
		{"modules' values", job("python", "-m", "pkg.run", "x"), job("python", "-m", "pkg.run", "y"), true},
		{"program", base, job("python", "eval.py", "--seed", "1", "--lr=0.1", "a.json"), false},
		{"code", base, edited, false},
		{"options", base, job("python", "train.py", "--seed", "1", "--lr=0.1", "--fp16", "a.json"), false},
		{"environment", base, other, false},
		{"module", job("python", "-m", "pkg.run"), job("python", "-m", "pkg.eval"), false},
		{"inline code", job("python", "-c", "print(1)"), job("python", "-c", "print(2)"), false},
		{"shell line", job("bash", "-c", "python a.py 1"), job("bash", "-c", "python a.py 2"), false},
		{"unknown program", job("tool", "1"), job("tool", "2"), false},
	} {
		if got := tc.a.ProgramRecipe() == tc.b.ProgramRecipe(); got != tc.same {
			t.Errorf("%s: same kind %v, want %v", tc.name, got, tc.same)
		}
	}
	if base.Run.Command[3] != "1" {
		t.Error("the spec changed")
	}
}

// Each check that matches carries twice as many results as the one before, and
// the first refusal of a version stands.
func TestFormProofGrowsWithItsChecks(t *testing.T) {
	use, ok, no := FormResult{Version: "1"}, FormResult{Version: "1", Shown: true}, FormResult{Version: "1", Refused: "differs"}
	var f FormResult
	if f = f.Then(use); f.Holds() {
		t.Fatal("holds without a check")
	}
	for _, want := range []int{2, 4, 8} {
		f = f.Then(ok)
		got := 0
		for ; f.Holds(); got++ {
			f = f.Then(use)
		}
		if got != want {
			t.Fatalf("%d results before the next check, want %d", got, want)
		}
	}
	if f = f.Then(no).Then(ok); f.Holds() || f.Refused == "" {
		t.Fatalf("a later match took back a refusal: %+v", f)
	}
	if f = f.Then(FormResult{Version: "2", Shown: true}); !f.Holds() || f.Checks != 1 {
		t.Fatalf("a new version starts over: %+v", f)
	}
}
