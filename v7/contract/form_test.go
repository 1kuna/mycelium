package contract

import (
	"slices"
	"testing"
	"time"
)

func TestCheckoutMemoryRecipe(t *testing.T) {
	base := Spec{Project: "project", Run: RunSpec{Command: []string{
		"sh", "-c", "checkout v1", "myce-git", "sh", "-c", "cd v1", "myce-cd", "./package", "tool", "--filter", "one",
	}}, Files: FileManifest{SourceBundle: {SHA256: "old"}, FirstSourcePart: {SHA256: "old part"}, "input": {SHA256: "input"}}}
	next := base
	next.Files = FileManifest{SourceBundle: {SHA256: "new"}, "input": {SHA256: "input"}}
	next.Run.Command = slices.Clone(base.Run.Command)
	next.Run.Command[2], next.Run.Command[6] = "checkout v2", "cd v2"
	key := base.CheckoutMemoryRecipe()
	if key == "" || next.CheckoutMemoryRecipe() != key || next.MemoryRecipe() == base.MemoryRecipe() {
		t.Fatal("only checkout memory history should follow the invocation across source and generated wrapper changes")
	}
	invocation := base.InvocationRecipe()
	if next.InvocationRecipe() != invocation {
		t.Fatal("the invocation changed with a source revision")
	}
	for _, tc := range []struct {
		name   string
		change func(*Spec)
	}{
		{"filter", func(s *Spec) { s.Run.Command[11] = "two" }},
		{"directory", func(s *Spec) { s.Run.Command[8] = "./other" }},
		{"project", func(s *Spec) { s.Project = "another" }},
		{"input", func(s *Spec) { s.Files["input"] = FileRef{SHA256: "different"} }},
		{"shell", func(s *Spec) { s.Run.Command[9] = "sh -c 'different command'" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := next
			s.Files = FileManifest{SourceBundle: next.Files[SourceBundle], "input": next.Files["input"]}
			s.Run.Command = slices.Clone(next.Run.Command)
			tc.change(&s)
			if s.CheckoutMemoryRecipe() == key {
				t.Fatal("changed invocation reused checkout memory")
			}
			if same := s.InvocationRecipe() == invocation; same != (tc.name == "input") {
				t.Fatalf("same invocation = %t after changing %s", same, tc.name)
			}
		})
	}
	next.WorkerData = WorkerDataEphemeral
	if next.CheckoutMemoryRecipe() != "" {
		t.Fatal("ephemeral work has a checkout memory key")
	}
	for _, class := range []string{"production", "interactive"} {
		s := base
		s.Class = class
		if s.CheckoutMemoryRecipe() != "" {
			t.Fatalf("%s submits must not use checkout memory", class)
		}
	}
	s := base
	s.Project = "default"
	if s.CheckoutMemoryRecipe() != "" {
		t.Fatal("unrelated folders share the default project")
	}

}

func TestProgramRecipe(t *testing.T) {
	job := func(command ...string) Spec { return Spec{Project: "p", Run: RunSpec{Command: command}} }
	with := func(s Spec, name, sha string) Spec {
		s.Files = FileManifest{name: {SHA256: sha}}
		return s
	}
	base := job("python", "train.py", "--seed", "1", "--lr=0.1", "a.json")
	edited, sent, resent := base, base, base
	edited.Files = FileManifest{"train.py": {SHA256: "new"}}
	sent.Files = FileManifest{"a.json": {SHA256: "data"}}
	resent.Files = FileManifest{"a.json": {SHA256: "other data"}}
	other := base
	other.Environment.Name = "torch"
	for _, tc := range []struct {
		name string
		a, b Spec
		same bool
	}{
		{"numbers", base, job("python", "train.py", "--seed", "-2", "--lr=9", "a.json"), true},
		{"a word", job("python", "main.py", "train"), job("python", "main.py", "generate"), false},
		{"an option's word", job("python", "main.py", "--task", "asr"), job("python", "main.py", "--task", "segment"), false},
		{"a joined option's word", job("python", "main.py", "--model=org/tiny"), job("python", "main.py", "--model=org/70b"), false},
		{"number format", job("python", "main.py", "--dtype", "float32"), job("python", "main.py", "--dtype", "float16"), false},
		{"bits", job("python", "main.py", "--bits", "4"), job("python", "main.py", "--bits", "8"), false},
		{"precision", job("python", "main.py", "--precision=16"), job("python", "main.py", "--precision=32"), false},
		{"data files", with(job("python", "a.py", "--in", "x.wav"), "x.wav", "1"), with(job("python", "a.py", "--in", "y.wav"), "y.wav", "2"), true},
		{"a settings file", with(job("python", "a.py", "--config", "c.yaml"), "c.yaml", "1"), with(job("python", "a.py", "--config", "c.yaml"), "c.yaml", "2"), false},
		{"settings in JSON", with(job("python", "a.py", "--config=c.json"), "c.json", "1"), with(job("python", "a.py", "--config=c.json"), "c.json", "2"), false},
		{"settings it finds itself", with(job("python", "a.py"), "run.toml", "1"), with(job("python", "a.py"), "run.toml", "2"), false},
		{"what it reads", sent, resent, true},
		{"modules' values", job("python", "-m", "pkg.run", "1"), job("python", "-m", "pkg.run", "2"), true},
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
func TestFormsAreCheckedForGood(t *testing.T) {
	use, ok, no := FormResult{Version: "1"}, FormResult{Version: "1", Shown: true}, FormResult{Version: "1", Refused: "differs"}
	var f FormResult
	at := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	if f = f.Then(use, at); f.Left() > 0 {
		t.Fatal("holds without a check")
	}
	for _, want := range []int{2, 4, 4, 4} {
		f = f.Then(ok, at)
		got := 0
		for ; f.Left() > 0; got++ {
			f = f.Then(use, at)
		}
		if got != want {
			t.Fatalf("%d results before the next check, want %d", got, want)
		}
	}
	if f = f.Then(no, at).Then(ok, at); f.Left() > 0 || f.Refused == "" {
		t.Fatalf("a later match took back a refusal: %+v", f)
	}
	if f = f.Then(FormResult{Version: "2", Shown: true}, at); f.Left() == 0 || f.Checks != 1 {
		t.Fatalf("a new version starts over: %+v", f)
	}
}

func TestPieceProgram(t *testing.T) {
	parent := Spec{Files: FileManifest{"b.wav": {SHA256: "b"}}}
	kind := func(own FileManifest, args ...string) WorkKey { return parent.PieceProgram("k", args, own) }
	if kind(nil, "--shard", "3") != kind(nil, "--shard", "4") || kind(nil, "b.wav") != "k" {
		t.Error("pieces that differ in numbers and data are not one kind")
	}
	settings := func(sha string) FileManifest { return FileManifest{"c.yaml": {SHA256: sha}} }
	if kind(nil, "--task", "asr") == kind(nil, "--task", "segment") || kind(nil, "--task", "asr") == "k" || kind(settings("1")) == kind(settings("2")) {
		t.Error("pieces that run other code are one kind")
	}
}
