package contract

import "testing"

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

// A refusal stands, however a later check ends, until it is withdrawn or the
// translation changes. A check that shows nothing takes back no match.
func TestAVerdictStands(t *testing.T) {
	ok, no, dunno := FormResult{Shown: true}, FormResult{Refused: "differs"}, FormResult{Unsettled: "no answer"}
	for _, tc := range []struct {
		name   string
		said   []FormResult
		wanted FormResult
	}{
		{"a match", []FormResult{dunno, ok}, ok},
		{"nothing after a match", []FormResult{ok, dunno}, ok},
		{"a refusal after a match", []FormResult{ok, no}, no},
		{"a match after a refusal", []FormResult{no, ok}, no},
		{"withdrawn, then a match", []FormResult{no, {Withdrawn: true}, ok}, ok},
		{"withdrawn", []FormResult{ok, {Withdrawn: true}}, FormResult{}},
	} {
		var f FormResult
		for _, next := range tc.said {
			f = f.Then(next)
		}
		if f != tc.wanted {
			t.Errorf("%s: %+v, want %+v", tc.name, f, tc.wanted)
		}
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
