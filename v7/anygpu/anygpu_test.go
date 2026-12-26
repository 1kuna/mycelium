package anygpu

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func files(name string, b []byte) Files {
	return Files{name: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }}
}

func npy(v ...float32) []byte {
	header := "{'descr': '<f4', 'fortran_order': False, 'shape': (4,), }\n"
	b := append([]byte("\x93NUMPY\x01\x00"), byte(len(header)), 0)
	b, _ = binary.Append(append(b, header...), binary.LittleEndian, v)
	return b
}

func gray(v ...uint8) []byte {
	var b bytes.Buffer
	_ = png.Encode(&b, &image.Gray{Pix: v, Stride: 1, Rect: image.Rect(0, 0, 1, len(v))})
	return b.Bytes()
}

func TestCompare(t *testing.T) {
	for _, tc := range []struct {
		name, file      string
		ref, got, noise []byte
		verdict         Verdict
		why             string
		withoutNoise    Verdict
	}{
		{"equal", "r.json", []byte(`{"text":"hi","p":0.5}`), []byte(`{"text":"hi","p":0.5}`), []byte(`{"text":"hi","p":0.6}`), Same, "", Same},
		{"spacing and key order are not the answer", "r.json", []byte(`{"a":1,"p":0.5}`), []byte("{\"p\": 0.5,\n\"a\": 1}"), []byte(`{"a":1,"p":0.5}`), Same, "", Same},
		{"within its own movement", "r.json", []byte(`{"p":[0.5000,0.2000]}`), []byte(`{"p":[0.5002,0.2001]}`), []byte(`{"p":[0.5001,0.2002]}`), Same, "", NeedsNoise},
		{"past its own movement", "r.json", []byte(`{"p":[0.5000,0.2000]}`), []byte(`{"p":[0.5100,0.2001]}`), []byte(`{"p":[0.5101,0.2001]}`), Differs, "p is off", NeedsNoise},
		// A small value is judged by its own field, not hidden by a large one.
		{"small field beside a large one", "r.json", []byte(`{"big":[90000.5],"small":[0.01]}`), []byte(`{"big":[90000.5],"small":[0.02]}`), []byte(`{"big":[90001.5],"small":[0.02]}`), Differs, "small is off", NeedsNoise},
		{"small number listed beside a large one", "r.json", []byte(`{"p":[1000.5,0.01]}`), []byte(`{"p":[1000.5,0.011]}`), []byte(`{"p":[1000.6,0.011]}`), Differs, "near 1e-2", NeedsNoise},
		{"small number far past its own movement", "r.json", []byte(`{"p":[0.9123,0.0100]}`), []byte(`{"p":[0.9123,0.0130]}`), []byte(`{"p":[0.9134,0.01306]}`), Differs, "near 1e-2", NeedsNoise},
		{"small number that moves with the large one", "r.json", []byte(`{"p":[1000.5,0.01]}`), []byte(`{"p":[1000.6,0.010001]}`), []byte(`{"p":[1000.7,0.010002]}`), Same, "", NeedsNoise},
		{"another word", "r.json", []byte(`{"text":"four"}`), []byte(`{"text":"for"}`), []byte(`{"text":"for"}`), Differs, "words", NeedsNoise},
		{"a choice that noise flips too", "r.json", []byte(`{"text":"four"}`), []byte(`{"text":"for"}`), []byte(`{"text":"fore"}`), Unproven, "rounding noise alone", NeedsNoise},
		{"another whole number", "r.json", []byte(`{"id":7}`), []byte(`{"id":8}`), []byte(`{"id":8}`), Differs, "words", NeedsNoise},
		{"chaos proves nothing", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, 5), npy(4, 3, 2, 1), Unproven, "from rounding noise alone", NeedsNoise},
		{"numpy", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, 4.0001), npy(1, 2, 3, 4.0002), Same, "", NeedsNoise},
		{"a value turned into nothing", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, float32(nan())), npy(1, 2, 3, 4), Unproven, "from rounding noise alone", NeedsNoise},
		{"text table", "r.csv", []byte("a,b\nx1,0.25\n"), []byte("a,b\nx1,0.75\n"), []byte("a,b\nx1,0.75\n"), Differs, "off", NeedsNoise},
		{"small numbers in a log beside a large one", "r.txt", []byte("loss: 0.30\naccuracy: 98.52\n"), []byte("loss: 0.31\naccuracy: 98.52\n"), []byte("loss: 0.3101\naccuracy: 98.61\n"), Differs, "loss: is off", NeedsNoise},
		{"picture", "r.png", gray(200, 90), gray(200, 91), gray(200, 92), Same, "", NeedsNoise},
		{"another picture", "r.png", gray(200, 90), gray(200, 99), gray(200, 100), Differs, "the image is off", NeedsNoise},
		// An area moves with the shape it measures; an id does not.
		{"a count beside its mask", "r.csv", []byte("id,area\n1,76034\n2,4332\n"), []byte("id,area\n1,76033\n2,4333\n"), []byte("id,area\n1,76035\n2,4333\n"), Same, "", NeedsNoise},
		{"another id in a table", "r.csv", []byte("id,area\n1,76034\n"), []byte("id,area\n3,76034\n"), []byte("id,area\n3,76035\n"), Differs, "column 1 (id) is off", NeedsNoise},
		{"unknown bytes", "r.bin", []byte{0, 1}, []byte{0, 2}, []byte{0, 2}, Unproven, "not a kind of file", Unproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, why, err := Compare(files(tc.file, tc.ref), files(tc.file, tc.got), slices.Repeat([]Files{files(tc.file, tc.noise)}, NoiseRuns)...)
			if err != nil || got != tc.verdict || !strings.Contains(why, tc.why) {
				t.Errorf("Compare = %v, %q, %v; want %v, %q", got, why, err, tc.verdict, tc.why)
			}
			if got, why, err := Compare(files(tc.file, tc.ref), files(tc.file, tc.got)); err != nil || got != tc.withoutNoise {
				t.Errorf("Compare without noise = %v, %q, %v; want %v", got, why, err, tc.withoutNoise)
			}
		})
	}
	if v, _, _ := Compare(nil, files("a", nil)); v != Unproven {
		t.Errorf("no reference = %v", v)
	}
	if v, why, _ := Compare(files("a", nil), files("b", nil)); v != Differs || !strings.Contains(why, "a is missing, b is extra") {
		t.Errorf("other files = %v, %q", v, why)
	}
}

// One noise run can move a single number by next to nothing, which says little
// of a right answer. More are asked for until together they settle it.
func TestCompareAsksForMoreNoise(t *testing.T) {
	number := func(v float64) Files { return files("r.json", fmt.Appendf(nil, `{"loss":%v}`, v)) }
	noise := []Files{number(0.50101), number(0.5004), number(0.5021), number(0.5002), number(0.5017)}
	for name, tc := range map[string]struct {
		got  float64
		runs int
		want Verdict
	}{
		"right, once three runs moved it enough": {0.501, 3, Same},
		"right, before that":                     {0.501, 2, NeedsNoise},
		"wrong, while noise could still show it": {0.509, 4, NeedsNoise},
		"wrong, whatever noise did":              {0.509, 5, Differs},
		"wrong by more than any noise explains":  {0.52, 1, Differs},
	} {
		// The noise is around the answer it was run beside.
		runs := []Files{}
		for i := range tc.runs {
			b, _, _ := read(noise[i]["r.json"])
			c, _ := parseJSON(b)
			runs = append(runs, number(c.values["loss"][0]-0.501+tc.got))
		}
		if got, why, err := Compare(number(0.5), number(tc.got), runs...); err != nil || got != tc.want {
			t.Errorf("%s = %v, %q, %v; want %v", name, got, why, err, tc.want)
		}
	}
}

// Which noise run came first must not decide: one that moves the answer by far
// too much is judged with the others.
func TestCompareIgnoresTheOrderOfNoise(t *testing.T) {
	number := func(v float64) Files { return files("r.json", fmt.Appendf(nil, `{"loss":%v}`, v)) }
	noise := []Files{number(0.5085), number(0.5003), number(0.5002), number(0.5001)}
	for i := range noise {
		runs := append(slices.Clone(noise[i:]), noise[:i]...)
		if got, why, err := Compare(number(0.5), number(0.5004), runs...); err != nil || got != Same {
			t.Errorf("starting with run %d = %v, %q, %v", i, got, why, err)
		}
		if got, _, _ := Compare(number(0.5), number(0.5004), runs[:1]...); got != NeedsNoise {
			t.Errorf("after run %d alone = %v", i, got)
		}
	}
}

// Noise flips a few pixels somewhere in a set of masks, rarely in the same
// one twice. The whole set says how many are too many.
func TestCompareMasks(t *testing.T) {
	set := func(flips ...int) Files {
		out := Files{}
		for i, n := range flips {
			v := make([]uint8, 10000)
			for k := range v[:5000] {
				v[k] = 255
			}
			for k := range n {
				v[k] = 0
			}
			name := "masks/" + string(rune('0'+i)) + ".png"
			b := gray(v...)
			out[name] = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }
		}
		return out
	}
	for name, tc := range map[string]struct {
		got, noise Files
		want       Verdict
	}{
		"flips elsewhere":    {set(0, 2, 0, 1), set(1, 2, 0, 0), Same},
		"noise flips none":   {set(0, 1, 0, 0), set(0, 1, 0, 0), Differs},
		"one wrong mask":     {set(0, 0, 0, 40), set(9, 9, 9, 40), Differs},
		"wrong all over":     {set(9, 9, 9, 9), set(9, 9, 9, 11), Differs},
		"noise ruins a mask": {set(0, 0, 0, 1), set(0, 0, 3000, 1), Unproven},
	} {
		if got, why, err := Compare(set(0, 0, 0, 0), tc.got, slices.Repeat([]Files{tc.noise}, NoiseRuns)...); err != nil || got != tc.want {
			t.Errorf("%s = %v, %q, %v; want %v", name, got, why, err, tc.want)
		}
	}
	if got, _, _ := Compare(set(0, 0), set(0, 1)); got != NeedsNoise {
		t.Errorf("without noise = %v", got)
	}
}

// Outputs that would match whatever the GPU did show nothing.
func TestTooLittle(t *testing.T) {
	for name, tc := range map[string]struct {
		file string
		body []byte
		want bool
	}{
		"empty":             {"r.txt", nil, true},
		"done":              {"r.json", []byte(`{"done":true,"status":"ok","path":"out/results/long/name/of/a/file.wav"}`), true},
		"a round number":    {"r.json", []byte(`{"version":1.0,"steps":1000}`), true},
		"zeros":             {"r.npy", npy(0, 0, 0, 0), true},
		"a blank picture":   {"r.png", gray(make([]uint8, 100)...), true},
		"headings alone":    {"r.csv", []byte("utterance,word_error_rate,character_error_rate,seconds\n"), true},
		"a measured number": {"r.json", []byte(`{"loss":0.48213}`), false},
		"an array":          {"r.npy", npy(1, 2, 3, 4), false},
		"a sentence":        {"r.json", []byte(`{"text":"the quick brown fox jumps over the lazy dog"}`), false},
		"a picture":         {"r.png", gray(append(make([]uint8, 50), 9, 40, 80, 120, 7, 8, 1, 2, 3, 4, 5, 6, 77, 78)...), false},
	} {
		if got, err := TooLittle(files(tc.file, tc.body)); err != nil || got != tc.want {
			t.Errorf("%s: too little = %v, %v", name, got, err)
		}
	}
}

func nan() float64 { var z float64; return z / z }

func TestInstallAndReport(t *testing.T) {
	dir := t.TempDir()
	env, err := Install(dir, "xpu", Noise, "one")
	if err != nil {
		t.Fatal(err)
	}
	if env["ANYGPU"] != "check" || env["ANYGPU_JITTER"] != "1" || env["ANYGPU_FROM"] != "xpu" {
		t.Errorf("env = %v", env)
	}
	if other, err := Install(t.TempDir(), "xpu", Noise, "two"); err != nil || other["ANYGPU_NOISE_SEED"] == env["ANYGPU_NOISE_SEED"] {
		t.Errorf("two noise runs have the same noise: %v, %v", other, err)
	}
	if _, err := os.Stat(filepath.Join(env["PYTHONPATH"], "sitecustomize.py")); err != nil {
		t.Error(err)
	}
	if r, err := ReadReport(dir); err != nil || r.Loaded {
		t.Errorf("a program that never loaded the layer = %+v, %v", r, err)
	}
	write := func(name, body string) string {
		path := filepath.Join(env["ANYGPU_LOG"], name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(name, ".jsonl") {
			appendTo(t, filepath.Join(env["ANYGPU_LOG"], starts), name+"\n")
		}
		return path
	}
	write("7-1.jsonl", `{"begun":["check"],"check_skipped":{"aten::x":2}}
{"unjudged":{"a":"aten::soon"}}
{"unjudged":{"b":"aten::never"}}
{"judged":"a"}
{"used":"aten::x"}
{"used":"aten::y"}
{"used":"aten::randn"}
{"refused":"compiled NVIDIA kernels"}
{"checked":{"aten::y":1}}
{"mismatch":{"op":"aten.x","what":"error 1"}}
{"checked":{"aten::y":2},"blank":{"aten::eq":1}}
{"unseen":"python -I x.py"}
{"random":1}
`)
	write("7-2.jsonl", `{"begun":["check"],"refused":"compiled NVIDIA kernels"}
{"used":"aten::y"}
{"checked":{"aten::y":1,"aten::z":1},"blank":{"aten::eq":3}}
`)
	want := Report{Loaded: true, Refused: []string{"compiled NVIDIA kernels"}, Mismatch: []string{"aten.x: error 1"}, Checked: 5, Random: 1, Unchecked: []string{NotSeen("python -I x.py"), "never", "x"}, Blank: []string{"eq"}, Skipped: 2, Kinds: 3, Never: []string{"randn", "x"}}
	if r, err := ReadReport(dir); err != nil || !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, %v; want %+v", r, err, want)
	}
	// A disk that filled up in the middle of a line, or before the first, and a
	// file whose beginning is gone.
	for name, body := range map[string]string{"8-1.jsonl": "{\"begun\":[]}\n{\"checked\":{\"aten::y\":1}}\n{\"mismatch\":{\"op\":\"at", "8-2.jsonl": "{\"checked\":{\"aten::y\":1}}\n", "9.cut": ""} {
		cut := write(name, body)
		if r, err := ReadReport(dir); !errors.Is(err, ErrCut) || len(r.Mismatch) != 1 || r.Checked < 5 {
			t.Errorf("%s = %+v, %v; want ErrCut and all it did say", name, r, err)
		}
		if err := os.Remove(cut); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(name, ".jsonl") {
			// The program took away what a process said.
			if r, err := ReadReport(dir); !errors.Is(err, ErrCut) {
				t.Errorf("without %s = %+v, %v; want ErrCut", name, r, err)
			}
			if err := os.WriteFile(filepath.Join(env["ANYGPU_LOG"], starts), []byte("7-1.jsonl\n7-2.jsonl\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.RemoveAll(env["ANYGPU_LOG"]); err != nil {
		t.Fatal(err)
	}
	if r, err := ReadReport(dir); !errors.Is(err, ErrCut) {
		t.Errorf("without any report = %+v, %v; want ErrCut", r, err)
	}
}

func appendTo(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err == nil {
		_, err = f.WriteString(line)
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		t.Fatal(err)
	}
}

// A Python the layer can't get into is noticed in a job's command and in the
// scripts it names. Others are none of its business.
func TestUnseen(t *testing.T) {
	dir := t.TempDir()
	for command, want := range map[string]bool{
		"python train.py":                                false,
		"python -u -W ignore -m train -E":                false,
		"/env/bin/python3.12 -uE train.py":               true,
		"python -X dev -I train.py":                      true,
		"python -S -c pass":                              true,
		"cpython -E":                                     false,
		"cd x && python -c 'print(1)' && python3 -I t":   true,
		"env -i python train.py":                         true,
		"env -u PYTHONPATH python train.py":              true,
		"env LANG=C python train.py":                     false,
		"PYTHONPATH=/x python train.py":                  true,
		"export PYTHONPATH=$PYTHONPATH:.; python x":      false,
		"export PYTHONPATH=\"/x:$PYTHONPATH\"; python x": false,
		"unset PYTHONPATH":                               true,
	} {
		if got := Unseen([]string{"sh", "-c", command}, dir); (got != "") != want {
			t.Errorf("%s = %q, want %v", command, got, want)
		}
		if err := os.WriteFile(filepath.Join(dir, "run.sh"), []byte("set -e\n"+command+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := Unseen([]string{"bash", "run.sh"}, dir); (got != "") != want {
			t.Errorf("a script with %s = %q, want %v", command, got, want)
		}
	}
}

// elsewhere is a GPU that isn't this computer's: nothing is rebuilt for the one
// it was written for.
func elsewhere() string {
	if _, err := exec.LookPath("nvidia-smi"); err == nil {
		return "metal"
	}
	return "cuda"
}

// The layer calls an ordinary operation right on this machine's GPU, and a
// wrong one wrong, in each number format and in every way one once passed. It
// needs a GPU and a Python with PyTorch:
// ANYGPU_PYTHON=.../bin/python go test -run Operations ./v7/anygpu
func TestOperations(t *testing.T) {
	python := os.Getenv("ANYGPU_PYTHON")
	if python == "" {
		t.Skip("ANYGPU_PYTHON names no Python with PyTorch")
	}
	type finding struct{ Op, What, Inputs any }
	run := func(t *testing.T, mode Mode, fault string, args ...string) (Report, []finding) {
		t.Parallel()
		dir := t.TempDir()
		env, err := Install(dir, elsewhere(), mode, "one")
		if err != nil {
			t.Fatal(err)
		}
		c := exec.Command(python, args...)
		c.Env = append(os.Environ(), "ANYGPU_FAULT="+fault)
		for k, v := range env {
			c.Env = append(c.Env, k+"="+v)
		}
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		report, err := ReadReport(dir)
		if err != nil {
			t.Fatal(err)
		}
		var found []finding
		names, _ := filepath.Glob(filepath.Join(env["ANYGPU_LOG"], "*.jsonl"))
		for _, name := range names {
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			for line := range bytes.Lines(b) {
				var r struct{ Mismatch *finding }
				if err := json.Unmarshal(line, &r); err != nil {
					t.Fatal(err)
				}
				if r.Mismatch != nil {
					found = append(found, *r.Mismatch)
				}
			}
		}
		return report, found
	}
	for _, fault := range []string{"", "softmax=0.01", "softmax=-0.01", "mean=0.01", "linear=0.01", "silu=0.01", "softmax=0.0001"} {
		t.Run(fault, func(t *testing.T) {
			report, found := run(t, Check, fault, "testdata/operations.py")
			if report.Checked < 100 {
				t.Fatalf("only %d operations were checked", report.Checked)
			}
			if fault == "" {
				if len(found) != 0 {
					t.Errorf("right operations were called wrong: %v", found)
				}
				for _, op := range report.Unchecked { // sparse tables, and gradients of 1e-37
					if op != "_to_copy" && op != "_softmax_backward_data" && !strings.Contains(op, "attention") {
						t.Errorf("nothing could judge %s", op)
					}
				}
				return
			}
			name, _, _ := strings.Cut(fault, "=")
			inputs := []string{"float32", "torch.float16", "bfloat16"}
			if fault == "softmax=0.0001" { // over a long list, where the CPU itself loses a hundred times what a GPU does
				inputs = []string{"32000), 'torch.float32"}
			}
			for _, form := range inputs {
				if !slices.ContainsFunc(found, func(m finding) bool {
					return strings.Contains(fmt.Sprint(m.Op), name) && strings.Contains(fmt.Sprint(m.Inputs), form)
				}) {
					t.Errorf("a wrong %s in %s passed", name, form)
				}
			}
		})
	}
	for _, form := range []string{"float32", "bfloat16"} {
		t.Run("training "+form, func(t *testing.T) {
			if report, found := run(t, Check, "", "testdata/training.py", form); report.Checked < 500 || len(found)+len(report.Unchecked) != 0 {
				t.Errorf("checked %d, not %v; right operations were called wrong: %v", report.Checked, report.Unchecked, found)
			}
		})
	}
	t.Run("whatever ends a process", func(t *testing.T) {
		report, found := run(t, Check, "", "testdata/child.py")
		slices.SortFunc(found, func(a, b finding) int { return strings.Compare(fmt.Sprint(a.Op), fmt.Sprint(b.Op)) })
		if len(found) != 2 || !strings.Contains(fmt.Sprint(found[0].Op), "mul") || !strings.Contains(fmt.Sprint(found[1].Op), "tanh") {
			t.Errorf("found %v, want the wrong answer of the child that was killed and of the program that started itself again", found)
		}
		if !slices.ContainsFunc(report.Unchecked, func(op string) bool { return strings.Contains(op, "lstsq") }) {
			t.Errorf("unjudged = %v, want the pool's lstsq", report.Unchecked)
		}
	})
	// Errors of every size in every operation, beside large numbers, zeros and
	// terms that cancel: none may count as checked.
	const parts = 30
	for part := range parts {
		t.Run(fmt.Sprintf("sweep %d", part), func(t *testing.T) {
			run(t, Check, "", "testdata/sweep.py", strconv.Itoa(part), strconv.Itoa(parts))
		})
	}
	// The number format lost most of these, so a wrong one looks no different.
	t.Run("a gradient too small to judge", func(t *testing.T) { run(t, Check, "", "testdata/lost.py") })
	t.Run("noise", func(t *testing.T) {
		if _, found := run(t, Noise, "", "testdata/noise.py"); len(found) != 0 {
			t.Errorf("right operations were called wrong: %v", found)
		}
	})
	names, err := exec.Command(python, "testdata/wrong.py").Output()
	if err != nil {
		t.Fatal(err)
	}
	for name := range strings.Lines(string(names)) {
		t.Run(name, func(t *testing.T) {
			if _, found := run(t, Check, "", "testdata/wrong.py", strings.TrimSpace(name)); len(found) == 0 {
				t.Error("it passed")
			}
		})
	}
}

// An ordinary run checks its first operations too: a wrong one stops the
// program, a right one changes nothing.
func TestRunStopsAtAWrongOperation(t *testing.T) {
	python := os.Getenv("ANYGPU_PYTHON")
	if python == "" {
		t.Skip("ANYGPU_PYTHON names no Python with PyTorch")
	}
	for fault, want := range map[string]string{"": "", "log_softmax=0.05": "log_softmax", "sqrt=0.05": "sqrt"} {
		dir := t.TempDir()
		env, err := Install(dir, elsewhere(), Run, "one")
		if err != nil {
			t.Fatal(err)
		}
		// log_softmax runs at once, sqrt only after thousands of others.
		c := exec.Command(python, "-c", `import torch
x = torch.ones(300).cuda().log_softmax(0)
for _ in range(3000): x = x + 1
x.abs().sqrt().sum().item()`)
		c.Env = append(os.Environ(), "ANYGPU_FAULT="+fault)
		for k, v := range env {
			c.Env = append(c.Env, k+"="+v)
		}
		out, err := c.CombinedOutput()
		r, readErr := ReadReport(dir)
		if readErr != nil || r.Checked < 1 || (err != nil) != (want != "") || !strings.Contains(strings.Join(r.Refused, ""), want) {
			t.Errorf("%q: %v, %+v, %v: %s", fault, err, r, readErr, out)
		}
	}
}

// A run goes on looking at drawn operations, so an error that only later data
// brings out stops it too.
func TestRunNoticesALaterError(t *testing.T) {
	python := os.Getenv("ANYGPU_PYTHON")
	if python == "" {
		t.Skip("ANYGPU_PYTHON names no Python with PyTorch")
	}
	broken, err := exec.Command(python, "testdata/later.py", "broken").Output()
	if err != nil {
		t.Fatal(err)
	}
	for how, op := range map[string]string{"right": "", "wrong": "tanh", "real": "layer_norm"} {
		wrong := op != "" && (how != "real" || strings.TrimSpace(string(broken)) == "True")
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			env, err := Install(dir, elsewhere(), Run, "one")
			if err != nil {
				t.Fatal(err)
			}
			c := exec.Command(python, "testdata/later.py", how)
			c.Env = os.Environ()
			for k, v := range env {
				c.Env = append(c.Env, k+"="+v)
			}
			out, err := c.CombinedOutput()
			r, readErr := ReadReport(dir)
			if readErr != nil || (err != nil) != wrong || (len(r.Refused) > 0) != wrong || wrong && !strings.Contains(r.Refused[0], op) {
				t.Errorf("%v, %+v, %v: %s", err, r, readErr, out)
			}
		})
	}
}

// A check never breaks a right program, whatever its threads, shapes and
// memory, and a wrong answer ends one whatever its threads and handlers do.
func TestChecksInEveryKindOfProgram(t *testing.T) {
	python := os.Getenv("ANYGPU_PYTHON")
	if python == "" {
		t.Skip("ANYGPU_PYTHON names no Python with PyTorch")
	}
	for how, wrong := range map[string]bool{"spread": false, "threads": false, "views": false, "room": false, "cpu": false, "rare": false, "lists": false, "stopped": false, "caught": true, "thread": true} {
		t.Run(how, func(t *testing.T) {
			dir := t.TempDir()
			env, err := Install(dir, elsewhere(), Run, "one")
			if err != nil {
				t.Fatal(err)
			}
			if how == "room" { // holds little, but the rest of its job nearly all
				if err := os.WriteFile(filepath.Join(Reports(dir), RoomFile), []byte("8000000000 7000000000"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			c := exec.Command(python, "testdata/life.py", how)
			c.Env = os.Environ()
			for k, v := range env {
				c.Env = append(c.Env, k+"="+v)
			}
			out, err := c.CombinedOutput()
			r, readErr := ReadReport(dir)
			if readErr != nil || (err != nil) != wrong || (len(r.Mismatch) > 0) != wrong || strings.Contains(string(out), "ended") == wrong {
				t.Errorf("%v, %+v, %v: %s", err, r, readErr, out)
			}
		})
	}
}

// A program may set its own PYTHONPATH or start children with a fresh
// environment. The layer must still load in them, or they would not see the
// GPU the program was written for.
func TestLayerReachesChildren(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	env, err := Install(t.TempDir(), "xpu", Check, "one")
	if err != nil {
		t.Fatal(err)
	}
	child := `import os, sys; print("sitecustomize" in sys.modules and hasattr(sys.modules["sitecustomize"], "_Hook"), os.environ.get("ANYGPU_FROM"), os.environ["PYTHONPATH"].endswith("/own"))`
	c := exec.Command(python, "-c", `import os, subprocess, sys
os.environ["PYTHONPATH"] = "/own"
for env in (None, {"PYTHONPATH": "/own"}, dict(os.environ)):
    subprocess.run([sys.executable, "-c", sys.argv[1]], env=env, check=True)`, child)
	c.Env = os.Environ()
	for k, v := range env {
		c.Env = append(c.Env, k+"="+v)
	}
	out, err := c.CombinedOutput()
	if want := strings.Repeat("True xpu True\n", 3); err != nil || string(out) != want {
		t.Errorf("children = %q, %v; want %q", out, err, want)
	}
}

// Work that the layer can't see, or that a process could not write down, must
// show in the report. It needs no GPU and no PyTorch.
func TestReportSaysWhatWasNotSeen(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	const start = `import glob, multiprocessing, os, resource, subprocess, sys
import anygpu_torch as layer
def fill():
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    try:
        while True: os.open(os.devnull, os.O_RDONLY)
    except OSError: pass
layer.tell(used="aten::add")
`
	for name, tc := range map[string]struct {
		program string
		unseen  bool
		cut     bool
		fails   bool
		refused string
	}{
		"an ordinary child":          {program: `subprocess.run([sys.executable, "-c", "pass"], check=True)`},
		"a child with -I":            {program: `subprocess.run([sys.executable, "-I", "-c", "pass"], check=True)`, unseen: true},
		"a child from a shell":       {program: `os.system(f"cd / && '{sys.executable}' -uE -c pass")`, unseen: true},
		"another program on its way": {program: `os.execve(sys.executable, [sys.executable, "-c", "pass"], {})`, unseen: true},
		"itself again":               {program: `os.execv(sys.executable, [sys.executable, "-c", "pass"])`},
		"no file handles left":       {program: `fill(); layer.tell(refused="told all the same")`, refused: "told all the same"},
		"none for the layer either": {program: `os.closerange(3, 64); fill()
if not os.fork(): layer.begun = None; layer.tell(refused="lost")
sys.exit(os.waitstatus_to_exitcode(os.wait()[1]) != 1)`, cut: true},
		"a report taken away": {program: `for f in glob.glob(layer.LOG + "/*.jsonl"): os.remove(f)`, cut: true},
		"and the next line":   {program: `for f in glob.glob(layer.LOG + "/*.jsonl"): os.remove(f)` + "\nlayer.tell(refused='x')", cut: true, fails: true},
		"all of them":         {program: `import shutil; shutil.rmtree(layer.LOG)`, cut: true},
		// How multiprocessing starts a child, after the program changed its environment.
		"a child of multiprocessing": {program: `del os.environ["PYTHONPATH"]; from multiprocessing import util, resource_tracker
code = "import sys; sys.exit('anygpu_torch' in sys.modules or not hasattr(sys.modules.get('sitecustomize'), '_popen'))"
sys.exit(os.waitstatus_to_exitcode(os.waitpid(util.spawnv_passfds(os.fsencode(sys.executable), [sys.executable, "-c", code], []), 0)[1]))`},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			env, err := Install(dir, "cuda", Check, "one")
			if err != nil {
				t.Fatal(err)
			}
			c := exec.Command(python, "-c", start+tc.program)
			c.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
			for k, v := range env {
				c.Env = append(c.Env, k+"="+v)
			}
			out, err := c.CombinedOutput()
			if (err != nil) != tc.fails {
				t.Errorf("%v: %s", err, out)
			}
			r, err := ReadReport(dir)
			if errors.Is(err, ErrCut) != tc.cut || !tc.cut && err != nil {
				t.Errorf("cut = %v, want %v", err, tc.cut)
			}
			if unseen := strings.Contains(strings.Join(r.Unchecked, ""), "without the check"); unseen != tc.unseen {
				t.Errorf("unchecked = %v", r.Unchecked)
			}
			if tc.refused != "" && !slices.Contains(r.Refused, tc.refused) {
				t.Errorf("refused = %v, want %q", r.Refused, tc.refused)
			}
		})
	}
}
