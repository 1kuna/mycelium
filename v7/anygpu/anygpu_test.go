package anygpu

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/png"
	"io"
	"os"
	"path/filepath"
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

func picture(v ...uint8) []byte {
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
		{"another word", "r.json", []byte(`{"text":"four"}`), []byte(`{"text":"for"}`), []byte(`{"text":"for"}`), Differs, "words", NeedsNoise},
		{"a choice that noise flips too", "r.json", []byte(`{"text":"four"}`), []byte(`{"text":"for"}`), []byte(`{"text":"fore"}`), Unproven, "rounding noise alone", NeedsNoise},
		{"another whole number", "r.json", []byte(`{"id":7}`), []byte(`{"id":8}`), []byte(`{"id":8}`), Differs, "words", NeedsNoise},
		{"chaos proves nothing", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, 5), npy(4, 3, 2, 1), Unproven, "from rounding noise alone", NeedsNoise},
		{"numpy", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, 4.0001), npy(1, 2, 3, 4.0002), Same, "", NeedsNoise},
		{"a value turned into nothing", "r.npy", npy(1, 2, 3, 4), npy(1, 2, 3, float32(nan())), npy(1, 2, 3, 4), Unproven, "from rounding noise alone", NeedsNoise},
		{"text table", "r.csv", []byte("a,b\nx1,0.25\n"), []byte("a,b\nx1,0.75\n"), []byte("a,b\nx1,0.75\n"), Differs, "off", NeedsNoise},
		{"small numbers in a log beside a large one", "r.txt", []byte("loss: 0.30\naccuracy: 98.52\n"), []byte("loss: 0.31\naccuracy: 98.52\n"), []byte("loss: 0.3101\naccuracy: 98.61\n"), Differs, "loss: is off", NeedsNoise},
		{"picture", "r.png", picture(200, 90), picture(200, 91), picture(200, 92), Same, "", NeedsNoise},
		{"another picture", "r.png", picture(200, 90), picture(200, 99), picture(200, 100), Differs, "the image is off", NeedsNoise},
		{"unknown bytes", "r.bin", []byte{0, 1}, []byte{0, 2}, []byte{0, 2}, Unproven, "not a kind of file", Unproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, why, err := Compare(files(tc.file, tc.ref), files(tc.file, tc.got), files(tc.file, tc.noise))
			if err != nil || got != tc.verdict || !strings.Contains(why, tc.why) {
				t.Errorf("Compare = %v, %q, %v; want %v, %q", got, why, err, tc.verdict, tc.why)
			}
			if got, why, err := Compare(files(tc.file, tc.ref), files(tc.file, tc.got), nil); err != nil || got != tc.withoutNoise {
				t.Errorf("Compare without noise = %v, %q, %v; want %v", got, why, err, tc.withoutNoise)
			}
		})
	}
	if v, _, _ := Compare(nil, files("a", nil), nil); v != Unproven {
		t.Errorf("no reference = %v", v)
	}
	if v, why, _ := Compare(files("a", nil), files("b", nil), nil); v != Differs || !strings.Contains(why, "a is missing, b is extra") {
		t.Errorf("other files = %v, %q", v, why)
	}
}

func nan() float64 { var z float64; return z / z }

func TestInstallAndReport(t *testing.T) {
	dir := t.TempDir()
	env, err := Install(dir, "xpu", Noise)
	if err != nil {
		t.Fatal(err)
	}
	if env["ANYGPU"] != "check" || env["ANYGPU_JITTER"] != "1" || env["ANYGPU_FROM"] != "xpu" {
		t.Errorf("env = %v", env)
	}
	if _, err := os.Stat(filepath.Join(env["PYTHONPATH"], "sitecustomize.py")); err != nil {
		t.Error(err)
	}
	if r, err := ReadReport(dir); err != nil || r.Loaded {
		t.Errorf("a program that never loaded the layer = %+v, %v", r, err)
	}
	for name, body := range map[string]string{
		"1.json": `{"refused":["compiled NVIDIA kernels"],"checked":3,"random_ops":1,"mismatch":[{"op":"aten.x","what":"error 1"}]}`,
		"2.json": `{"refused":["compiled NVIDIA kernels"],"checked":2,"mismatch":[]}`,
	} {
		if err := os.WriteFile(filepath.Join(env["ANYGPU_LOG"], name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	r, err := ReadReport(dir)
	if err != nil || !r.Loaded || r.Checked != 5 || r.Random != 1 || len(r.Refused) != 1 || len(r.Mismatch) != 1 {
		t.Errorf("report = %+v, %v", r, err)
	}
}
