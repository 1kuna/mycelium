// Package anygpu runs a PyTorch program written for one maker's GPU on the
// GPU a machine has. The program is not edited: a layer loaded with Python
// gives it the GPU it expects and sends the work to the real one. What can't
// be translated is refused with a reason, and Compare decides whether a
// translated run gave the known-good answer.
package anygpu

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

//go:embed shim/*.py
var shim embed.FS

// Rebuild names the rules by which package env rebuilds an environment for
// another GPU. Change it with them: what they refused may work now.
const Rebuild = "retarget-v3"

// Version identifies the translation, environment and program both. A proof
// or a refusal belongs to it.
var Version = sync.OnceValue(func() string {
	h := sha256.New()
	h.Write([]byte(Rebuild))
	files, _ := shim.ReadDir("shim")
	for _, f := range files {
		b, _ := shim.ReadFile("shim/" + f.Name())
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
})

// Mode says how one run treats the program.
type Mode string

const (
	Run   Mode = "run"   // translate only
	Check Mode = "check" // also redo the first of each operation on the CPU
	Noise Mode = "noise" // Check, with rounding-sized noise, to see how far the answer moves by itself
)

// Install writes the layer under dir and returns the variables that load it
// into every Python process of a job written for from ("cuda", "xpu" or "metal").
// run names the job: noise runs of different names get different noise.
func Install(dir, from string, mode Mode, run string) (map[string]string, error) {
	code, reports := filepath.Join(dir, "shim"), filepath.Join(dir, "reports")
	for _, d := range []string{code, reports} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	files, err := shim.ReadDir("shim")
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		b, err := shim.ReadFile("shim/" + f.Name())
		if err == nil {
			err = os.WriteFile(filepath.Join(code, f.Name()), b, 0o644)
		}
		if err != nil {
			return nil, err
		}
	}
	env := map[string]string{"ANYGPU": string(Run), "ANYGPU_FROM": from, "ANYGPU_LOG": reports, "PYTHONPATH": code}
	if mode == Check || mode == Noise {
		env["ANYGPU"] = string(Check)
	}
	if mode == Noise {
		h := fnv.New32a()
		h.Write([]byte(run))
		env["ANYGPU_JITTER"], env["ANYGPU_NOISE_SEED"] = "1", strconv.FormatUint(uint64(h.Sum32()), 10)
	}
	return env, nil
}

// Report is what the layer saw across a job's processes.
type Report struct {
	Loaded   bool     `json:"loaded"`             // the layer ran in at least one process that used PyTorch
	Refused  []string `json:"refused,omitempty"`  // what has no equivalent on this GPU
	Mismatch []string `json:"mismatch,omitempty"` // operations that disagreed with the CPU
	Checked  int      `json:"checked,omitempty"`
	Random   int      `json:"random,omitempty"` // random draws, which differ between makers
	// Unchecked are operations nothing could judge, at least once.
	Unchecked []string `json:"unchecked,omitempty"`
	// Blank are operations that agreed, but gave the same number all over.
	Blank []string `json:"blank,omitempty"`
}

// ReadReport collects the reports under the directory given to Install. One
// that was cut off, or whose process could not finish it, is an error: it may
// have held a wrong answer.
func ReadReport(dir string) (Report, error) {
	var out Report
	names, err := filepath.Glob(filepath.Join(dir, "reports", "*.json"))
	if err != nil {
		return out, err
	}
	if cut, _ := filepath.Glob(filepath.Join(dir, "reports", "*.part")); len(cut) > 0 {
		return out, errors.New("translation report: a process could not finish writing it")
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			return out, err
		}
		var r struct {
			Refused  []string `json:"refused"`
			Checked  int      `json:"checked"`
			Random   int      `json:"random_ops"`
			Mismatch []struct{ Op, What string }
			Skipped  map[string]int `json:"check_skipped"`
			Blank    map[string]int `json:"blank"`
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return out, fmt.Errorf("translation report: %w", err)
		}
		out.Loaded = true
		out.Checked, out.Random = out.Checked+r.Checked, out.Random+r.Random
		for _, why := range r.Refused {
			if !slices.Contains(out.Refused, why) {
				out.Refused = append(out.Refused, why)
			}
		}
		for _, m := range r.Mismatch {
			out.Mismatch = append(out.Mismatch, m.Op+": "+m.What)
		}
		for op := range r.Skipped {
			out.Unchecked = append(out.Unchecked, strings.TrimPrefix(op, "aten::"))
		}
		for op := range r.Blank {
			out.Blank = append(out.Blank, strings.TrimPrefix(op, "aten::"))
		}
	}
	slices.Sort(out.Unchecked)
	slices.Sort(out.Blank)
	out.Unchecked, out.Blank = slices.Compact(out.Unchecked), slices.Compact(out.Blank)
	return out, nil
}
