// Package anygpu runs a PyTorch program written for one maker's GPU on the
// GPU a machine has. The program is not edited: a layer loaded with Python
// gives it the GPU it expects and sends the work to the real one. What can't
// be translated is refused with a reason, and Compare decides whether a
// translated run gave the known-good answer.
package anygpu

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/fnv"
	"maps"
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
	code, reports := filepath.Join(dir, "shim"), Reports(dir)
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

// RoomFile, in Reports, holds two numbers of bytes: the memory a job was
// granted, and what it holds now. A check takes only a share of the rest.
const RoomFile = "room"

// Reports is where the layer installed in dir writes.
func Reports(dir string) string { return filepath.Join(dir, "reports") }

// Report is what the layer saw across a job's processes.
type Report struct {
	Loaded   bool     `json:"loaded"`             // the layer ran in at least one process that used PyTorch
	Refused  []string `json:"refused,omitempty"`  // what has no equivalent on this GPU
	Mismatch []string `json:"mismatch,omitempty"` // operations that disagreed with the CPU
	Checked  int      `json:"checked,omitempty"`
	Skipped  int      `json:"skipped,omitempty"` // calls a check was meant for that nothing could judge, or not within its share of memory and time
	Kinds    int      `json:"kinds,omitempty"`   // of operations it was seen to use
	Never    []string `json:"never,omitempty"`   // those of them no check said anything about
	Random   int      `json:"random,omitempty"`  // random draws, which differ between makers
	// Unchecked are operations nothing could judge, at least once.
	Unchecked []string `json:"unchecked,omitempty"`
	// Blank are operations that agreed, but gave the same number all over.
	Blank []string `json:"blank,omitempty"`
}

// ErrCut is a report with something missing, as when a disk filled up. The run
// shows nothing either way and has to be repeated. What it did say holds.
var ErrCut = errors.New("translation report: a process could not write all of it")

// ReadReport collects the reports under the directory given to Install. Each
// start of a process has a file and adds a line for each thing it saw, at
// once, so one that was killed is as good as one that ended.
func ReadReport(dir string) (Report, error) {
	var out Report
	names, err := filepath.Glob(filepath.Join(Reports(dir), "*.jsonl"))
	if err != nil {
		return out, err
	}
	cut, _ := filepath.Glob(filepath.Join(Reports(dir), "*.cut"))
	whole := len(cut) == 0
	used, checked := map[string]bool{}, map[string]bool{}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			return out, err
		}
		out.Loaded = true
		waits := map[string]string{} // kinds of calls none of which could be judged so far
		for line := range bytes.Lines(b) {
			var r struct {
				Refused  string
				Random   int
				Mismatch *struct{ Op, What string }
				Checked  map[string]int
				Skipped  map[string]int `json:"check_skipped"`
				Blank    map[string]int
				Unjudged map[string]string
				Judged   string
				Used     string
			}
			if json.Unmarshal(line, &r) != nil || line[len(line)-1] != '\n' {
				whole = false
				continue
			}
			out.Random += r.Random
			if r.Refused != "" && !slices.Contains(out.Refused, r.Refused) {
				out.Refused = append(out.Refused, r.Refused)
			}
			if m := r.Mismatch; m != nil {
				out.Mismatch = append(out.Mismatch, m.Op+": "+m.What)
			}
			if r.Used != "" {
				used[strings.TrimPrefix(r.Used, "aten::")] = true
			}
			for op, n := range r.Checked {
				out.Checked += n
				checked[strings.TrimPrefix(op, "aten::")] = true
			}
			for op, n := range r.Skipped {
				out.Skipped += n
				out.Unchecked = append(out.Unchecked, strings.TrimPrefix(op, "aten::"))
			}
			for op := range r.Blank {
				out.Blank = append(out.Blank, strings.TrimPrefix(op, "aten::"))
			}
			maps.Copy(waits, r.Unjudged)
			delete(waits, r.Judged)
		}
		for _, op := range waits {
			out.Unchecked = append(out.Unchecked, strings.TrimPrefix(op, "aten::"))
		}
	}
	out.Kinds = len(used)
	for op := range used {
		if !checked[op] {
			out.Never = append(out.Never, op)
		}
	}
	slices.Sort(out.Never)
	slices.Sort(out.Unchecked)
	slices.Sort(out.Blank)
	out.Unchecked, out.Blank = slices.Compact(out.Unchecked), slices.Compact(out.Blank)
	if !whole {
		return out, ErrCut
	}
	return out, nil
}
