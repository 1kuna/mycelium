package worker

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
)

// A program can catch a refusal, skip the work and still exit 0, or never use
// the GPU path the form translates. Neither may be delivered.
func TestFormReportDecides(t *testing.T) {
	for name, tc := range map[string]struct {
		report  string // what the translation wrote; "" when it never loaded
		plain   bool
		mode    contract.FormMode
		refused string
		again   bool // it shows nothing, and the job runs again
		command string
		unseen  bool // the check could not see everything
	}{
		"translated":               {report: `{"checked":{"add":3},"random":1}` + "\n", mode: contract.FormChecked},
		"refused but exited 0":     {report: `{"refused":"compiled NVIDIA kernels"}` + "\n", mode: contract.FormChecked, refused: "compiled NVIDIA kernels"},
		"never reached PyTorch":    {mode: contract.FormChecked, refused: "does not go through PyTorch"},
		"wrong, and killed":        {report: `{"mismatch":{"op":"aten.tanh","what":"off by 2%"}}` + "\n", refused: "aten.tanh: off by 2%"},
		"cut off after an error":   {report: `{"mismatch":{"op":"aten.x","what":"error 1"}}` + "\n" + `{"checked":{"at`, mode: contract.FormChecked},
		"half a report":            {report: `{"checked":{"add":3}}` + "\n" + `{"mismatch":{"op":"at`, again: true},
		"half a check's report":    {report: `{"checked":{"add":3}}` + "\n" + `{"mismatch":{"op":"at`, mode: contract.FormChecked, again: true},
		"a job without a new form": {plain: true},
		"alone from a script":      {report: `{"checked":{"add":3},"random":1}` + "\n", command: "sh run.sh", unseen: true},
		"alone from the start":     {command: "python3 -Iu train.py", refused: "starts Python without the translation"},
	} {
		t.Run(name, func(t *testing.T) {
			a := &attempt{dirs: contract.AttemptDirs{Tmp: t.TempDir(), Scratch: t.TempDir()}}
			a.launch.Command, a.dirs.Work = strings.Fields(tc.command), t.TempDir()
			if err := os.WriteFile(filepath.Join(a.dirs.Work, "run.sh"), []byte("set -e\npython prepare.py && python -E train.py\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if !tc.plain {
				a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true, Mode: tc.mode}
			}
			install, err := installForm(&a.launch, a.dirs, "")
			if err != nil {
				t.Fatal(err)
			}
			env := map[string]string{"PYTHONPATH": "/project"}
			install(env)
			if tc.plain {
				if len(env) != 1 || env["PYTHONPATH"] != "/project" {
					t.Errorf("env = %v", env)
				}
			} else if env["ANYGPU"] != map[contract.FormMode]string{contract.FormChecked: "check", "": "run"}[tc.mode] || env["ANYGPU_FROM"] != "xpu" || !strings.HasSuffix(env["PYTHONPATH"], string(filepath.ListSeparator)+"/project") {
				t.Errorf("env = %v", env)
			}
			if tc.report != "" {
				for name, body := range map[string]string{"1.jsonl": `{"begun": ["check"]}` + "\n" + tc.report, "starts": "1.jsonl\n"} {
					if err := os.WriteFile(filepath.Join(env["ANYGPU_LOG"], name), []byte(body), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			// macOS deletes an ended job's temp folder with its account.
			if err := os.RemoveAll(a.dirs.Tmp); err != nil {
				t.Fatal(err)
			}
			res := contract.AttemptResult{Success: true, Outcome: contract.OutcomeAccepted, Outputs: map[string]contract.FileRef{"r.json": {}}}
			(&worker{}).formResult(a, &res)
			if tc.again {
				if res.Success || res.Outputs != nil || res.Outcome != contract.OutcomeHostFault || res.Cause == nil || res.Cause.Code != contract.CauseFormReportCut || res.Form.Refused != "" {
					t.Errorf("result = %+v, %+v", res, res.Form)
				}
				return
			}
			if tc.refused == "" {
				if !res.Success || len(res.Outputs) != 1 || (res.Form == nil) != tc.plain || !tc.plain && !res.Form.Random && res.Form.Mismatch == "" {
					t.Errorf("result = %+v", res)
				}
				if !tc.plain && slices.ContainsFunc(res.Form.Unchecked, func(op string) bool { return strings.Contains(op, "python -E") }) != tc.unseen {
					t.Errorf("unchecked = %v", res.Form.Unchecked)
				}
				return
			}
			if res.Success || res.Outputs != nil || res.Cause == nil || res.Cause.Code != contract.CauseFormRefused || !strings.Contains(res.Form.Refused, tc.refused) {
				t.Errorf("result = %+v", res)
			}
		})
	}
}

func rebuilt(l *contract.Launch) {
	l.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
	l.Expected = map[string]uint64{"ram": 8 << 30}
}

const tanhWrong = `{"checked":{"aten::mm":3}}` + "\n" + `{"mismatch":{"op":"aten.tanh","what":"off by 2%"}}` + "\n"

// A step found wrong counts however the run ends: the program may go on
// without the process that found it, be stopped for something else, be
// cancelled, or be let go of by the queue. Its last save counts for nothing.
func TestAWrongStepCountsHoweverTheRunEnds(t *testing.T) {
	stop := func(cause contract.StopCause) contract.CheckinReply {
		return contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Grace: time.Minute, Cause: cause}}}
	}
	for name, tc := range map[string]struct {
		reply   *contract.CheckinReply
		outcome contract.Outcome
	}{
		"the program goes on":    {nil, contract.OutcomeHostFault},
		"it was being paused":    {new(stop(contract.StopPreempt)), contract.OutcomeHostFault},
		"it was being cancelled": {new(stop(contract.StopCancel)), contract.OutcomeCancelled},
		"the queue let it go":    {&contract.CheckinReply{Stale: []contract.AttemptRef{ref1}}, contract.OutcomeHostFault},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, rebuilt)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			if tc.reply != nil {
				h.api.push(*tc.reply)
				h.cycle()
			}
			reports := anygpu.Reports(formDir(h.runner.spec(0).Dirs))
			if err := os.WriteFile(filepath.Join(reports, "7-1.jsonl"), []byte(tanhWrong), 0o600); err != nil {
				t.Fatal(err)
			}
			p := h.runner.proc(0)
			if tc.reply == nil {
				h.until(func() bool { _, killed, _ := p.state(); return killed > 0 }, true)
			}
			p.exit(contract.Exit{Code: 0})
			h.until(func() bool { _, ok := h.api.result(); return ok }, true)
			res, _ := h.api.result()
			if res.Success || res.Outcome != tc.outcome || res.Form == nil || !strings.Contains(res.Form.Mismatch, "aten.tanh") {
				t.Fatalf("result: %+v, %+v", res, res.Form)
			}
		})
	}
}

// Its checks learn what the job was granted and holds, from a file that is
// always whole, and the worker follows no link the job put there.
func TestChecksLearnHowMuchMemoryIsLeft(t *testing.T) {
	a := &attempt{dirs: contract.AttemptDirs{Scratch: t.TempDir()}}
	rebuilt(&a.launch)
	if _, err := installForm(&a.launch, a.dirs, ""); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(anygpu.Reports(formDir(a.dirs)), anygpu.RoomFile)
	read := func(granted, held uint64) {
		t.Helper()
		if b, err := os.ReadFile(file); err != nil || string(b) != fmt.Sprint(granted, " ", held) {
			t.Errorf("%q, %v; want %d %d", b, err, granted, held)
		}
	}
	read(8<<30, 0)
	a.launch.MemoryLimit = 2 << 30
	shareRoom(a, 5)
	read(2<<30, 5)
	outside := filepath.Join(t.TempDir(), "mine")
	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, file+".now"); err != nil {
		t.Skip(err)
	}
	shareRoom(a, 6)
	if b, _ := os.ReadFile(outside); string(b) != "keep" {
		t.Errorf("wrote through a link: %q", b)
	}
	read(2<<30, 6)
	if err := os.RemoveAll(anygpu.Reports(formDir(a.dirs))); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(outside), anygpu.Reports(formDir(a.dirs))); err != nil {
		t.Fatal(err)
	}
	shareRoom(a, 7)
	if _, err := os.Stat(filepath.Join(filepath.Dir(outside), anygpu.RoomFile)); err == nil {
		t.Error("wrote through a linked folder")
	}
}
