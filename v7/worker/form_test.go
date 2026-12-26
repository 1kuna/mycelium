package worker

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// A program can catch a refusal, skip the work and still exit 0, or never use
// the GPU path the form translates. Neither may be delivered.
func TestFormReportDecides(t *testing.T) {
	for name, tc := range map[string]struct {
		report  string // what the translation wrote; "" when it never loaded
		plain   bool
		refused string
		again   bool // it shows nothing, and the job runs again
		command string
		unseen  bool // the check could not see everything
	}{
		"translated":               {report: `{"checked":{"add":3},"random":1}` + "\n"},
		"refused but exited 0":     {report: `{"refused":"compiled NVIDIA kernels"}` + "\n", refused: "compiled NVIDIA kernels"},
		"cut off after an error":   {report: `{"mismatch":{"op":"aten.x","what":"error 1"}}` + "\n" + `{"checked":{"at`},
		"half a report":            {report: `{"checked":{"add":3}}` + "\n" + `{"mismatch":{"op":"at`, again: true},
		"never reached PyTorch":    {refused: "does not go through PyTorch"},
		"a job without a new form": {plain: true},
		"alone from a script":      {report: `{"checked":{"add":3},"random":1}` + "\n", command: "sh run.sh", unseen: true},
		"alone from the start":     {command: "python3 -Iu train.py", refused: "starts Python without the translation"},
	} {
		t.Run(name, func(t *testing.T) {
			a := &attempt{dirs: contract.AttemptDirs{Tmp: t.TempDir(), Scratch: t.TempDir()}}
			a.launch.Trial, a.launch.Command, a.dirs.Work = contract.TrialCheck, strings.Fields(tc.command), t.TempDir()
			if err := os.WriteFile(filepath.Join(a.dirs.Work, "run.sh"), []byte("set -e\npython prepare.py && python -E train.py\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if !tc.plain {
				a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}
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
			} else if env["ANYGPU"] != "check" || env["ANYGPU_FROM"] != "xpu" || !strings.HasSuffix(env["PYTHONPATH"], string(filepath.ListSeparator)+"/project") {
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
