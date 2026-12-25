package worker

import (
	"os"
	"path/filepath"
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
		mode    contract.FormMode
		refused string
	}{
		"translated":               {report: `{"checked":3,"random_ops":2}`, mode: contract.FormChecked},
		"refused but exited 0":     {report: `{"refused":["compiled NVIDIA kernels"]}`, mode: contract.FormChecked, refused: "compiled NVIDIA kernels"},
		"never reached PyTorch":    {mode: contract.FormChecked, refused: "does not go through PyTorch"},
		"wrong, and killed":        {report: `{"checked":3,"random_ops":2,"mismatch":[{"op":"aten.tanh","what":"off by 2%"}]}`, refused: "aten.tanh: off by 2%"},
		"half a report":            {report: `{"mismatch":[{"op":"at`, mode: contract.FormChecked, refused: "can't be read"},
		"a job without a new form": {plain: true},
	} {
		t.Run(name, func(t *testing.T) {
			a := &attempt{dirs: contract.AttemptDirs{Tmp: t.TempDir(), Scratch: t.TempDir()}}
			if !tc.plain {
				a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true, Mode: tc.mode}
			}
			install, err := installForm(&a.launch, a.dirs)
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
				if err := os.WriteFile(filepath.Join(env["ANYGPU_LOG"], "1.json"), []byte(tc.report), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			// macOS deletes an ended job's temp folder with its account.
			if err := os.RemoveAll(a.dirs.Tmp); err != nil {
				t.Fatal(err)
			}
			res := contract.AttemptResult{Success: true, Outcome: contract.OutcomeAccepted, Outputs: map[string]contract.FileRef{"r.json": {}}}
			(&worker{}).formResult(a, &res)
			if tc.refused == "" {
				if !res.Success || len(res.Outputs) != 1 || (res.Form == nil) != tc.plain || !tc.plain && !res.Form.Random {
					t.Errorf("result = %+v", res)
				}
				return
			}
			if res.Success || res.Outputs != nil || res.Cause == nil || res.Cause.Code != contract.CauseFormRefused || !strings.Contains(res.Form.Refused, tc.refused) {
				t.Errorf("result = %+v", res)
			}
		})
	}
}
