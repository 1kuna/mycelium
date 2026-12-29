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
		refused string
	}{
		"translated":               {report: `{"checked":3,"random_ops":2}`},
		"refused but exited 0":     {report: `{"refused":["compiled NVIDIA kernels"]}`, refused: "compiled NVIDIA kernels"},
		"never reached PyTorch":    {refused: "does not go through PyTorch"},
		"a job without a new form": {plain: true},
	} {
		t.Run(name, func(t *testing.T) {
			a := &attempt{dirs: contract.AttemptDirs{Tmp: t.TempDir(), Scratch: t.TempDir()}}
			a.launch.Trial = contract.TrialCheck
			if !tc.plain {
				a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}
			}
			if tc.report != "" {
				reports := filepath.Join(formDir(a.dirs), "reports")
				if err := os.MkdirAll(reports, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(reports, "1.json"), []byte(tc.report), 0o600); err != nil {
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

func TestIncompleteFormReportDoesNotAcceptResult(t *testing.T) {
	a := &attempt{dirs: contract.AttemptDirs{Scratch: t.TempDir()}}
	a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}
	reports := filepath.Join(formDir(a.dirs), "reports")
	if err := os.MkdirAll(reports, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"1.json": `{"checked":3}`,
		"2.json": `{"refused":[`,
	} {
		if err := os.WriteFile(filepath.Join(reports, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	res := contract.AttemptResult{Success: true, Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{"answer": {}}}
	(&worker{}).formResult(a, &res)
	if res.Success || res.Outputs != nil || res.Outcome != contract.OutcomeHostFault || res.Cause == nil || res.Cause.Code == contract.CauseFormRefused {
		t.Fatalf("incomplete translation report accepted or treated as a verdict: %+v", res)
	}
}

func TestOptInTranslationUsesRunMode(t *testing.T) {
	a := &attempt{dirs: contract.AttemptDirs{Scratch: t.TempDir()}}
	a.launch.Variant.Form = &contract.Form{Kind: contract.FormCUDAOnMetal, From: "cuda"}
	install, err := installForm(&a.launch, a.dirs)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	install(env)
	if env["ANYGPU"] != "run" || env["ANYGPU_FROM"] != "cuda" {
		t.Fatalf("shim mode = %v", env)
	}
	res := contract.AttemptResult{Success: true}
	(&worker{}).formResult(a, &res)
	if res.Success || res.Outcome != contract.OutcomeJobFault {
		t.Fatalf("an untranslated result was not refused: %+v", res)
	}
}

func TestOptInReportsAcrossProcesses(t *testing.T) {
	a := &attempt{dirs: contract.AttemptDirs{Scratch: t.TempDir()}}
	a.launch.Variant.Form = &contract.Form{Kind: contract.FormCUDAOnMetal, From: "cuda"}
	install, err := installForm(&a.launch, a.dirs)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	install(env)
	for name, body := range map[string]string{
		"1.json": "{}",
		"2.json": `{"refused":["compiled NVIDIA kernels"]}`,
	} {
		if err := os.WriteFile(filepath.Join(env["ANYGPU_LOG"], name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	result := contract.AttemptResult{Success: true, Outcome: contract.OutcomeAccepted}
	(&worker{}).formResult(a, &result)
	if result.Success || result.Outcome != contract.OutcomeJobFault || result.Form == nil || result.Form.Refused != "compiled NVIDIA kernels" {
		t.Fatalf("expected child refusal to reach the worker, got %+v", result)
	}
}

func TestReadReportRejectsNull(t *testing.T) {
	dir := t.TempDir()
	reports := filepath.Join(dir, "reports")
	if err := os.Mkdir(reports, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reports, "1.json"), []byte("null"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readFormReport(dir); err == nil || got.Loaded {
		t.Fatalf("null report = %+v, %v; want an error and no loaded evidence", got, err)
	}
}
