//go:build linux

package worker

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	run "mycelium/v7/runtime"
)

func TestRemoveAttemptTreeHandlesVolatileOverlayWorkdir(t *testing.T) {
	root := filepath.Join(t.TempDir(), "attempt")
	work := filepath.Join(root, ".myce-volatile", "scratch", "work", "incompat", "volatile")
	if err := os.MkdirAll(work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "upper-file"), []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, ".myce-volatile", "scratch", "work", "incompat"), 0); err != nil {
		t.Fatal(err)
	}
	if err := removeAttemptTree(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("stale attempt remains: %v", err)
	}
}

func TestTranslatedReportSurvivesCommand(t *testing.T) {
	if _, err := exec.LookPath("bwrap"); err != nil {
		t.Skip("needs bubblewrap")
	}
	a := &attempt{dirs: attemptDirs(t.TempDir(), "translated-1")}
	a.launch.Variant.Form = &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}
	a.launch.Trial = contract.TrialCheck
	install, err := installForm(&a.launch, a.dirs)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"PATH": "/bin:/usr/bin"}
	install(env)
	var status contract.EnvironmentView
	p, err := run.New(run.Config{}).Start(t.Context(), contract.ProcessSpec{
		Ref: contract.AttemptRef{Job: "translated", Attempt: 1}, Dirs: a.dirs, Env: env, Cores: 1, Isolation: "sandboxed",
		Command:           []string{"/bin/sh", "-ec", `echo '{"checked":3,"random_ops":2}' > "$ANYGPU_LOG/1.json"`},
		PreserveScratch:   workerUsesScratch(&a.launch),
		EnvironmentStatus: func(v contract.EnvironmentView) { status = v },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Kill()
	if e := <-p.Done(); e.Code != 0 {
		t.Fatalf("report command: %+v", e)
	}
	if status.Method != "overlayfs_volatile" || status.Reason == "" {
		t.Fatalf("temporary status %+v", status)
	}
	result := contract.AttemptResult{Success: true, Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{"answer": {}}}
	(&worker{}).formResult(a, &result)
	if !result.Success || len(result.Outputs) != 1 || result.Form == nil || result.Form.Checked != 3 || !result.Form.Random {
		t.Fatalf("lost report after exit: %+v", result)
	}
}
