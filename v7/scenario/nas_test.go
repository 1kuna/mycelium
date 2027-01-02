package scenario

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/cli"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func TestNASInputPlacement(t *testing.T) {
	t.Parallel()
	submission := func() contract.Spec {
		s := command("read-input")
		ref := refOf("sample")
		s.SharedInputs = map[string]contract.SharedInput{
			"one": {NAS: "sample.bin", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes},
		}
		return s
	}
	reportNoNAS := func(m *machine) {
		inv := m.k.inventory(m.id)
		inv.NoNASRoot = true
		if _, err := m.c.Checkin(m.f.ctx, contract.Checkin{
			Machine: m.id, Session: m.session, Inventory: &inv, Sample: m.sample(),
		}); err != nil {
			m.f.t.Fatal(err)
		}
	}
	t.Run("only allowed Mac has no NAS", func(t *testing.T) {
		f := newFleet(t, macGPU, macGPU)
		reportNoNAS(f.machine("mac-a"))
		s := submission()
		s.AllowedMachines = []string{"mac-a"}
		s.Targets = []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}

		// Replay the shape through the sender's CLI and the actual HTTP API.
		jobFile := filepath.Join(t.TempDir(), "job.yaml")
		data, err := json.Marshal(s) // JSON is valid YAML.
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(jobFile, data, 0o600); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		exit := cli.Main([]string{"submit", "--queue", f.srv.URL, "--token", f.token, jobFile}, nil, &out, &stderr)
		t.Log(strings.TrimSpace(stderr.String()))
		if exit == 0 || out.Len() != 0 || !strings.Contains(stderr.String(), "NAS root configured") ||
			!strings.Contains(stderr.String(), "allow a computer with NAS access") {
			t.Fatalf("expected actionable refusal, got exit %d, stdout %q, stderr %q", exit, &out, &stderr)
		}
	})
	t.Run("only one allowed worker has NAS", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		without, with := f.machine("cpu-a"), f.machine("cpu-b")
		reportNoNAS(without)
		s := submission()
		s.AllowedMachines = []string{without.id, with.id}
		j := f.submit(s)
		f.until("it starts on an allowed machine", func() bool { return without.runs(j.ID) || with.runs(j.ID) })
		if without.starts != 0 || !with.runs(j.ID) {
			t.Fatalf("expected the NAS route, got %d starts without NAS and %d with NAS", without.starts, with.starts)
		}
	})
	t.Run("configured NAS is down then recovers", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s := submission()
		s.AllowedMachines = []string{m.id}
		root := filepath.Join(t.TempDir(), "nas")
		stager := files.NewStager(t.TempDir(), root, nil, files.NewSweeper(0))
		launch := contract.Launch{SharedInputs: s.SharedInputs}
		_, err := stager.Stage(t.Context(), launch, t.TempDir())
		cause, ok := files.CauseOf(err)
		if !ok || cause.Class != "storage_unavailable" {
			t.Fatalf("unreachable NAS returned %v", err)
		}
		m.refuse = &cause
		j := f.submit(s)
		f.until("it waits to retry", func() bool { return f.reason(j.ID) == "retrying" })
		if got := f.job(j.ID); got.State != contract.StateQueued || got.Starts != 0 {
			t.Fatalf("state = %s, starts = %d", got.State, got.Starts)
		}
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "sample.bin"), []byte("sample"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := stager.Stage(t.Context(), launch, t.TempDir()); err != nil {
			t.Fatalf("restored NAS could not stage: %v", err)
		}
		m.refuse = nil
		f.clock.Advance(contract.EnvironmentRetryDelay)
		m.checkin()
		f.until("it starts after the NAS recovers", m.runsAny(j.ID))
	})
}
