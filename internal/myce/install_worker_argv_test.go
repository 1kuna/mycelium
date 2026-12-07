package myce

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallMigratesLegacyWorkerArgvSettings(t *testing.T) {
	f := newInstallMatrixFixture(t, "linux", "worker", 2)
	c := f.c
	detected := c.Detection
	legacyArgs := append([]string{}, c.Args()...)
	legacyArgs = append(legacyArgs,
		"--reserve-cpu-cores", "2",
		"--cpu-budget-cores", "8",
		"--reserve-memory-gb", "1.5",
		"--memory-gb", "7",
		"--memory-mode", "unified",
		"--reserve-host-memory-gb", "4",
		"--host-memory-budget-gb", "24",
		"--host-memory-budget-measured",
		"--memory-ceiling-slack-gb", "2",
		"--require-memory-ceilings",
		"--model-listen", "127.0.0.1:8000",
		"--model-advertise", "https://model.invalid",
		"--daily-use",
		"--laptop",
		"--desktop=false",
	)
	quoted := []string{unitQuote(c.Binary)}
	for _, arg := range legacyArgs {
		quoted = append(quoted, unitQuote(arg))
	}
	body := "[Service]\nExecStart=\nExecStart=:" + strings.Join(quoted, " ") + "\n"
	if err := os.WriteFile(c.Service, []byte(body), f.modes[c.Service]); err != nil {
		t.Fatal(err)
	}
	f.files[c.Service] = []byte(body)
	f.cached[filepath.Base(c.Service)] = []byte(body)
	f.manager.cached[filepath.Base(c.Service)] = []byte(body)

	if _, err := previewInstall(context.Background(), c, f.source, "synthetic-fixture", f.manager.run); err != nil {
		t.Fatalf("legacy worker dry run refused: %v", err)
	}
	if err := Install(context.Background(), c, f.source, "synthetic-fixture", f.manager.run); err != nil {
		t.Fatal(err)
	}

	saved, err := ReadServiceConfig(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	if saved.CPUReserveCores != 2 || saved.CPUBudgetCores != 8 || saved.Detection.ReserveGB != 1.5 || saved.ReserveHostMemoryGB != 4 || !saved.DailyUse || !saved.Laptop || saved.Desktop {
		t.Fatalf("live argv settings were not migrated: %+v", saved)
	}
	if saved.Detection.MemoryGB != detected.MemoryGB || saved.Detection.MemoryMode != detected.MemoryMode {
		t.Fatalf("a retired fixed GPU memory setting replaced detection: saved %+v, detected %+v", saved.Detection, detected)
	}
	if saved.HostMemoryBudgetGB != 0 || saved.HostMemoryBudgetMeasured || saved.MemoryCeilingSlackGB != 0 || saved.RequireMemoryCeilings {
		t.Fatalf("retired memory ceilings survived migration: %+v", saved)
	}
	generated, err := os.ReadFile(c.Service)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(generated), "model-listen") || strings.Contains(string(generated), "model-advertise") {
		t.Fatal("retired model endpoint flags survived the generated worker unit")
	}
	var raw map[string]any
	data, err := os.ReadFile(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &raw); err != nil || raw["model_listen"] != nil || raw["model_advertise"] != nil {
		t.Fatal("retired model endpoint settings were saved")
	}
}
