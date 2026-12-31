package machine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSettingJournalSurvivesInterruptedWrite(t *testing.T) {
	dir := t.TempDir()
	recordPath := filepath.Join(dir, "record.json")
	settingPath := filepath.Join(dir, "setting")
	record := Record{Undo: map[string]string{}}
	save := func() error {
		data, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return publish(recordPath, data, 0600)
	}
	reload := func() {
		t.Helper()
		data, err := os.ReadFile(recordPath)
		if err != nil {
			t.Fatal(err)
		}
		record = Record{}
		if err := json.Unmarshal(data, &record); err != nil {
			t.Fatal(err)
		}
		record.importUndo()
	}
	readSetting := func() string {
		t.Helper()
		data, err := os.ReadFile(settingPath)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}

	const name = "displaysleep"
	const original = "12"
	if err := os.WriteFile(settingPath, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	if err := record.change(name, original, save, func() error {
		if err := os.WriteFile(settingPath, []byte("0"), 0600); err != nil {
			return err
		}
		// The interrupted write already changed the setting on disk.
		return context.Canceled
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	reload()
	if err := record.change(name, readSetting(), save, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if record.Undo[name] != original {
		t.Fatalf("setup retry replaced the original setting: %v", record.Undo)
	}
	if err := record.restore(name, save, func(before string) error {
		if err := os.WriteFile(settingPath, []byte(before), 0600); err != nil {
			return err
		}
		return context.Canceled
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	reload()
	if record.Undo[name] != original || readSetting() != original {
		t.Fatalf("interrupted undo lost the pending write: %v", record.Undo)
	}
	if err := record.restore(name, save, func(before string) error {
		if got := readSetting(); got != before {
			t.Fatalf("restored setting = %q, want %q", got, before)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reload()
	if len(record.Undo) != 0 {
		t.Fatalf("finished restoration was not persisted: %v", record.Undo)
	}
	if err := record.restore(name, save, func(string) error {
		t.Fatal("completed restoration ran again")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestImportUndoKeepsOnlyRecordedValues(t *testing.T) {
	r := Record{
		StartupBefore:  startNever,
		IdleBefore:     map[string]string{workerSaverTime: "120"},
		SettingsBefore: map[string]string{"sleep": "2", "spotlight": "on"},
	}
	r.importUndo()
	for key, want := range map[string]string{undoStartup: startNever, workerSaverTime: "120", "sleep": "2", undoScreenLock: "immediate"} {
		if got := r.Undo[key]; got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{"spotlight", "displaysleep"} {
		if _, ok := r.Undo[key]; ok {
			t.Errorf("inferred an old value for %s", key)
		}
	}
}

func TestScreenLockReadback(t *testing.T) {
	for input, want := range map[string]string{
		"sysadminctl[10] screenLock is off":              "off",
		"sysadminctl[10] screenLock delay is 0 seconds":  "immediate",
		"sysadminctl[10] screenLock delay is 35 seconds": "35",
	} {
		if got, err := parseScreenLockStatus(input); err != nil || got != want {
			t.Errorf("%q = %q, %v, want %q", input, got, err, want)
		}
	}
	if _, err := parseScreenLockStatus("operation failed"); err == nil {
		t.Error("treated an unknown result as a known screen lock")
	}
}
