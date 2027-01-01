package machine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSettingJournalSurvivesInterruptedWrite(t *testing.T) {
	for _, tt := range []struct {
		name   string
		setup  bool
		undo   bool
		owner  string
		want   string
		notice bool
	}{
		{name: "owner changes setup value", owner: "5", want: "5", notice: true},
		{name: "setup stops before applying", setup: true, want: "12", notice: true},
		{name: "undo stops after restoring and owner changes it", undo: true, owner: "5", want: "5", notice: true},
		{name: "setup stops after applying and undo restores", want: "12"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			recordPath, settingPath := filepath.Join(dir, "record.json"), filepath.Join(dir, "setting")
			record := Record{Undo: map[string]undoValue{}}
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
			}
			write := func(value string) error { return os.WriteFile(settingPath, []byte(value), 0600) }
			read := func() (string, error) {
				data, err := os.ReadFile(settingPath)
				return string(data), err
			}
			setting := undoSetting{"displaysleep", "display sleep", read, write}
			entry := undoValue{Before: "12", Applied: "0"}
			if err := write(entry.Before); err != nil {
				t.Fatal(err)
			}
			if err := record.change(setting.key, entry, save, func() error {
				if !tt.setup {
					if err := write(entry.Applied); err != nil {
						return err
					}
				}
				return context.Canceled
			}); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			reload()
			if tt.undo {
				err := record.finish(setting.key, func() error { return context.Canceled }, func(value undoValue) error {
					return compareRestore(setting, value, io.Discard)
				})
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				reload()
				if record.Undo[setting.key] != entry {
					t.Fatal("interrupted undo lost the pending entry")
				}
			}
			if tt.owner != "" {
				if err := write(tt.owner); err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			if err := record.finish(setting.key, save, func(value undoValue) error {
				return compareRestore(setting, value, &out)
			}); err != nil {
				t.Fatal(err)
			}
			reload()
			if got, err := read(); err != nil || got != tt.want || len(record.Undo) != 0 {
				t.Fatalf("undo got %q, want %q, err %v, pending %v", got, tt.want, err, record.Undo)
			}
			if strings.Contains(out.String(), "Left display sleep") != tt.notice {
				t.Fatalf("unexpected undo notice: %q", out.String())
			}
		})
	}
}

func TestImportUndoKeepsOnlyRecordedValues(t *testing.T) {
	r := Record{
		StartupBefore: "never",
		IdleBefore:    map[string]string{workerSaverTime: "120"},
	}
	r.importUndo()
	for key, want := range map[string]string{workerSaverTime: "120", undoScreenLock: ""} {
		if got := r.Undo[key].Before; got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{"spotlight", "sleep:-c", "displaysleep:-c"} {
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

func TestFindMissingSpotlightVolume(t *testing.T) {
	const absentUUID = "4F351F1F-6EBE-435B-95EA-5136255C2F17"
	if _, err := findSpotlightDisk(t.Context(), absentUUID); !errors.Is(err, errSpotlightVolumeAbsent) {
		t.Fatalf("missing volume: %v", err)
	}
}

func TestDedicationLockExcludesAnotherPass(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedication.lock")
	first, err := lockDedication(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if second, err := lockDedication(ctx, path); !errors.Is(err, context.DeadlineExceeded) {
		if err == nil {
			second.Close()
		}
		first.Close()
		t.Fatalf("competing pass got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	third, err := lockDedication(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer third.Close()
}

func TestReadNativeAudioRoutes(t *testing.T) {
	var out bytes.Buffer
	if err := printAudio(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	var values map[string]string
	if err := json.Unmarshal(out.Bytes(), &values); err != nil {
		t.Fatal(err)
	}
	routes := 0
	for key, value := range values {
		if strings.HasPrefix(key, soundPrefix+"route/") && value != "" {
			routes++
		}
	}
	if routes == 0 {
		t.Skip("this Mac has no routed audio device")
	}
	t.Logf("read %d native routes and %d additional audio settings", routes, len(values)-routes)
}

func TestAudioRouteUndoDuringRetarget(t *testing.T) {
	for _, current := range []string{"first fallback", "second fallback", "owner output"} {
		t.Run(current, func(t *testing.T) {
			const key = "audio/route/0"
			record := Record{Undo: map[string]undoValue{
				key: {Before: "original output", Applied: "first fallback"},
			}}
			err := record.change(key, undoValue{Before: "first fallback", Applied: "second fallback"},
				func() error { return nil }, func() error { return context.Canceled })
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			value := current
			setting := undoSetting{key, "sound output", func() (string, error) {
				return value, nil
			}, func(restore string) error {
				value = restore
				return nil
			}}
			if err := compareRestore(setting, record.Undo[key], io.Discard); err != nil {
				t.Fatal(err)
			}
			want := "original output"
			if current == "owner output" {
				want = current
			}
			if value != want {
				t.Fatalf("restored route = %q, want %q", value, want)
			}
		})
	}
}

func TestDedicationRequiresInstalledBuild(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckWorkerBuild(self, false); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "myce")
	if err := CheckWorkerBuild(other, true); err != nil {
		t.Fatalf("fresh setup: %v", err)
	}
	if err := CheckWorkerBuild(other, false); err == nil {
		t.Fatal("undo accepted a missing worker")
	}
	if err := os.WriteFile(other, []byte("another build"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckWorkerBuild(other, true); err == nil || !strings.Contains(err.Error(), "Update the worker") {
		t.Fatalf("mismatched worker: %v", err)
	}
}

func TestDiscardLegacySoundBackupWithoutARecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sound.json")
	if err := os.WriteFile(path, []byte("unreadable old format"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := missingUndoRecord(func() (string, error) { return "", nil }, path+".password", path, &out); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup still present: %v", err)
	}
	if !strings.Contains(out.String(), "removed its backup") {
		t.Fatalf("missing notice: %q", out.String())
	}
}

func TestUndoWithoutRecordRefusesAutomaticLogin(t *testing.T) {
	backup := filepath.Join(t.TempDir(), "sound.json")
	if err := os.WriteFile(backup, []byte("legacy backup"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := missingUndoRecord(func() (string, error) { return "test-account", nil }, backup+".password", backup, io.Discard)
	for _, want := range []string{"no dedication record", "automatic login is still on", "turn off automatic login", "restore the dedication record from backup"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("undo error %v is missing %q", err, want)
		}
	}
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("undo changed the backup: %v", err)
	}
}

func TestUndoRestoresPreviouslyLoadedHelperOnRefusal(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		loaded, started, want bool
	}{
		{name: "job appeared before settings changed", loaded: true, want: true},
		{name: "settings restoration failed", loaded: true, started: true},
		{name: "helper was already unloaded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			loaded := tc.loaded
			refusal := errors.New("test undo failure")
			run := func(ctx context.Context, name string, args ...string) (string, error) {
				if err := ctx.Err(); err != nil {
					return "", err
				}
				if name != "/bin/launchctl" {
					t.Fatalf("unexpected helper command %q", name)
				}
				switch strings.Join(args, " ") {
				case "print system/" + label:
					if !loaded {
						return "Could not find service", errors.New("service absent")
					}
				case "bootout system/" + label:
					loaded = false
				case "bootstrap system " + daemonPlist:
					loaded = true
				default:
					t.Fatalf("unexpected launchctl arguments: %v", args)
				}
				return "", nil
			}
			err := withHelperStopped(ctx, run, func() (bool, error) {
				if loaded {
					t.Fatal("undo probed jobs before the helper stopped")
				}
				cancel()
				return tc.started, refusal
			})
			if !errors.Is(err, refusal) || loaded != tc.want {
				t.Fatalf("undo returned %v, helper loaded %t, want %t", err, loaded, tc.want)
			}
		})
	}
}

func TestUndoWithoutRecordRefusesSavedPassword(t *testing.T) {
	password := filepath.Join(t.TempDir(), "kcpassword")
	if err := os.WriteFile(password, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	err := missingUndoRecord(func() (string, error) { return "", nil }, password, password+".backup", io.Discard)
	if err == nil || !strings.Contains(err.Error(), "no dedication record and the saved automatic login password file is still on disk") ||
		!strings.Contains(err.Error(), "restore the dedication record from backup") {
		t.Fatalf("undo returned %v", err)
	}
	if _, err := os.Stat(password); err != nil {
		t.Fatalf("undo changed the password file: %v", err)
	}
}
