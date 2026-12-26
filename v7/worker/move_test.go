package worker

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDamagedStopReceiptIsReported(t *testing.T) {
	dirs := contract.AttemptDirs{Root: t.TempDir()}
	var logged bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(previous)

	if _, ok := stopBefore(dirs); ok || logged.Len() != 0 {
		t.Fatalf("missing stop receipt: ok=%t log=%q", ok, logged.String())
	}
	for _, data := range []string{"{", "null", "{}", `{"Cause":"move"}`} {
		logged.Reset()
		if err := os.WriteFile(stopFile(dirs), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, ok := stopBefore(dirs); ok || !bytes.Contains(logged.Bytes(), []byte("could not recover previous stop request")) {
			t.Errorf("damaged stop receipt %s: ok=%t log=%q", data, ok, logged.String())
		}
	}
}

func TestRecoverStopAfterSaveRefusal(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		cause                contract.StopCause
		refusalAge           time.Duration
		savesWhole, wantStop bool
	}{
		{name: "current move refusal", cause: contract.StopMove, refusalAge: time.Second, savesWhole: true},
		{name: "old move refusal", cause: contract.StopMove, refusalAge: -time.Second, savesWhole: true, wantStop: true},
		{name: "cancellation", cause: contract.StopCancel, refusalAge: time.Second, savesWhole: true, wantStop: true},
		{name: "ordinary checkpoint", cause: contract.StopMove, refusalAge: time.Second, wantStop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := attempt{dirs: contract.AttemptDirs{Root: t.TempDir(), Checkpoint: t.TempDir()}}
			a.launch.SavesWhole = tc.savesWhole
			r := stopReq{cause: tc.cause, save: true}
			r.keep(a.dirs)
			marker := filepath.Join(a.dirs.Checkpoint, contract.CheckpointRefused)
			if err := os.WriteFile(marker, []byte("keep running"), 0600); err != nil {
				t.Fatal("could not write fixture")
			}
			base := time.Unix(100, 0)
			for file, at := range map[string]time.Time{stopFile(a.dirs): base, marker: base.Add(tc.refusalAge)} {
				if err := os.Chtimes(file, at, at); err != nil {
					t.Fatal("could not date fixture")
				}
			}
			if _, replay := a.previousStop(); replay != tc.wantStop {
				t.Fatalf("stop replay = %t, want %t", replay, tc.wantStop)
			}
		})
	}
}
