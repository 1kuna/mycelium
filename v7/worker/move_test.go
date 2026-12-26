package worker

import (
	"bytes"
	"log"
	"os"
	"testing"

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
	if err := os.WriteFile(stopFile(dirs), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := stopBefore(dirs); ok || !bytes.Contains(logged.Bytes(), []byte("could not recover previous stop request")) {
		t.Fatalf("damaged stop receipt: ok=%t log=%q", ok, logged.String())
	}
}
