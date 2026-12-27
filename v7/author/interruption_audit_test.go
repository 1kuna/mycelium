//go:build darwin

package author

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

func TestAuditCheckoutInterruption(t *testing.T) {
	const receiptEnv = "MYCE_AUDIT_INTERRUPTED_RECEIPT"
	if path := os.Getenv(receiptEnv); path != "" {
		signal.Ignore(syscall.SIGXFSZ)
		if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{}); err != nil {
			t.Fatal(err)
		}
		if err := RecordJob(path, contract.Job{ID: "accepted", State: contract.StateQueued}); !errors.Is(err, syscall.EFBIG) {
			t.Fatalf("receipt write did not reach file-size failure: %v", err)
		}
		return
	}
	const freezeEnv = "MYCE_AUDIT_INTERRUPTED_FREEZE"
	if dir := os.Getenv(freezeEnv); dir != "" {
		stage, guard, err := beginFreeze(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()
		if err := os.WriteFile(filepath.Join(stage, stagedSource), []byte("partial tar"), 0600); err != nil {
			t.Fatal(err)
		}
		os.Exit(42)
	}

	t.Chdir(project(t, "synth", true))
	dir, err := filepath.Abs(filepath.Join(".mycelium", "receipts"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	child := func(key, value string) ([]byte, error) {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAuditCheckoutInterruption$")
		cmd.Env = append(os.Environ(), key+"="+value)
		return cmd.CombinedOutput()
	}
	got, err := child(freezeEnv, dir)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 42 {
		t.Fatalf("freeze did not stop before publication: %s, %v", got, err)
	}
	stages, _ := filepath.Glob(filepath.Join(dir, ".freeze-*"))
	if len(stages) != 1 {
		t.Fatalf("interrupted freeze dirs = %v", stages)
	}
	if err := CleanupReceipts(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stages[0]); !os.IsNotExist(err) {
		t.Fatalf("abandoned freeze survived cleanup: %v", err)
	}
	overrides := contract.Overrides{Key: "same"}
	sub, release := freezeEntry(t, "", "", overrides)
	before, err := os.ReadFile(sub.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := child(receiptEnv, sub.Receipt); err != nil {
		t.Fatalf("receipt failure injection: %s, %v", got, err)
	}
	release()
	if data, err := os.ReadFile(sub.Receipt); err != nil || string(data) != string(before) {
		t.Fatalf("write failure changed the published receipt: %q, %v", data, err)
	}
	retry, done := freezeEntry(t, "", "", overrides)
	defer done()
	if retry.Spec.SubmissionKey != "same" || retry.Source != sub.Source {
		t.Fatalf("retry did not preserve frozen input and key: %+v", retry)
	}
	if err := RecordJob(retry.Receipt, contract.Job{ID: "accepted", State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	done()
	if _, err := os.Stat(sub.Source); !os.IsNotExist(err) {
		t.Fatalf("staged source after durable acknowledgement: %v", err)
	}
}
