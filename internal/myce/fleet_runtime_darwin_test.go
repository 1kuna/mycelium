package myce

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"
	"time"
)

func TestFleetDarwinMappedImageDiagnostic(t *testing.T) {
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	stat := info.Sys().(*syscall.Stat_t)
	mapped := []byte(fmt.Sprintf("ftxt\nD%#x\ni%d\nn/private/fixture\n", uint32(stat.Dev), stat.Ino))
	wrongDevice := []byte(fmt.Sprintf("ftxt\nD%#x\ni%d\n", uint32(stat.Dev)^1, stat.Ino))
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	_, exitError := exec.Command("/bin/sh", "-c", "echo private-stderr >&2; exit 7").Output()
	var exit *exec.ExitError
	if !errors.As(exitError, &exit) || exit.ExitCode() != 7 {
		t.Fatalf("exit fixture returned %v", exitError)
	}
	commandError := errors.New("observer failure with private fixture details")
	for _, tc := range []struct {
		name, outcome, exitCode string
		ctx                     context.Context
		output                  []byte
		commandErr, wantErr     error
	}{
		{"match", "matched", "0", context.Background(), mapped, nil, nil},
		{"wrong device", "mapping_mismatch", "0", context.Background(), wrongDevice, nil, fleetProofImageMismatch},
		{"timeout", "timeout", "-1", expired, mapped, commandError, fleetProofImageMapping},
		{"canceled", "canceled", "-1", canceled, mapped, commandError, fleetProofImageMapping},
		{"command error", "command_error", "-1", context.Background(), mapped, commandError, fleetProofImageMapping},
		{"command exit", "command_exit", "7", context.Background(), mapped, exitError, fleetProofImageMapping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			old := log.Writer()
			log.SetOutput(&logs)
			defer log.SetOutput(old)
			calls := 0
			started := time.Now()
			err := verifyInstallServiceImage(tc.ctx, os.Getpid(), file, func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
				calls++
				deadline, ok := ctx.Deadline()
				if parent, hasParent := tc.ctx.Deadline(); hasParent {
					if !ok || !deadline.Equal(parent) {
						t.Errorf("observer deadline %v, want parent deadline %v", deadline, parent)
					}
				} else if !ok || deadline.Before(started.Add(5*time.Second)) || deadline.After(time.Now().Add(5*time.Second)) {
					t.Errorf("observer deadline %v is outside the five-second budget", deadline)
				}
				return tc.output, tc.commandErr
			})
			if calls != 1 || err != tc.wantErr {
				t.Fatalf("observer calls=%d, verification error=%v, want one call and %v", calls, err, tc.wantErr)
			}
			pattern := `^[^\n]* event=fleet_mapped_image outcome=` + tc.outcome + ` elapsed_ms=[0-9]+ exit_code=` + tc.exitCode + `\n$`
			if !regexp.MustCompile(pattern).MatchString(logs.String()) {
				t.Fatalf("unexpected mapped-image diagnostic %q", logs.String())
			}
		})
	}
}

func TestFleetDarwinUnmappedExecutableCannotProveRuntime(t *testing.T) {
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	copy, err := os.Create(filepath.Join(t.TempDir(), "replacement"))
	if err != nil {
		t.Fatal(err)
	}
	defer copy.Close()
	if _, err := io.Copy(copy, source); err != nil {
		t.Fatal(err)
	}
	// The bytes and Mach-O identity are identical; the new inode is not the
	// image this process executed. A late pathname open must fail closed.
	if err := verifyFleetRunningImage(copy); err != fleetProofImageMismatch {
		t.Fatalf("unmapped executable did not report a mapping mismatch: %v", err)
	}
}
