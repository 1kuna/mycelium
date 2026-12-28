//go:build darwin || linux

package runtime

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

const suiteDeathProofDir = "RUNTIME_TEST_DEATH_PROOF_DIR"

const suiteDeathLoops = `
for i in 1 2 3 4; do
    (while :; do :; done) &
    echo "$!" >> children
done
wait
`

type suiteDeathRecord struct {
	Custody contract.Custody
	Births  map[int]string
}

// Also used by the Darwin priority test so the crash proof runs the same
// supervisor and payload as the incident.
func holdSuiteDeathFixture(t *testing.T, p *process) {
	t.Helper()
	dir := os.Getenv(suiteDeathProofDir)
	if dir == "" {
		return
	}
	waitFor(t, "four running shell loops", func() bool {
		return len(readPids(t, filepath.Join(p.plan.Dirs.Work, "children"))) == 4
	})
	rec := suiteDeathRecord{Custody: p.Custody(), Births: map[int]string{}}
	pids, err := p.g.members()
	if err != nil || len(pids) < 5 {
		t.Fatalf("attempt processes: %v, %v", pids, err)
	}
	for _, pid := range pids {
		birth, err := birthOf(pid)
		if err != nil {
			t.Fatal(err)
		}
		rec.Births[pid] = birth
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(filepath.Join(dir, "ready"), data); err != nil {
		t.Fatal(err)
	}
	<-p.Done()
	t.Fatal("fixture supervisor ended before the test binary")
}

func TestSuiteDeathEndsSupervisors(t *testing.T) {
	if os.Getenv(suiteDeathProofDir) != "" {
		p := start(t, New(Config{Slice: testSlice()}), spec(t, suiteDeathLoops)).(*process)
		holdSuiteDeathFixture(t, p)
		return
	}
	fixture := "^TestSuiteDeathEndsSupervisors$"
	if runtime.GOOS == "darwin" {
		fixture = "^TestProcessesThatFitStayOutOfTheBackground$"
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		signal syscall.Signal
	}{
		{name: "interrupt", signal: syscall.SIGINT},
		{name: "killed", signal: syscall.SIGKILL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// waitFor leaves 10 seconds of the child's timeout for cleanup.
			// Starting the fixture on ordinary storage can take over two seconds.
			cmd := exec.CommandContext(t.Context(), exe, "-test.run", fixture, "-test.timeout", "30s")
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			env := slices.DeleteFunc(os.Environ(), func(v string) bool {
				return strings.HasPrefix(v, testScratchEnv+"=")
			})
			cmd.Env = append(env, suiteDeathProofDir+"="+dir)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
			var rec suiteDeathRecord
			waitFor(t, "fixture supervisor custody", func() bool {
				data, err := os.ReadFile(filepath.Join(dir, "ready"))
				return err == nil && json.Unmarshal(data, &rec) == nil
			})
			t.Cleanup(func() {
				// The regression must clean up even against a broken runtime.
				for pid, birth := range rec.Births {
					_ = signalProcess(pid, birth, syscall.SIGKILL)
				}
			})
			// Interrupt the test process group as a terminal would.
			pid := cmd.Process.Pid
			if tc.signal == syscall.SIGINT {
				pid = -pid
			}
			if err := syscall.Kill(pid, tc.signal); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != tc.signal {
				t.Fatalf("fixture did not die from %v: %v", tc.signal, err)
			}
			began := time.Now()
			for {
				var remaining []int
				for pid, birth := range rec.Births {
					if live, err := sameProcess(pid, birth); err != nil || live {
						remaining = append(remaining, pid)
					}
				}
				if len(remaining) == 0 {
					t.Logf("supervisor and %d processes gone after %v", len(rec.Births)-1, time.Since(began))
					break
				}
				if time.Since(began) > 3*time.Second {
					t.Fatalf("supervisor %d and members %v still alive after %v", rec.Custody.Leader, remaining, tc.signal)
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}
