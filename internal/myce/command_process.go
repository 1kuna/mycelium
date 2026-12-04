package myce

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type commandScope struct {
	StateDir    string
	Clock       Clock
	Stderr      io.Writer       // nil combines diagnostics with stdout
	beforeStart func(int) error // Runs with the supervisor still behind its gate.
}

// Keep the start pipe open for the command's lifetime. When the execution
// owner dies, EOF stops the group. Only the watcher keeps reading the pipe,
// and it gives up output and exec-gate descriptors before blocking.
const watchSupervisorOwner = `
exec 6<&0
(
    trap '' TERM
    while read -r line <&6; do :; done
    kill -KILL 0
) </dev/null >/dev/null 2>&1 3>&- 4<&- 5>&- &
owner_watch=$!
exec 6<&-
trap 'kill -KILL "$owner_watch" 2>/dev/null; wait "$owner_watch" 2>/dev/null' EXIT
`

// The ordinary build/extension command supervisor persists custody before
// releasing its payload gate. Cancellation and recovery retain exact process-group ownership.
func runRecordedCommand(ctx context.Context, argv []string, dir string, env []string, out io.Writer, scope commandScope, record string) error {
	if scope.Clock == nil {
		scope.Clock = RealClock{}
	}
	identity := ID()
	var stateMu sync.Mutex
	state := workerState{Identity: identity, LaunchPending: true}
	for _, entry := range env {
		if platform, ok := strings.CutPrefix(entry, "MYCE_PLATFORM="); ok && platform != "" && platform != "cpu" {
			state.Accelerator = true
		}
	}
	if e := saveWorkerJSON(scope.StateDir, record, state); e != nil {
		return e
	}
	args := []string{"-c", "read gate || exit 125\n" + watchSupervisorOwner + `"$@" < /dev/null & child=$!; wait "$child"; exit $?`, "myce-supervisor-" + identity}
	args = append(args, environmentCommand(argv, env)...)
	cmd := exec.CommandContext(ctx, "sh", args...)
	cmd.Dir = dir
	cmd.Env = processSessionEnvironment(append(env, "MYCE_PROCESS_ID="+identity, "ZE_ENABLE_PCI_ID_DEVICE_ORDER=1"))
	cmd.Stdout = out
	cmd.Stderr = out
	if scope.Stderr != nil {
		cmd.Stderr = scope.Stderr
	}
	cmd.SysProcAttr = commandProcessAttributes()
	cmd.Cancel = func() error {
		stateMu.Lock()
		defer stateMu.Unlock()
		if cmd.Process != nil {
			if state.Accelerator {
				if err := gracefulRecoveredGroup(cmd.Process.Pid, scope.Clock, &state.StopAt, state.StopGrace, func() error {
					return saveWorkerJSON(scope.StateDir, record, state)
				}); err != nil {
					return err
				}
			}
			custodyErr := recordWorkerGroup(&state, cmd.Process.Pid)
			if custodyErr == nil {
				custodyErr = saveWorkerJSON(scope.StateDir, record, state)
			}
			// Inspection/persistence failures retain custody, but must not prevent
			// stopping the process group this live command owns.
			return errors.Join(custodyErr, signalWorkerGroup(cmd.Process.Pid, syscall.SIGKILL))
		}
		return nil
	}
	cmd.WaitDelay = time.Second
	reader, writer, e := os.Pipe()
	if e != nil {
		return e
	}
	defer reader.Close()
	defer writer.Close()
	cmd.Stdin = reader
	if e = cmd.Start(); e != nil {
		return e
	}
	stateMu.Lock()
	state.PID = cmd.Process.Pid
	state.LaunchPending = false
	e = saveWorkerJSON(scope.StateDir, record, state)
	stateMu.Unlock()
	if e != nil {
		_ = signalWorkerGroup(state.PID, syscall.SIGKILL)
		_ = cmd.Wait()
		return e
	}
	e = checkLaunchGate(ctx)
	if e == nil && scope.beforeStart != nil {
		e = scope.beforeStart(state.PID)
	}
	if e == nil {
		_, e = writer.Write([]byte("start\n"))
	}
	if e != nil {
		_ = cmd.Cancel()
	}
	waitErr := cmd.Wait()
	if state.Accelerator {
		if err := gracefulRecoveredGroup(state.PID, scope.Clock, &state.StopAt, state.StopGrace, func() error {
			return saveWorkerJSON(scope.StateDir, record, state)
		}); err != nil {
			return errors.Join(e, waitErr, err)
		}
	}
	custodyErr := recordWorkerGroup(&state, state.PID)
	if custodyErr == nil {
		custodyErr = saveWorkerJSON(scope.StateDir, record, state)
	}
	groupErr := errors.Join(custodyErr, signalWorkerGroup(state.PID, syscall.SIGKILL), waitWorkerGroup(state.PID, scope.Clock))
	if groupErr == nil {
		if err := os.Remove(filepath.Join(scope.StateDir, record)); err != nil && !errors.Is(err, os.ErrNotExist) {
			groupErr = err
		} else {
			groupErr = syncWorkerDir(scope.StateDir)
		}
	}
	return errors.Join(e, waitErr, groupErr)
}
