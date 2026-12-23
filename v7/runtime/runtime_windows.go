//go:build amd64

package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/winaccount"
)

// Config retains the Unix assembly's runtime configuration. Windows confines
// each command under the local runner account and a kernel Job Object.
type Config struct {
	StateRoot, Slice        string
	SetupPermits            int
	PublicImages            string
	PrivateWheelCache       string
	BuildDataRoot           string
	EnvironmentCache        string
	EnvironmentEntryParents []string
	Launcher                string
	Hide                    []string
	Credentials             []string
	Installed               bool
	Disposable              bool
}

func (r *Runner) ProtectsPublicImages() bool { return false }

type Runner struct{ config Config }

func New(config Config) contract.Runner { return &Runner{config: config} }
func Sandboxes() []string               { return nil }
func WorkerSlice(string) string         { return "" }
func ReapInheritedChildren() error      { return nil }

const saveRequest = ".myce-stop"

var protectWindowsWorker = sync.OnceValue(localfs.ProtectWindowsProcess)

func busyResource(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION) || errors.Is(err, windows.ERROR_BUSY) ||
		errors.Is(err, windows.ERROR_TOO_MANY_OPEN_FILES)
}

func processCapacityError(err error) bool {
	return errors.Is(err, windows.ERROR_MAX_THRDS_REACHED) || errors.Is(err, windows.ERROR_NO_SYSTEM_RESOURCES)
}

func descriptorCapacityError(err error) bool {
	return errors.Is(err, windows.ERROR_TOO_MANY_OPEN_FILES)
}

func executableSharingError(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION)
}

func (r *Runner) start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if s.IsolatedBuild {
		return nil, errors.New("runtime: isolated environment builds are unavailable on Windows")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.Command) == 0 || s.Command[0] == "" {
		return nil, errors.New("Windows runtime: empty command")
	}
	if len(s.Sidecars) != 0 || len(s.Devices) != 0 {
		return nil, errors.New("Windows runtime: native jobs require one CPU command")
	}
	if s.Isolation != "" {
		return nil, errors.New("Windows runtime: native jobs support default isolation only")
	}
	if len(s.ReadOnly) > 0 {
		return nil, errors.New("Windows runtime: read-only environment caches require a Linux worker in WSL")
	}
	if err := protectWindowsWorker(); err != nil {
		return nil, fmt.Errorf("protect Windows worker process: %w", err)
	}
	root, err := filepath.EvalSymlinks(s.Dirs.Root)
	if err != nil || !filepath.IsAbs(root) {
		return nil, errors.New("Windows runtime: an absolute attempt directory is required")
	}
	if r.config.StateRoot == "" {
		return nil, errors.New("Windows runtime: a worker data directory is required")
	}
	state, err := filepath.EvalSymlinks(r.config.StateRoot)
	if err != nil || !windowsChildPath(state, root) {
		return nil, errors.New("Windows runtime: attempt outside the worker data directory")
	}
	dir := s.Workdir
	if dir == "" {
		dir = s.Dirs.Work
	} else if !filepath.IsAbs(dir) {
		dir = filepath.Join(s.Dirs.Work, dir)
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, `..\`) {
		return nil, errors.New("Windows runtime: workdir outside the attempt")
	}
	env, err := windowsEnv(s)
	if err != nil {
		return nil, err
	}
	exe, err := windowsExecutable(s.Command[0], dir, env["PATH"])
	if err != nil {
		return nil, err
	}

	owner, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	creds, err := winaccount.Load()
	if err != nil {
		return nil, launchError(err, launchUnavailable)
	}
	launcher := r.config.Launcher
	if launcher == "" {
		launcher, err = os.Executable()
		if err != nil {
			return nil, err
		}
	}
	mark := s.Container.ID
	if mark == "" {
		id := make([]byte, 16)
		rand.Read(id)
		mark = hex.EncodeToString(id)
	}
	job, err := newJob(jobPrefix+mark, s.MemoryLimit, s.Cores)
	if err != nil {
		return nil, fmt.Errorf("create Windows Job Object: %w", err)
	}
	pipe := `\\.\pipe\Mycelium.Attempt.` + mark
	proc, err := startWindowsLauncher(launcher, pipe, creds)
	if err != nil {
		windows.CloseHandle(job)
		return nil, processStartError(err)
	}
	defer windows.CloseHandle(proc.Thread)
	abort := func(err error) (contract.Process, error) {
		// Terminate the suspended launcher even if Job Object assignment failed.
		_ = windows.TerminateProcess(proc.Process, 1)
		windows.CloseHandle(job)
		_, _ = windows.WaitForSingleObject(proc.Process, windows.INFINITE)
		windows.CloseHandle(proc.Process)
		return nil, err
	}
	if err := windows.AssignProcessToJobObject(job, proc.Process); err != nil {
		return abort(fmt.Errorf("attach Windows launcher to Job Object: %w", err))
	}
	logon, err := launcherLogon(proc.Process, creds.SID)
	if err != nil {
		return abort(fmt.Errorf("inspect the Windows runner identity: %w", err))
	}
	if err := protectLauncher(proc, owner.User.Sid, logon); err != nil {
		return abort(fmt.Errorf("protect Windows launcher handles: %w", err))
	}
	for _, name := range []string{s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Scratch, s.Dirs.Checkpoint} {
		if name == "" {
			continue
		}
		writable, err := filepath.EvalSymlinks(name)
		if err != nil || !windowsChildPath(root, writable) {
			return abort(errors.New("Windows runtime: writable directory outside the attempt"))
		}
		if err := grantLogon(writable, owner.User.Sid, logon); err != nil {
			return abort(fmt.Errorf("grant Windows logon access to the attempt: %w", err))
		}
	}
	for _, dir := range []string{env["APPDATA"], env["LOCALAPPDATA"]} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return abort(err)
		}
	}
	listener, err := startLaunchPipe(pipe, owner.User.Sid, logon)
	if err != nil {
		return abort(fmt.Errorf("create the Windows launcher pipe: %w", err))
	}
	defer listener.Close()
	p := &windowsProcess{custody: contract.Custody{Ref: s.Ref, Leader: int(proc.ProcessId), Birth: mark, Group: jobPrefix + mark, Dirs: s.Dirs},
		job: job, finished: make(chan struct{})}
	if s.Observe != nil {
		s.Observe(p)
	}
	status, writer, err := launchStatusPipe(proc.Process)
	if err != nil {
		return abort(fmt.Errorf("create Windows launch status pipe: %w", err))
	}
	var vars []string
	for key, value := range env {
		vars = append(vars, key+"="+value)
	}
	slices.Sort(vars)
	if _, err := windows.ResumeThread(proc.Thread); err != nil {
		status.Close()
		return abort(fmt.Errorf("resume Windows launcher: %w", err))
	}
	output, err := sendWindowsLaunch(ctx, proc.Process, listener, windowsLaunch{
		Argv: append([]string{exe}, s.Command[1:]...), Env: vars, Dir: dir, Status: writer, startDeadline: s.StartDeadline,
	}, func() error {
		return s.ReleaseSupervisor(p.custody, nil)
	})
	if err != nil {
		status.Close()
		return abort(err)
	}
	p.mu.Lock()
	p.started = time.Now()
	p.mu.Unlock()
	go p.watch(proc.Process, output, status, s.Logs)
	return p, nil
}

func windowsEnv(s contract.ProcessSpec) (map[string]string, error) {
	env := map[string]string{}
	for key, value := range s.Env {
		if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
			return nil, errors.New("Windows runtime: invalid environment variable")
		}
		switch key = strings.ToUpper(key); key {
		case contract.EnvToken, contract.EnvQueue, contract.EnvJoin:
		default:
			env[key] = value
		}
	}
	windowsDir, err := windows.GetSystemWindowsDirectory()
	if err != nil {
		return nil, err
	}
	profile := filepath.Join(s.Dirs.Tmp, "profile")
	for k, v := range map[string]string{
		"SYSTEMROOT": windowsDir, "WINDIR": windowsDir, "COMSPEC": filepath.Join(windowsDir, "System32", "cmd.exe"),
		"PATHEXT": ".COM;.EXE;.BAT;.CMD", "USERPROFILE": profile, "HOME": profile,
		"LOCALAPPDATA": filepath.Join(profile, "AppData", "Local"), "APPDATA": filepath.Join(profile, "AppData", "Roaming"),
		"TMP": s.Dirs.Tmp, "TEMP": s.Dirs.Tmp, "TMPDIR": s.Dirs.Tmp,
		"DOTNET_CLI_HOME": profile, "NUGET_PACKAGES": filepath.Join(profile, "nuget"),
		"GOPATH": filepath.Join(profile, "go"), "GOCACHE": filepath.Join(profile, "go-build"),
		"NPM_CONFIG_CACHE": filepath.Join(profile, "npm"), "CUDA_VISIBLE_DEVICES": "",
	} {
		env[k] = v
	}
	// NuGet and MSBuild resolve machine-wide configuration through these
	// standard Windows variables, even with a private user profile.
	for key, folder := range map[string]*windows.KNOWNFOLDERID{
		"PROGRAMFILES": windows.FOLDERID_ProgramFiles, "PROGRAMFILES(X86)": windows.FOLDERID_ProgramFilesX86,
		"PROGRAMW6432": windows.FOLDERID_ProgramFilesX64, "PROGRAMDATA": windows.FOLDERID_ProgramData,
	} {
		path, err := windows.KnownFolderPath(folder, windows.KF_FLAG_DONT_VERIFY)
		if err != nil {
			return nil, fmt.Errorf("resolve Windows folder for %s: %w", key, err)
		}
		env[key] = path
	}
	env["PATH"] = filepath.Join(windowsDir, "System32") + string(os.PathListSeparator) + env["PATH"]
	if !filepath.IsAbs(s.Dirs.Tmp) {
		return nil, errors.New("Windows runtime: temporary path must be absolute")
	}
	if env[contract.EnvCheckpointProt] == contract.CheckpointProtocolFiles {
		env["MYCE_CHECKPOINT_REQUEST_FILE"] = filepath.Join(s.Dirs.Tmp, saveRequest)
	}
	return env, nil
}

func windowsExecutable(name, dir, path string) (string, error) {
	var candidates []string
	switch {
	case filepath.IsAbs(name):
		candidates = append(candidates, name)
	case filepath.VolumeName(name) != "":
		return "", errors.New("Windows runtime: drive-relative executable")
	case strings.ContainsAny(name, `/\`):
		candidates = append(candidates, filepath.Join(dir, name))
	default:
		for _, root := range filepath.SplitList(path) {
			if filepath.IsAbs(root) {
				candidates = append(candidates, filepath.Join(root, name))
			}
		}
	}
	var busy error
	for _, candidate := range candidates {
		if filepath.Ext(candidate) == "" {
			candidate += ".exe"
		}
		if !strings.EqualFold(filepath.Ext(candidate), ".exe") {
			continue
		}
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
			return candidate, nil
		} else if launchResource(err) != "" {
			busy = err
		}
	}
	if busy != nil {
		return "", busy
	}
	return "", fmt.Errorf("Windows runtime: executable %q is unavailable; use cmd.exe or PowerShell explicitly for scripts", name)
}

func windowsChildPath(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, `..\`)
}

type windowsProcess struct {
	custody  contract.Custody
	started  time.Time
	finished chan struct{}
	exit     contract.Exit

	mu   sync.Mutex
	job  windows.Handle
	last contract.AttemptReading
}

func (p *windowsProcess) Ref() contract.AttemptRef  { return p.custody.Ref }
func (p *windowsProcess) Custody() contract.Custody { return p.custody }
func (p *windowsProcess) Started() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.started, !p.started.IsZero()
}
func (p *windowsProcess) LiveTree() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job == 0 {
		return false
	}
	stats, err := jobStats(p.job)
	return err == nil && stats.Active > 0
}

func (p *windowsProcess) Done() <-chan contract.Exit {
	done := make(chan contract.Exit, 1)
	go func() {
		<-p.finished
		done <- p.exit
	}()
	return done
}

func (p *windowsProcess) Terminate() error {
	select {
	case <-p.finished:
		return nil
	default:
	}
	f, err := os.OpenFile(filepath.Join(p.custody.Dirs.Tmp, saveRequest), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return f.Close()
}

func (p *windowsProcess) Kill() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return terminateJob(p.job)
}

func (p *windowsProcess) Freeze() error   { return windows.ERROR_NOT_SUPPORTED }
func (p *windowsProcess) Thaw(bool) error { return nil } // every job already runs below normal priority

func (p *windowsProcess) Reading() (contract.AttemptReading, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job == 0 {
		return p.last, nil
	}
	a, err := jobStats(p.job)
	if err != nil {
		return contract.AttemptReading{Ref: p.Ref()}, err
	}
	ram, err := jobPrivateBytes(p.job)
	if err != nil {
		return contract.AttemptReading{Ref: p.Ref()}, err
	}
	p.last = contract.AttemptReading{Ref: p.Ref(), CPUSeconds: float64(a.User+a.Kernel) / 1e7,
		Footprint: map[string]uint64{"ram": ram}, HighWater: map[string]uint64{"ram": jobPeak(p.job)}, Clean: true}
	return p.last, nil
}

func windowsStartCause(status *os.File) *contract.Cause {
	defer status.Close()
	code, err := io.ReadAll(status)
	if err != nil {
		return nil
	}
	resource, raw, _ := strings.Cut(string(code), "\n")
	cause := launchCause(resource)
	if cause != nil && raw != "" {
		if errno, err := strconv.ParseUint(raw, 10, 32); err == nil {
			annotateLaunchBusy(cause, syscall.Errno(errno))
		}
	}
	return cause
}

func (p *windowsProcess) watch(process windows.Handle, output io.ReadCloser, status *os.File, logs io.Writer) {
	relayed := make(chan struct{})
	go func() {
		defer close(relayed)
		defer output.Close()
		if logs == nil {
			logs = io.Discard
		}
		_, _ = io.Copy(logs, output)
		_, _ = io.Copy(io.Discard, output) // never hold a command on a failed log writer
	}()
	_, waitErr := windows.WaitForSingleObject(process, windows.INFINITE)
	var code uint32
	err := windows.GetExitCodeProcess(process, &code)
	windows.CloseHandle(process)
	_ = p.Kill()
	waitJobEmpty(p.job)
	<-relayed
	cause := windowsStartCause(status)
	_, _ = p.Reading()
	p.mu.Lock()
	p.exit = contract.Exit{Code: int(code), RAMPeak: jobPeak(p.job), At: time.Now(), Cause: cause}
	if waitErr != nil || err != nil {
		p.exit.Cause = &contract.Cause{Operation: "exit", Class: "host", Code: contract.CauseExitUnknown}
	}
	windows.CloseHandle(p.job)
	p.job = 0
	p.mu.Unlock()
	close(p.finished)
}

// EmptyContainer waits for the attempt's Job Object to empty. Windows ends
// everything in it when the worker that created it exits.
func (r *Runner) EmptyContainer(ctx context.Context, c contract.Container, kill bool) error {
	h, err := inspectJob(jobPrefix + c.ID)
	if err != nil || h == 0 {
		return err
	}
	defer windows.CloseHandle(h)
	for {
		if stats, err := jobStats(h); err != nil {
			return err
		} else if stats.Active == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (r *Runner) Exited(c contract.Custody) bool {
	h, err := inspectJob(c.Group)
	if err != nil {
		return false
	}
	if h == 0 {
		return true
	}
	defer windows.CloseHandle(h)
	stats, err := jobStats(h)
	return err == nil && stats.Active == 0
}

func (r *Runner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := inspectJob(c.Group)
	if err != nil {
		return nil, err
	}
	p := &windowsProcess{custody: c, finished: make(chan struct{})}
	go func() {
		if h != 0 {
			waitJobEmpty(h) // last owning handle closed when the worker exited
			windows.CloseHandle(h)
		}
		p.exit = contract.Exit{At: time.Now(), Cause: &contract.Cause{Operation: "exit", Class: "host", Code: contract.CauseExitUnknown}}
		close(p.finished)
	}()
	return p, nil
}

func Readings(ctx context.Context, attempts []contract.Process) []contract.AttemptReading {
	var out []contract.AttemptReading
	for _, p := range attempts {
		r, err := p.Reading()
		r.Ref, r.Incomplete = p.Ref(), err != nil
		r.Clean = r.Clean && !r.Incomplete
		out = append(out, r)
	}
	return out
}
