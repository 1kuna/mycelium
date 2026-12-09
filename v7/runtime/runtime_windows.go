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
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Config retains the Unix assembly's runtime configuration. Windows confines
// each command with a restricted token and a kernel Job Object.
type Config struct {
	StateRoot, Slice string
	Hide             []string
}

type Runner struct{}

func New(Config) contract.Runner   { return &Runner{} }
func Sandboxes() []string          { return nil }
func WorkerSlice(string) string    { return "" }
func RunChild()                    {}
func ReapInheritedChildren() error { return nil }

const saveRequest = ".myce-stop"

var protectWindowsWorker = sync.OnceValue(localfs.ProtectWindowsProcess)

func (r *Runner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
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
	if err := protectWindowsWorker(); err != nil {
		return nil, fmt.Errorf("protect Windows worker process: %w", err)
	}
	root, err := filepath.EvalSymlinks(s.Dirs.Root)
	if err != nil || !filepath.IsAbs(root) {
		return nil, errors.New("Windows runtime: an absolute attempt directory is required")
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

	id := make([]byte, 16)
	rand.Read(id)
	mark := hex.EncodeToString(id)
	token, sid, err := restrictedAttemptToken(id)
	if err != nil {
		return nil, fmt.Errorf("create restricted Windows token: %w", err)
	}
	defer token.Close()
	for _, name := range []string{s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Scratch, s.Dirs.Checkpoint} {
		if name == "" {
			continue
		}
		dir, err := filepath.EvalSymlinks(name)
		if err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(root, dir)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, `..\`) {
			return nil, errors.New("Windows runtime: writable directory outside the attempt")
		}
		if err := grantAttempt(dir, sid); err != nil {
			return nil, fmt.Errorf("grant isolated Windows identity access to the attempt: %w", err)
		}
	}
	for _, dir := range []string{env["APPDATA"], env["LOCALAPPDATA"]} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	job, err := newJob(jobPrefix+mark, s.MemoryLimit, s.Cores, s.Background)
	if err != nil {
		return nil, fmt.Errorf("create Windows Job Object: %w", err)
	}
	proc, output, err := createWindowsProcess(s, env, exe, dir, token, job)
	if err != nil {
		windows.CloseHandle(job)
		return nil, err
	}
	defer windows.CloseHandle(proc.Thread)
	p := &windowsProcess{custody: contract.Custody{Ref: s.Ref, Leader: int(proc.ProcessId), Birth: mark, Group: jobPrefix + mark, Dirs: s.Dirs},
		job: job, finished: make(chan struct{})}
	abort := func(err error) (contract.Process, error) {
		windows.CloseHandle(job) // kill-on-close, including the still suspended process
		_, _ = windows.WaitForSingleObject(proc.Process, windows.INFINITE)
		windows.CloseHandle(proc.Process)
		output.Close()
		return nil, err
	}
	if s.Record != nil {
		if err := s.Record(p.custody); err != nil {
			return abort(fmt.Errorf("record Windows custody: %w", err))
		}
	}
	p.started = time.Now()
	if _, err := windows.ResumeThread(proc.Thread); err != nil {
		return abort(fmt.Errorf("resume Windows command: %w", err))
	}
	go p.watch(proc.Process, output, s.Logs)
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
	for _, candidate := range candidates {
		if filepath.Ext(candidate) == "" {
			candidate += ".exe"
		}
		if !strings.EqualFold(filepath.Ext(candidate), ".exe") {
			continue
		}
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("Windows runtime: executable %q is unavailable; use cmd.exe or PowerShell explicitly for scripts", name)
}

func createWindowsProcess(s contract.ProcessSpec, env map[string]string, exe, dir string, token windows.Token, job windows.Handle) (windows.ProcessInformation, *os.File, error) {
	var proc windows.ProcessInformation
	var read, write windows.Handle
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), InheritHandle: 1}
	if err := windows.CreatePipe(&read, &write, &sa, 0); err != nil {
		return proc, nil, err
	}
	defer windows.CloseHandle(write)
	output := os.NewFile(uintptr(read), "Windows attempt log pipe")
	ok := false
	defer func() {
		if !ok {
			output.Close()
		}
	}()
	stdin, err := windows.CreateFile(windows.StringToUTF16Ptr("NUL"), windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, &sa, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		return proc, nil, err
	}
	defer windows.CloseHandle(stdin)

	attrs, err := windows.NewProcThreadAttributeList(2)
	if err != nil {
		return proc, nil, err
	}
	defer attrs.Delete()
	handles := [...]windows.Handle{stdin, write}
	const jobListAttribute = 0x0002000D
	for _, a := range []struct {
		kind uintptr
		data unsafe.Pointer
		size uintptr
	}{
		{windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST, unsafe.Pointer(&handles[0]), unsafe.Sizeof(handles)},
		{jobListAttribute, unsafe.Pointer(&job), unsafe.Sizeof(job)},
	} {
		if err := attrs.Update(a.kind, a.data, a.size); err != nil {
			return proc, nil, err
		}
	}
	si := windows.StartupInfoEx{ProcThreadAttributeList: attrs.List()}
	si.Cb = uint32(unsafe.Sizeof(si))
	si.Flags = windows.STARTF_USESTDHANDLES
	si.StdInput, si.StdOutput, si.StdErr = stdin, write, write
	argv := append([]string{exe}, s.Command[1:]...)
	line, err := windows.UTF16PtrFromString(windows.ComposeCommandLine(argv))
	if err != nil {
		return proc, nil, err
	}
	var vars []string
	for key, value := range env {
		vars = append(vars, key+"="+value)
	}
	slices.Sort(vars)
	block := utf16.Encode([]rune(strings.Join(vars, "\x00") + "\x00\x00"))
	flags := uint32(windows.EXTENDED_STARTUPINFO_PRESENT | windows.CREATE_UNICODE_ENVIRONMENT | windows.CREATE_SUSPENDED | windows.CREATE_NO_WINDOW)
	// The kernel attaches the suspended command to the Job Object in the
	// creation syscall. A worker crash cannot leave an unassigned process.
	err = windows.CreateProcessAsUser(token, windows.StringToUTF16Ptr(exe), line, nil, nil, true, flags,
		&block[0], windows.StringToUTF16Ptr(dir), &si.StartupInfo, &proc)
	if err != nil {
		return proc, nil, fmt.Errorf("create confined Windows command: %w", err)
	}
	ok = true
	return proc, output, nil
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

func (p *windowsProcess) Ref() contract.AttemptRef   { return p.custody.Ref }
func (p *windowsProcess) Custody() contract.Custody  { return p.custody }
func (p *windowsProcess) Started() (time.Time, bool) { return p.started, !p.started.IsZero() }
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
func (p *windowsProcess) Thaw(bool) error { return windows.ERROR_NOT_SUPPORTED }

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
	ram, err := jobPrivateBytes(p.job, a.Active)
	if err != nil {
		return contract.AttemptReading{Ref: p.Ref()}, err
	}
	p.last = contract.AttemptReading{Ref: p.Ref(), CPUSeconds: float64(a.User+a.Kernel) / 1e7,
		Footprint: map[string]uint64{"ram": ram}, HighWater: map[string]uint64{"ram": jobPeak(p.job)}, Clean: true}
	return p.last, nil
}

func (p *windowsProcess) watch(process windows.Handle, output *os.File, logs io.Writer) {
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
	_, _ = p.Reading()
	p.mu.Lock()
	p.exit = contract.Exit{Code: int(code), RAMPeak: jobPeak(p.job), At: time.Now()}
	if waitErr != nil || err != nil {
		p.exit.Cause = &contract.Cause{Operation: "exit", Class: "host", Code: contract.CauseExitUnknown}
	}
	windows.CloseHandle(p.job)
	p.job = 0
	p.mu.Unlock()
	close(p.finished)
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
