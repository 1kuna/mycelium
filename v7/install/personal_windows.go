package install

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/probe"
	"mycelium/v7/worker"
	"mycelium/v7/wsl"
)

const WindowsPersonalCommand = "_personal-windows"

func WindowsConfig() (string, error) {
	appData, err := windows.KnownFolderPath(windows.FOLDERID_LocalAppData, 0)
	if err != nil {
		return "", err
	}
	return filepath.Join(appData, "Mycelium", "worker", "config.json"), nil
}

func WindowsPersonal(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("choose join, discover, off, status or move")
	}
	f := flag.NewFlagSet(WindowsPersonalCommand, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	data := f.String("data", "", "an empty directory for the worker and dedicated WSL virtual disk")
	if err := f.Parse(args[1:]); err != nil || f.NArg() != 0 {
		return errors.New("invalid personal worker flags")
	}
	config, err := WindowsConfig()
	if err != nil {
		return err
	}
	dir := filepath.Dir(config)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := localfs.ProtectWindowsData(dir); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "app.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if args[0] != "off" && args[0] != "status" && args[0] != "discover" {
		if err := localfs.TryLock(lock); err != nil {
			return errors.New("the worker or storage setup is active")
		}
	}
	n, err := client.ReadInstalled(config)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.New("the Windows worker settings could not be read")
	}
	marker := filepath.Join(dir, enrolledMarker)
	switch args[0] {
	case "join":
		if joined(marker, n) {
			return nil
		}
		if err := joinWindows(ctx, config, n, *data, in, out); err != nil {
			return err
		}
		return writeFile(marker, []byte("joined\n"), 0o600)
	case "discover":
		return discoverFleet(ctx, out)
	case "off":
		c, err := client.FromInstalled(config)
		if err != nil {
			return err
		}
		_, err = c.Leave(ctx, n.Host, true)
		return err
	case "status":
		if _, err := os.Stat(marker); errors.Is(err, os.ErrNotExist) || err == nil && n.Queue == "" {
			state := "setup"
			if _, err := client.ReadJoining(n.JoiningFile); n.JoiningFile != "" && err == nil {
				state = "resume" // the code is spent and accepted; the rest needs no new one
			}
			_, err = fmt.Fprintln(out, state)
			return err
		} else if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, filepath.Dir(n.StateRoot))
		return err
	case "move":
		if err != nil || n.Queue == "" {
			return errors.New("join the fleet before moving storage")
		}
		return moveWindows(ctx, config, n, *data, windowsDistroMove{wsl.Terminate, wsl.Location, wsl.Move})
	default:
		return errors.New("choose join, discover, off, status or move")
	}
}

// joinWindows claims the code first, so a mistyped or expired code fails in
// seconds, then sets up the dedicated WSL2 distro and registers Off. A retry
// after a later failure resumes from the saved enrollment.
func joinWindows(ctx context.Context, config string, n contract.NodeConfig, data string, in io.Reader, out io.Writer) error {
	step := stepWriter(out)
	if n.Queue == "" && n.JoiningFile != "" {
		joining, err := client.ReadJoining(n.JoiningFile)
		if err == nil {
			n.Queue = joining.Address
			if err := writeJSON(config, n); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return errors.New("the saved Windows enrollment could not be read")
		}
	}
	if n.Queue == "" {
		code, origin, err := readCode(in)
		if err != nil {
			return err
		}
		if n.Host == "" {
			dst, err := windowsDataPath(filepath.Dir(config), data)
			if err != nil {
				return err
			}
			if err := os.Mkdir(dst, 0o700); err != nil {
				return fmt.Errorf("choose a new directory: %w", err)
			}
			if err := localfs.ProtectWindowsData(dst); err != nil {
				return err
			}
			id := strings.ToLower(rand.Text()[:16])
			n = contract.NodeConfig{Host: "windows-" + id, WSLDistro: "Mycelium-" + id, Roles: []string{"worker"}, Path: os.Getenv("PATH"),
				Role: "node", Personal: true, PersonalApp: true,
				StateRoot: filepath.Join(dst, "data"), JoiningFile: filepath.Join(filepath.Dir(config), "joining.json")}
			n.CacheRoot = filepath.Join(n.StateRoot, "cache")
			if err := writeJSON(config, n); err != nil {
				return err
			}
		}
		addr, pin, token, err := claimCode(ctx, code, origin, n.Host, step)
		if err != nil {
			return err
		}
		if err := writeJSON(n.JoiningFile, client.Joining{Version: 1, Address: addr, Fingerprint: pin, Token: token}); err != nil {
			return err
		}
		n.Queue = addr
		if err := writeJSON(config, n); err != nil {
			return err
		}
	} else {
		step(Step{ID: "find", State: StepDone, Detail: n.Queue})
		step(Step{ID: "verify", State: StepDone, Detail: "Accepted earlier; resuming"})
	}
	if err := os.MkdirAll(n.StateRoot, 0o700); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if err := runStep(step, "wsl", "Checking for WSL2", func() error {
		return wsl.Enable(ctx, func(detail string) { step(Step{ID: "wsl", State: StepRunning, Detail: detail}) })
	}); err != nil {
		return err
	}
	step(Step{ID: "linux", State: StepRunning})
	report := func(detail string, done, total int64) {
		step(Step{ID: "linux", State: StepRunning, Detail: detail, Done: done, Total: total})
	}
	if err := wsl.Provision(ctx, n.WSLDistro, filepath.Dir(n.StateRoot), filepath.Join(filepath.Dir(exe), "myce-linux-amd64"), report); err != nil {
		step(Step{ID: "linux", State: StepFailed, Detail: err.Error()})
		return err
	}
	step(Step{ID: "linux", State: StepDone})
	return registerWindowsOff(ctx, config, n, step)
}

func registerWindowsOff(ctx context.Context, config string, n contract.NodeConfig, step func(Step)) error {
	c, err := client.FromInstalled(config)
	if err != nil {
		return err
	}
	// Register with the WSL lane the worker runs jobs in. The bridge only
	// starts when the guest has Linux confinement.
	var guest *wsl.Client
	if err := runStep(step, "sandbox", "Starting the WSL2 runtime and checking its job sandbox", func() error {
		ready, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		guest, err = wsl.Open(ready, ctx, n.WSLDistro, n.StateRoot)
		if err != nil {
			return wsl.WithBridgeLog(ctx, n.WSLDistro, err)
		}
		return nil
	}); err != nil {
		return err
	}
	err = runStep(step, "register", "Registering this PC with the fleet, Off", func() error {
		p := probe.Local(n)
		defer p.Close()
		return worker.RegisterOff(ctx, c, &wsl.Probe{Prober: p, Guest: guest}, n, Version)
	})
	return errors.Join(err, guest.Close(), wsl.Terminate(ctx, n.WSLDistro))
}

func windowsDataPath(app, want string) (string, error) {
	vol := filepath.VolumeName(want)
	if !filepath.IsAbs(want) || len(vol) != 2 || vol[1] != ':' {
		return "", errors.New("choose a directory on a local Windows drive")
	}
	want = filepath.Clean(want)
	parent, err := filepath.EvalSymlinks(filepath.Dir(want))
	if err != nil {
		return "", fmt.Errorf("resolve the destination drive: %w", err)
	}
	dst := filepath.Join(parent, filepath.Base(want))
	if windowsInside(app, dst) || windowsInside(dst, app) {
		return "", errors.New("choose a directory outside the worker installation")
	}
	if err := localfs.CheckDataDrive(parent); err != nil {
		return "", err
	}
	free, total, err := localfs.Usage(parent)
	if err != nil {
		return "", err
	}
	if free <= files.Floor(total) {
		return "", errors.New("the destination is at the worker's free-space floor")
	}
	return dst, nil
}

func windowsInside(root, path string) bool {
	r, err := filepath.Rel(root, path)
	return err == nil && r != ".." && !strings.HasPrefix(r, `..\`)
}

type WindowsLending struct {
	Node contract.NodeConfig
	lock *os.File
}

func OpenWindowsLending() (*WindowsLending, error) {
	config, err := WindowsConfig()
	if err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(filepath.Dir(config), "app.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(lock); err != nil {
		lock.Close()
		return nil, errors.New("the worker or storage setup is already active")
	}
	n, err := client.ReadInstalled(config)
	if err != nil || n.Queue == "" {
		lock.Close()
		return nil, errors.New("join the fleet before switching On")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(config), enrolledMarker)); err != nil {
		lock.Close()
		return nil, errors.New("finish joining the fleet before switching On")
	}
	if _, err := os.Stat(moveFile(config)); err == nil {
		lock.Close()
		return nil, errors.New("finish the interrupted storage move before switching On")
	} else if !errors.Is(err, os.ErrNotExist) {
		lock.Close()
		return nil, err
	}
	return &WindowsLending{Node: n, lock: lock}, nil
}

func (l *WindowsLending) Close() { _ = l.lock.Close() }

// Finish shuts the WSL2 guest down, which returns its memory to the owner. A
// worker that ended normally left no job running, though a result can still
// wait on disk for the queue. After a failure a job may still run there.
func (l *WindowsLending) Finish(failed error) error {
	if failed != nil {
		if err := worker.CheckStorageIdle(l.Node.StateRoot); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return wsl.Terminate(ctx, l.Node.WSLDistro)
}

func moveFile(config string) string { return filepath.Join(filepath.Dir(config), "move.json") }

type windowsMove struct {
	From, To string
	Distro   string
}

// The guest owns its registration and VHD. The Windows move journal owns
// the native copy and the switch of the worker's state pointer.
type windowsDistroMove struct {
	stop     func(context.Context, string) error
	location func(string) (string, error)
	move     func(context.Context, string, string) error
}

func moveWindows(ctx context.Context, config string, n contract.NodeConfig, want string, distro windowsDistroMove) error {
	if err := worker.CheckStorageIdle(n.StateRoot); err != nil {
		return err
	}
	src := filepath.Dir(n.StateRoot)
	var m windowsMove
	b, err := os.ReadFile(moveFile(config))
	if err == nil {
		if err := json.Unmarshal(b, &m); err != nil || m.Distro != n.WSLDistro || m.From != src && m.To != src {
			return errors.New("the saved storage move could not be read")
		}
		return finishWindowsMove(ctx, config, n, m, distro)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dst, err := windowsDataPath(filepath.Dir(config), want)
	if err != nil {
		return err
	}
	if strings.EqualFold(src, dst) {
		return nil
	}
	if windowsInside(src, dst) || windowsInside(dst, src) {
		return errors.New("choose a directory outside the current data directory")
	}
	if err := os.Mkdir(dst, 0o700); err != nil {
		return fmt.Errorf("choose a new destination directory: %w", err)
	}
	if err := localfs.ProtectWindowsData(dst); err != nil {
		return err
	}
	m = windowsMove{From: src, To: dst, Distro: n.WSLDistro}
	if err := writeJSON(moveFile(config), m); err != nil {
		return err
	}
	return finishWindowsMove(ctx, config, n, m, distro)
}

func finishWindowsMove(ctx context.Context, config string, n contract.NodeConfig, m windowsMove, distro windowsDistroMove) error {
	if err := distro.stop(ctx, n.WSLDistro); err != nil {
		return err
	}
	now, err := distro.location(n.WSLDistro)
	if err != nil {
		return err
	}
	oldVHD, newVHD := filepath.Join(m.From, "wsl"), filepath.Join(m.To, "wsl")
	switch {
	case strings.EqualFold(now, oldVHD):
		if err := copyWindowsState(ctx, filepath.Join(m.From, "data"), filepath.Join(m.To, "data"), oldVHD); err != nil {
			return err
		}
		if err := distro.move(ctx, m.Distro, newVHD); err != nil {
			return err
		}
	case strings.EqualFold(now, newVHD):
		// A previous invocation moved WSL before writing the pointer.
		if strings.EqualFold(n.StateRoot, filepath.Join(m.From, "data")) {
			if err := verifyWindowsState(ctx, filepath.Join(m.From, "data"), filepath.Join(m.To, "data")); err != nil {
				return errors.Join(err, distro.move(ctx, m.Distro, oldVHD))
			}
		}
	default:
		return errors.New("the registered WSL virtual disk is outside both move locations")
	}
	n.StateRoot = filepath.Join(m.To, "data")
	n.CacheRoot = filepath.Join(n.StateRoot, "cache")
	if err := writeJSON(config, n); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(m.From, "data")); err != nil {
		return fmt.Errorf("storage switched; remove the verified old data copy: %w", err)
	}
	_ = os.Remove(m.From)
	return os.Remove(moveFile(config))
}

func copyWindowsState(ctx context.Context, src, dst, vhd string) error {
	free, total, err := localfs.Usage(filepath.Dir(dst))
	if err != nil {
		return err
	}
	info, err := os.Stat(filepath.Join(vhd, "ext4.vhdx"))
	if err != nil {
		return err
	}
	floor := files.Floor(total)
	if free < floor || uint64(info.Size()) > free-floor {
		return errors.New("the destination cannot hold the worker data above its free-space floor")
	}
	floor += uint64(info.Size())
	return walkWindowsState(ctx, src, dst, func(from, to string, info os.FileInfo) error {
		if info.IsDir() {
			return os.MkdirAll(to, 0o700)
		}
		if windowsFilesMatch(ctx, from, to) == nil {
			return nil // this file was verified on a previous invocation
		}
		free, _, err := localfs.Usage(filepath.Dir(to))
		if err != nil {
			return err
		}
		if free < floor || uint64(info.Size()) > free-floor {
			return errors.New("the destination cannot hold the worker data above its free-space floor")
		}
		return copyWindowsFile(ctx, from, to, info)
	})
}

func walkWindowsState(ctx context.Context, src, dst string, visit func(string, string, os.FileInfo) error) error {
	return filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		attrs, ok := info.Sys().(*syscall.Win32FileAttributeData)
		if !ok || attrs.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 || !info.Mode().IsRegular() && !info.IsDir() {
			return errors.New("worker storage contains a reparse point or non-regular file")
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		return visit(path, filepath.Join(dst, rel), info)
	})
}

func verifyWindowsState(ctx context.Context, src, dst string) error {
	return walkWindowsState(ctx, src, dst, func(from, to string, info os.FileInfo) error {
		if info.IsDir() {
			target, err := os.Stat(to)
			if err != nil || !target.IsDir() {
				return errors.New("a directory is missing from the worker data copy")
			}
			return nil
		}
		return windowsFilesMatch(ctx, from, to)
	})
}

type moveReader struct {
	context.Context
	io.Reader
}

func (r moveReader) Read(p []byte) (int, error) {
	if err := r.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func windowsFileDigest(ctx context.Context, path string) ([sha256.Size]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, moveReader{ctx, f})
	return [sha256.Size]byte(h.Sum(nil)), err
}

func windowsFilesMatch(ctx context.Context, src, dst string) error {
	got, err := windowsFileDigest(ctx, dst)
	if err != nil {
		return err
	}
	want, err := windowsFileDigest(ctx, src)
	if err != nil {
		return err
	}
	if got != want {
		return errors.New("worker data copy checksum mismatch")
	}
	return nil
}

func copyWindowsFile(ctx context.Context, src, dst string, info os.FileInfo) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.CreateTemp(filepath.Dir(dst), ".move-*")
	if err != nil {
		return err
	}
	defer os.Remove(out.Name())
	_, err = io.Copy(out, moveReader{ctx, in})
	if err := errors.Join(err, out.Sync(), out.Close()); err != nil {
		return err
	}
	if err := windowsFilesMatch(ctx, src, out.Name()); err != nil {
		return err
	}
	if err := os.Chtimes(out.Name(), info.ModTime(), info.ModTime()); err != nil {
		return err
	}
	return os.Rename(out.Name(), dst)
}
