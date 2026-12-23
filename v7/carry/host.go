//go:build darwin || linux

package carry

import (
	"bytes"

	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

// Host is `myce carry`, the job that runs a command for home. It is the save helper for a
// command that has none: asked to stop, it writes one checkpoint generation, and given one
// at its start, it carries on from there. The queue's custody covers it like any other job.
func Host(stderr io.Writer) int {
	code, err := host(stderr)
	if err != nil {
		fmt.Fprintln(stderr, "myce:", err)
		return 125
	}
	return code
}

type hostAPI struct {
	home   *link
	boot   Boot
	freeze chan bool
	tell   chan State
}

func host(stderr io.Writer) (int, error) {
	began := time.Now()
	stops := make(chan os.Signal, 8)
	signal.Notify(stops, syscall.SIGTERM)
	var at Address
	if err := json.Unmarshal([]byte(os.Getenv(Env)), &at); err != nil {
		return 0, fmt.Errorf("%s: %w", Env, err)
	}
	saves := os.Getenv(contract.EnvCheckpointDir)
	if saves == "" {
		return 0, errors.New("this job was given nowhere to save")
	}
	dir, err := os.MkdirTemp(os.Getenv("TMPDIR"), "c")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	if err := os.Chdir(dir); err != nil { // a socket's name has to be short
		return 0, err
	}
	disk := filepath.Join(dir, "disk")
	// Until the guest starts there is nothing new to save, so a stop just leaves. The last
	// save stands.
	started := make(chan bool)
	go func() {
		select {
		case <-stops:
			os.RemoveAll(dir)
			os.Exit(moved)
		case <-started:
		}
	}()

	a := &hostAPI{freeze: make(chan bool, 1), tell: make(chan State, 64)}
	a.home = &link{dial: at.dial, lost: func(err error) {
		fmt.Fprintln(stderr, "myce: waiting for the computer where this was started:", err)
	}}
	last, resumed, err := restore(saves, disk)
	if err != nil {
		return 0, err
	}
	a.boot.Resume = resumed
	unpacked := time.Since(began)
	if err := a.home.Call("Home.Command", 0, &a.boot.Command); err != nil {
		return 0, err
	}
	if !resumed {
		if err := blank(disk); err != nil {
			return 0, err
		}
	}
	initrd, err := a.initrd(dir)
	if err != nil {
		return 0, fmt.Errorf("the guest's files: %w", err)
	}
	s := rpc.NewServer()
	if err := s.RegisterName("Host", a); err != nil {
		return 0, err
	}
	const sock = "v"
	l, err := net.Listen("unix", fmt.Sprintf("%s_%d", sock, hostSidePort))
	if err != nil {
		return 0, err
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go s.ServeConn(c)
		}
	}()
	memory, err := guestMemory()
	if err != nil {
		return 0, err
	}
	close(started)
	var console bytes.Buffer
	vm, err := start(guestConfig{dir: dir, kernel: filepath.Join(Kit(), "Image"), initrd: initrd, disk: disk, sock: sock,
		memory: memory, cpus: min(runtime.NumCPU(), 32)}, &console)
	if err != nil {
		return 0, fmt.Errorf("start the guest: %w", err)
	}
	gone := make(chan error, 1)
	go func() { gone <- vm.Wait() }()
	defer vm.Process.Kill()
	go holds(filepath.Join(saves, contract.CheckpointPause), vm.Process)

	said := ""
	var asked time.Time
	for {
		select {
		case <-stops:
			if asked.IsZero() {
				asked = time.Now()
				a.freeze <- true
			}
		case s := <-a.tell:
			switch s.Kind {
			case "up":
				if resumed {
					fmt.Fprintf(stderr, "myce: carried on here from save %d in %.1fs (unpacking %.1fs)\n", last, time.Since(began).Seconds(), unpacked.Seconds())
				}
			case "say":
				fmt.Fprintln(stderr, "myce:", s.Text)
			case "stays":
				asked = time.Time{}
				if s.Text != said {
					said = s.Text
					fmt.Fprintln(stderr, "myce: can't move this command: "+s.Text+"; it keeps running here")
				}
				if err := os.WriteFile(filepath.Join(saves, contract.CheckpointRefused), []byte(s.Text), 0o600); err != nil {
					return 0, err
				}
			case "done":
				if s.Text != "" {
					fmt.Fprintln(stderr, "myce:", s.Text)
				}
				return s.Code, nil
			case "frozen":
				if err := <-gone; err != nil {
					return 0, fmt.Errorf("the guest did not close cleanly: %w", err)
				}
				froze := time.Since(asked)
				n, err := keep(saves, disk, last+1, asked)
				if err != nil {
					return 0, fmt.Errorf("save the frozen command: %w", err)
				}
				fmt.Fprintf(stderr, "myce: frozen in %.1fs and saved (%.0f MiB) in %.1fs\n", froze.Seconds(), float64(n)/(1<<20), (time.Since(asked) - froze).Seconds())
				return moved, nil
			}
		case err := <-gone:
			select { // its last word can arrive with its end
			case s := <-a.tell:
				a.tell <- s
				gone <- err
				continue
			default:
			}
			return 0, fmt.Errorf("the guest stopped: %v\n%s", err, tailOf(console.Bytes()))
		}
	}
}

const moved = 75 // stopped, to be carried on

func tailOf(b []byte) []byte { return b[max(0, len(b)-4000):] }

const hostSidePort = 6000

func (a *hostAPI) Boot(_ int, b *Boot) error {
	*b = a.boot
	b.Now = time.Now().UnixNano()
	return nil
}
func (a *hostAPI) Order(_ int, freeze *bool) error { *freeze = <-a.freeze; return nil }
func (a *hostAPI) Tell(s State, _ *int) error      { a.tell <- s; return nil }

// The rest is home's to answer.
func (a *hostAPI) List(d string, l *Listing) error { return a.home.Call("Home.List", d, l) }
func (a *hostAPI) Read(q ReadReq, b *[]byte) error { return a.home.Call("Home.Read", q, b) }
func (a *hostAPI) Out(q OutReq, n *int) error      { return a.home.Call("Home.Out", q, n) }
func (a *hostAPI) Put(q PutReq, n *int) error      { return a.home.Call("Home.Put", q, n) }
func (a *hostAPI) Finish(e End, n *int) error      { return a.home.Call("Home.Finish", e, n) }

// --- saves, in the layout every resumable job uses (docs/files.md) ---

type marker struct {
	Protocol string `json:"protocol"`
	Myce     struct {
		Generation  int64                 `json:"generation"`
		SaveSeconds float64               `json:"save_seconds"`
		Files       contract.FileManifest `json:"files"`
	} `json:"myce_checkpoint"`
}

func restore(saves, disk string) (int64, bool, error) {
	b, err := os.ReadFile(filepath.Join(saves, contract.CheckpointMarker))
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	var m marker
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if err != nil {
		return 0, false, err
	}
	f, err := os.Open(filepath.Join(saves, fmt.Sprintf("generation-%d", m.Myce.Generation), contract.CheckpointProgramFile))
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	return m.Myce.Generation, true, unpack(f, disk)
}

func keep(saves, disk string, n int64, asked time.Time) (int64, error) {
	rel := fmt.Sprintf("generation-%d", n)
	at := filepath.Join(saves, rel, contract.CheckpointProgramFile)
	if err := os.MkdirAll(filepath.Dir(at), 0o700); err != nil {
		return 0, err
	}
	f, err := os.OpenFile(at, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	h := sha256.New()
	c := &counter{}
	if err := pack(disk, io.MultiWriter(f, h, c)); err != nil {
		return 0, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return 0, err
	}
	var m marker
	m.Protocol = contract.CheckpointProtocolFiles
	m.Myce.Generation, m.Myce.SaveSeconds = n, time.Since(asked).Seconds()
	m.Myce.Files = contract.FileManifest{rel + "/" + contract.CheckpointProgramFile: {SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: c.n}}
	b, err := json.Marshal(m)
	if err != nil {
		return 0, err
	}
	tmp := filepath.Join(saves, contract.CheckpointMarker+".tmp")
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return 0, err
	}
	return c.n, os.Rename(tmp, filepath.Join(saves, contract.CheckpointMarker))
}

type counter struct{ n int64 }

func (c *counter) Write(b []byte) (int, error) { c.n += int64(len(b)); return len(b), nil }

// blank lays out an empty disk. The kit holds it ready formatted.
func blank(disk string) error {
	f, err := os.Open(filepath.Join(Kit(), "blank.zst"))
	if err != nil {
		return err
	}
	defer f.Close()
	return unpack(f, disk)
}

// initrd is home's own myce as the guest's only program, with CRIU beside it.
func (a *hostAPI) initrd(dir string) (string, error) {
	at := filepath.Join(dir, "initrd")
	out, err := os.Create(at)
	if err != nil {
		return "", err
	}
	defer out.Close()
	bin, size, err := a.program()
	if err != nil {
		return "", err
	}
	defer bin.Close()
	entry := func(name string, mode, size int64) {
		fmt.Fprintf(out, "070701%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%s\x00", 0, mode, 0, 0, 1, 0, size, 0, 0, 0, 0, len(name)+1, 0, name)
		pad(out)
	}
	entry("dev", 0o40755, 0)
	entry("init", 0o100755, size)
	if _, err := io.Copy(out, bin); err != nil {
		return "", err
	}
	pad(out)
	entry("TRAILER!!!", 0, 0)
	extra, err := os.Open(filepath.Join(Kit(), "criu.cpio"))
	if err != nil {
		return "", err
	}
	defer extra.Close()
	_, err = io.Copy(out, extra)
	return at, err
}

func pad(f *os.File) {
	n, _ := f.Seek(0, io.SeekCurrent)
	f.Write(make([]byte, (4-n%4)%4))
}

// program is home's linux myce, fetched once and kept by its digest.
func (a *hostAPI) program() (*os.File, int64, error) {
	var sum string
	if err := a.home.Call("Home.Digest", 0, &sum); err != nil {
		return nil, 0, err
	}
	dir, err := os.UserCacheDir()
	if err != nil {
		dir = os.TempDir()
	}
	at := filepath.Join(dir, "mycelium-guest", sum)
	if f, err := os.Open(at); err == nil {
		s, err := f.Stat()
		return f, s.Size(), err
	}
	if err := os.MkdirAll(filepath.Dir(at), 0o700); err != nil {
		return nil, 0, err
	}
	t, err := os.CreateTemp(filepath.Dir(at), "get-")
	if err != nil {
		return nil, 0, err
	}
	defer os.Remove(t.Name())
	h := sha256.New()
	for off := int64(0); ; {
		var b []byte
		if err := a.home.Call("Home.Program", off, &b); err != nil {
			return nil, 0, err
		}
		if len(b) == 0 {
			break
		}
		h.Write(b)
		if _, err := t.Write(b); err != nil {
			return nil, 0, err
		}
		off += int64(len(b))
	}
	if hex.EncodeToString(h.Sum(nil)) != sum {
		return nil, 0, errors.New("home's program changed while being fetched")
	}
	if err := errors.Join(t.Close(), os.Rename(t.Name(), at)); err != nil {
		return nil, 0, err
	}
	f, err := os.Open(at)
	if err != nil {
		return nil, 0, err
	}
	s, err := f.Stat()
	return f, s.Size(), err
}

type guestConfig struct {
	dir, kernel, initrd, disk, sock string
	memory                          int64 // MiB
	cpus                            int
}

func (g guestConfig) cmdline(console string) string {
	return "console=" + console + " quiet panic=1 rdinit=/init arm64.nopauth random.trust_cpu=on ipv6.disable=1 -- carry" // the engine's guest starts from the same binary
}

// guestMemory is a ceiling, not a claim: the guest takes what the command uses.
// What is free now is the most it may take, or files it has read could fill the machine.
func guestMemory() (int64, error) {
	if n, err := strconv.ParseInt(os.Getenv("MYCE_GUEST_MB"), 10, 64); err == nil {
		return n, nil
	}
	free, total, err := probe.FreeRAM()
	return int64(max(min(free, total*3/4), 1<<30) >> 21 << 1), err
}

// Ready says why this computer can't hold a movable command, or "".
func Ready() string {
	for _, f := range []string{"Image", "criu.cpio", "blank.zst", Tool} {
		if _, err := os.Stat(filepath.Join(Kit(), f)); err != nil {
			return "the guest's " + f + " is missing"
		}
	}
	return ready()
}
