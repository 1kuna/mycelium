package body

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	Reexec()
	os.Exit(m.Run())
}

// here is this machine as a home.
type here struct{}

func (here) List(d string) (*Listing, error) {
	es, err := os.ReadDir(d)
	if err != nil {
		return &Listing{Err: int(syscall.ENOENT)}, nil
	}
	l := &Listing{Ents: map[string]*Meta{}}
	for _, e := range es {
		l.Ents[e.Name()] = Lstat(filepath.Join(d, e.Name()))
	}
	return l, nil
}

func (here) Place(p, _ string) (string, error) { return p, nil }

// asRoot says whether this test is root. Where it may become root it runs the
// test again that way, and passes or fails with it.
func asRoot(t *testing.T) bool {
	if os.Getuid() == 0 {
		return true
	}
	if os.Getenv("CI") != "true" {
		t.Skip("mounting takes root")
	}
	out, err := exec.Command("sudo", "-n", os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$").CombinedOutput()
	if t.Logf("%s", out); err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatal("as root: ", err)
	}
	return false
}

func TestAJobSeesHomeAndChangesNothingThere(t *testing.T) {
	if !asRoot(t) {
		return
	}
	room, work := t.TempDir(), t.TempDir()
	if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
		t.Skip(err)
	}
	defer syscall.Unmount(room, syscall.MNT_DETACH)
	if err := os.WriteFile(work+"/in", []byte("from home\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(work+"/pipe", 0o600); err != nil {
		t.Fatal(err)
	}
	v, err := Mount(room, here{})
	if err != nil {
		t.Skip(err)
	}
	defer v.Close(room)
	run := func(script string, signal syscall.Signal) (string, Ending) {
		var out strings.Builder
		e := v.Run(room, Child{Path: "sh", Argv: []string{"sh", "-c", script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: work, Umask: 0o022, Host: "there",
			Emit: func(o Out) { out.Write(o.Data) },
			Started: func(send func(syscall.Signal)) {
				if signal != 0 {
					time.AfterFunc(300*time.Millisecond, func() { send(signal) })
				}
			}})
		return out.String(), e
	}
	if out, e := run("cat in; uname -n; echo changed >in; echo made >out; sleep 60 & exit 3", 0); out != "from home\nthere\n" || e.Code != 3 || e.Signal != 0 || e.Why != "" {
		t.Errorf("%q, %+v", out, e)
	}
	if out, e := run("trap 'echo saved; exit 4' TERM; sleep 60 & wait", syscall.SIGTERM); out != "saved\n" || e.Code != 4 {
		t.Errorf("a stop did not reach it: %q, %+v", out, e)
	}
	if _, e := run("kill -9 $$", 0); e.Code != 137 || e.Signal != 9 || e.Why != "" {
		t.Errorf("%+v", e)
	}
	if b, _ := os.ReadFile(work + "/in"); string(b) != "from home\n" || Lstat(work+"/out") != nil {
		t.Errorf("home changed: %q", b)
	}
	if b, _ := os.ReadFile(room + "/m" + work + "/out"); string(b) != "made\n" {
		t.Errorf("what it made is not in the view: %q", b)
	}
	if opened, _ := v.Seen(); len(opened) == 0 {
		t.Error("nothing says what it opened")
	}
	if _, e := run("cat pipe", 0); e.Why == "" {
		t.Error("a pipe that nobody here writes to was taken for an answer")
	}
}

// A long job may open the same files millions of times. What the view
// remembers of that must not grow with it.
func TestOpenedFilesAreRememberedOnce(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	v := &View{home: here{}}
	for range 100 {
		f, err := v.open(p, "")
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	if n, _ := v.Seen(); len(n) != 1 {
		t.Errorf("one file is remembered %d times", len(n))
	}
}

type keepsBack struct{ here }

func (keepsBack) List(d string) (*Listing, error) {
	if d == "/mnt" {
		return &Listing{Closed: []string{"data"}}, nil
	}
	return here{}.List(d)
}

// What home has and doesn't show is never taken for something that isn't there.
func TestWhatIsKeptBackEndsTheJob(t *testing.T) {
	if !asRoot(t) {
		return
	}
	for script, closed := range map[string]bool{"cat /mnt/data || true": true, "ls /mnt": true, "cat /mnt/none || true": false, "ls / >/dev/null": false} {
		room := t.TempDir()
		if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
			t.Skip(err)
		}
		defer syscall.Unmount(room, syscall.MNT_DETACH)
		v, err := Mount(room, keepsBack{})
		if err != nil {
			t.Skip(err)
		}
		defer v.Close(room)
		e := v.Run(room, Child{Path: "sh", Argv: []string{"sh", "-c", script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: "/", Umask: 0o022, Host: "there",
			Emit: func(Out) {}, Started: func(func(syscall.Signal)) {}})
		if e.Closed != closed || (e.Why != "") != closed {
			t.Errorf("%s: %+v", script, e)
		}
	}
}
