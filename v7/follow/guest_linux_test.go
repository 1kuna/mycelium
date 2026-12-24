package follow

import (
	"os"
	"testing"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// Only what is collected comes back, looking as the job left it.
func TestBring(t *testing.T) {
	work, back := t.TempDir(), t.TempDir()
	write(t, back+"/in.txt", "input")
	write(t, back+"/gone.txt", "stale")
	write(t, back+"/dir/old", "stale")
	write(t, work+"/out.txt", "result")
	write(t, work+"/big.o", "scrap")
	write(t, work+"/in.txt", "changed")
	write(t, work+"/dir/a", "a")
	write(t, work+"/dir/deep/b", "b")
	if err := os.Symlink("/etc/passwd", work+"/link"); err != nil {
		t.Fatal(err)
	}
	if err := bring(work, work, back, []string{"out.txt", "in.txt", "gone.txt", "dir/", "link", "*.none"}, os.Getuid()); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{"/out.txt": "result", "/in.txt": "changed", "/dir/a": "a", "/dir/deep/b": "b"} {
		if b, err := os.ReadFile(back + p); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
	for _, p := range []string{"/gone.txt", "/dir/old", "/big.o"} {
		if _, err := os.Lstat(back + p); err == nil {
			t.Errorf("%s is there", p)
		}
	}
	if l, err := os.Readlink(back + "/link"); err != nil || l != "/etc/passwd" {
		t.Errorf("a link must stay one, so the worker refuses it: %q, %v", l, err)
	}
	write(t, work+"/Out.txt", "other") // this disk tells them apart, so both come
	if err := bring(work, work, back, []string{"*.txt"}, os.Getuid()); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{"/out.txt": "result", "/Out.txt": "other"} {
		if b, err := os.ReadFile(back + p); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
}

// The guest looks as root into what the job closed to itself. The worker has
// to find that as closed as it would be without a guest.
func TestWhatAJobClosesStaysClosed(t *testing.T) {
	if !asRoot(t) {
		return
	}
	work, back := t.TempDir(), t.TempDir()
	write(t, work+"/run1/out", "a")
	write(t, work+"/shut/out", "b")
	write(t, work+"/all/shut/out", "b")
	for _, p := range []string{"/shut", "/all/shut"} {
		if err := os.Chmod(work+p, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"", "/run1", "/shut", "/all", "/all/shut"} {
		if err := os.Chown(work+p, 1000, 1000); err != nil {
			t.Fatal(err)
		}
	}
	if err := bring(work, work, back, []string{"*/out", "all/"}, 1000); err != nil {
		t.Fatal(err)
	}
	if body.Lstat(back+"/run1/out") == nil || body.Lstat(back+"/shut") != nil {
		t.Error("a glob looked into a closed folder")
	}
	if m := body.Lstat(back + "/all/shut"); m == nil || m.Mode&0o777 != 0 || body.Lstat(back+"/all/shut/out") != nil {
		t.Errorf("a closed folder came back open: %+v", m)
	}
}

// A guest throws away what a job writes outside its own folders, so one that asked to run
// unsandboxed belongs on the machine itself.
func TestAnUnsandboxedJobStaysOnTheMachine(t *testing.T) {
	r := &Runner{Runner: &runtime.Runner{}, Lanes: Lanes{&Lane{Arch: "arm64"}}}
	lent := cause("donor_lost", "no attached machine has the tools of this system now").Error()
	for _, isolation := range []string{"", "unsandboxed"} {
		err := func() (err error) {
			defer func() { _ = recover() }() // the bare runner has nothing to start it with
			_, err = r.Start(t.Context(), contract.ProcessSpec{Command: []string{"true"}, Isolation: isolation, Save: t.TempDir(),
				Target: contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}})
			return err
		}()
		if guest := err != nil && err.Error() == lent; guest != (isolation == "") {
			t.Errorf("isolation %q: in a guest: %v (%v)", isolation, guest, err)
		}
	}
}
