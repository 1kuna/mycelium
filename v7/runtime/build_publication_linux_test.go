package runtime

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
	"mycelium/v7/localfs"
)

func TestBuildPublicationCopierExitsWhenWorkerDies(t *testing.T) {
	if source := os.Getenv("MYCE_TEST_PUBLICATION_SOURCE"); source != "" {
		r := &Runner{}
		err := r.CopyBuildPublication(t.Context(), 1, filepath.Join(filepath.Dir(source), "staging"), source, nil, func(_ int64, _ func() (bool, error)) (bool, error) {
			children, err := os.ReadFile(fmt.Sprintf("/proc/self/task/%d/children", unix.Gettid()))
			if err != nil {
				return false, err
			}
			var pid int
			if _, err := fmt.Sscan(string(children), &pid); err != nil {
				return false, err
			}
			// Pause during publication with the staging file open. The
			// copier must exit even if it cannot read the closed pipe.
			if err := unix.Kill(pid, unix.SIGSTOP); err != nil {
				return false, err
			}
			fmt.Println(pid)
			_, err = io.Copy(io.Discard, os.Stdin)
			return false, err
		})
		t.Fatalf("worker reached the end of publication: %v", err)
	}
	source := filepath.Join(t.TempDir(), "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "payload"), []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	worker := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBuildPublicationCopierExitsWhenWorkerDies$")
	worker.Env = append(os.Environ(), "MYCE_TEST_PUBLICATION_SOURCE="+source)
	worker.Stderr = os.Stderr
	in, err := worker.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := worker.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { worker.Process.Kill(); worker.Wait() }()
	var pid int
	if _, err := fmt.Fscan(out, &pid); err != nil {
		t.Fatal(err)
	}
	child, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		unix.Kill(pid, unix.SIGKILL)
		t.Fatal(err)
	}
	defer unix.Close(child)
	defer unix.PidfdSendSignal(child, unix.SIGKILL, nil, 0)
	if err := worker.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	n, err := unix.Poll([]unix.PollFd{{Fd: int32(child), Events: unix.POLLIN}}, 5000)
	for err == unix.EINTR { // the worker's exit signals this process too
		n, err = unix.Poll([]unix.PollFd{{Fd: int32(child), Events: unix.POLLIN}}, 5000)
	}
	if err != nil || n != 1 {
		t.Fatalf("copier still holds the source after its worker died: poll = %d, %v", n, err)
	}
}

func TestBuildPublicationCopy(t *testing.T) {
	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "python.cfg"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "payload"), []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("payload", filepath.Join(source, "link")); err != nil {
		t.Fatal(err)
	}
	r := &Runner{cfg: Config{Slice: testSlice()}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	const newConfig = "relocated"
	replacements := map[string][]byte{"python.cfg": []byte(newConfig)}
	dst := filepath.Join(t.TempDir(), "published")
	slice := r.host.(linuxHost).slice
	weighted := false
	if slice != "" {
		_, err := os.Stat(filepath.Join(slice, workerLeaf, "io.weight"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		weighted = err == nil
	}
	var charged int64
	err := r.CopyBuildPublication(t.Context(), 2, dst, source, replacements, func(size int64, allocate func() (bool, error)) (bool, error) {
		if weighted {
			group := filepath.Join(slice, "env-volume-io-2")
			weight, err := os.ReadFile(filepath.Join(group, "io.weight"))
			if err != nil || strings.TrimSpace(string(weight)) != "default 2" {
				t.Errorf("publication weight = %q, %v", weight, err)
			}
			members, err := os.ReadFile(filepath.Join(group, "cgroup.procs"))
			if err != nil || len(strings.Fields(string(members))) != 1 {
				t.Errorf("expected running publication child in its weighted group, got %q, %v", members, err)
			}
		}
		ok, err := allocate()
		if ok {
			charged += size
		}
		return ok, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"python.cfg": newConfig, "payload": "payload", "link": "payload"} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || string(got) != want {
			t.Errorf("published %s = %q, %v", name, got, err)
		}
	}
	if target, err := os.Readlink(filepath.Join(dst, "link")); err != nil || target != "payload" {
		t.Errorf("published symlink = %q, %v", target, err)
	}
	probe, err := os.CreateTemp(t.TempDir(), "preallocation")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if supported, err := localfs.Preallocate(probe, 4096); err != nil {
		t.Fatal(err)
	} else if supported && charged != int64(len(newConfig)+len("payload")) {
		t.Errorf("charged %d bytes instead of the copied payload sizes", charged)
	}

	refused := filepath.Join(t.TempDir(), "refused")
	err = r.CopyBuildPublication(t.Context(), 2, refused, source, replacements, func(int64, func() (bool, error)) (bool, error) {
		return false, syscall.ENOSPC
	})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reservation refusal = %v, want ENOSPC", err)
	}
	if info, err := os.Stat(filepath.Join(refused, "payload")); err != nil || info.Size() != 0 {
		t.Fatalf("refused publication wrote the payload: %v, %v", info, err)
	}
}
