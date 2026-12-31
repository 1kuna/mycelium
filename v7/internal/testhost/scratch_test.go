//go:build darwin || linux

package testhost

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// The test binary also plays a test run that is killed partway.
func TestMain(m *testing.M) {
	if os.Getenv("TESTHOST_RUN") != "" {
		if _, err := scratch(os.TempDir()); err != nil {
			panic(err)
		}
		locked := filepath.Join(os.TempDir(), "read-only")
		if err := os.MkdirAll(filepath.Join(locked, "data"), 0700); err != nil {
			panic(err)
		}
		if err := os.Chmod(locked, 0500); err != nil {
			panic(err)
		}
		os.Stdout.WriteString(os.TempDir() + "\n")
		io.Copy(io.Discard, os.Stdin) // until killed, or the parent exits
		return
	}
	os.Exit(Run(m))
}

func TestTempDirUsesSuiteScratch(t *testing.T) {
	dir, suite := t.TempDir(), os.TempDir()
	relative, err := filepath.Rel(suite, dir)
	if err != nil || !filepath.IsLocal(relative) {
		t.Fatalf("test fixture %q is outside suite scratch %q", dir, suite)
	}
}

func TestNextRunClearsOnlyKilledRuns(t *testing.T) {
	temp := t.TempDir()
	t.Cleanup(func() { remove(temp) })
	start := func() (*exec.Cmd, string) {
		run := exec.Command(os.Args[0])
		run.Env = append(os.Environ(), "TESTHOST_RUN=1", "TMPDIR="+temp)
		out, err := run.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run.StdinPipe(); err != nil {
			t.Fatal(err)
		}
		if err := run.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { run.Process.Kill(); run.Wait() })
		dir, err := bufio.NewReader(out).ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return run, dir[:len(dir)-1]
	}
	killed, abandoned := start()
	_, live := start()
	if _, err := os.Stat(abandoned); err != nil {
		t.Fatalf("a second run removed a live run's folder: %v", err)
	}
	killed.Process.Kill()
	killed.Wait()
	start()
	if _, err := os.Stat(abandoned); !os.IsNotExist(err) {
		t.Errorf("a killed run's folder survived the next run: %v", err)
	}
	if _, err := os.Stat(filepath.Join(live, "read-only", "data")); err != nil {
		t.Errorf("the next run touched a live run's folder: %v", err)
	}
}
