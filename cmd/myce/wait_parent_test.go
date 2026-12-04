package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"mycelium/internal/cli"
)

func TestWaitParentProcessHelper(t *testing.T) {
	mode := os.Getenv("MYCE_PARENT_TEST_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("MYCE_PARENT_TEST_DIR")
	if mode == "parent" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestWaitParentProcessHelper$")
		cmd.Env = append(os.Environ(), "MYCE_PARENT_TEST_MODE=child")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(filepath.Join(dir, "release")); err == nil {
				_ = cmd.Process.Release()
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("child never read job")
	}
	auth := []string{"--queue", os.Getenv("MYCE_PARENT_TEST_QUEUE"), "--token", "fixture"}
	args := append([]string{"wait"}, append(auth, "job", "--timeout", "5s")...)
	if os.Getenv("MYCE_PARENT_TEST_COMMAND") == "run" {
		args = append([]string{"run"}, append(auth, "--", "true")...)
	}
	err := cli.Run(args)
	// Publish only complete contents; the parent reads as soon as exit exists.
	exit := filepath.Join(dir, "exit")
	if e := os.WriteFile(exit+".tmp", []byte(strconv.Itoa(cli.ExitStatus(err))), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Rename(exit+".tmp", exit); e != nil {
		t.Fatal(e)
	}
}
func TestWaitExitsAfterRealParentExit(t *testing.T) { testObserverParentExit(t, "wait") }
func TestRunExitsAfterRealParentExit(t *testing.T)  { testObserverParentExit(t, "run") }
func testObserverParentExit(t *testing.T, command string) {
	dir := t.TempDir()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/jobs/job/logs":
			io.WriteString(w, `[]`)
		case "POST /api/wait":
			if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
				t.Error(err)
			}
			io.WriteString(w, `{"jobs":[{"id":"job","state":"running","revision":1,"spec":{}}]}`)
		case "POST /api/jobs":
			io.WriteString(w, `{"id":"job","state":"running"}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	parent := exec.Command(os.Args[0], "-test.run=^TestWaitParentProcessHelper$")
	parent.Env = append(os.Environ(), "MYCE_PARENT_TEST_COMMAND="+command, "MYCE_PARENT_TEST_MODE=parent", "MYCE_PARENT_TEST_DIR="+dir, "MYCE_PARENT_TEST_QUEUE="+server.URL)
	if out, err := parent.CombinedOutput(); err != nil {
		t.Fatalf("parent helper: %v %s", err, out)
	}
	deadline := time.Now().Add(7 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(filepath.Join(dir, "exit")); err == nil {
			expected := 4
			if command == "run" {
				expected = cli.RunDetachedExit
			}
			if string(data) != strconv.Itoa(expected) {
				t.Fatalf("orphan exit code %s, want %d", data, expected)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("wait did not exit after its real parent died")
}
