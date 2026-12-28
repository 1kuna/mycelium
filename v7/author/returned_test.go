package author

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestUnpackManyHardLinks(t *testing.T) {
	const child = "MYCE_TEST_UNPACK_HARD_LINKS"
	const links = 256
	if archive := os.Getenv(child); archive != "" {
		out := t.TempDir()
		names, _, err := Unpack(archive, out)
		if err != nil || len(names) != links+1 {
			t.Fatalf("unpacked %d files, want %d: %v", len(names), links+1, err)
		}
		for _, name := range names {
			if data, err := os.ReadFile(filepath.Join(out, name)); err != nil || string(data) != "result" {
				t.Fatalf("%s: %q, %v", name, data, err)
			}
		}
		return
	}
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	if err := tw.WriteHeader(&tar.Header{Name: "output", Mode: 0644, Size: 6}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("result")); err != nil {
		t.Fatal(err)
	}
	for i := range links {
		if err := tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("linked-%d", i), Linkname: "output", Typeflag: tar.TypeLink, Mode: 0644}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), WrittenFiles)
	if err := os.WriteFile(archive, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	// Limit only the child so a failure can't interrupt other Go tests.
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `ulimit -n 64 && exec "$@"`, "sh", os.Args[0], "-test.run=^TestUnpackManyHardLinks$")
	cmd.Env = append(os.Environ(), child+"="+archive)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestProjectReturnSizes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		outputs       []string
		script        string
		want, notices []string
		exit          int
	}{
		{"named", []string{"summary"}, "echo ok > summary; echo log > log; python3 -c 'open(\"huge file\", \"wb\").truncate(3<<30)'",
			[]string{"log", "summary"}, []string{"3221225472 bytes", "--output 'huge file'"}, 0},
		{"failure", []string{"summary"}, "echo ok > summary; python3 -c 'open(\"extra\", \"wb\").truncate(3<<30)'; exit 3",
			[]string{"summary"}, []string{"attempts/example-2/work/", "--output extra"}, 3},
		{"aggregate", []string{"out/", "*.json"}, "mkdir out; for f in out/data report.json edit lock a b; do printf 12345678 > \"$f\"; done; echo 123456789 > c; echo x > log",
			[]string{"a", "b", "edit", "lock", "log", "out/data", "report.json"}, []string{"--output c"}, 0},
		{"unnamed", nil, "printf 1234567890123456789 > result", []string{"result"}, []string{"Returning 19 bytes"}, 0},
		{"newline", []string{"log"}, "echo ok > log; echo 12345678901234567890 > 'a\nb'", []string{"log"}, []string{`'a\nb'`}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work := t.TempDir()
			writeFiles(t, work, map[string]string{"edit": "before", "lock": "before"})
			argv := returnFiles([]string{"sh", "-c", tc.script}, tc.outputs, nil, tc.outputs)
			if tc.name == "aggregate" || tc.name == "unnamed" || tc.name == "newline" {
				argv[2] = strings.Replace(argv[2], fmt.Sprint(ExtraMiB<<20), "18", 1)
			}
			cmd := exec.Command(argv[0], argv[1:]...)
			cmd.Dir = work
			cmd.Env = append(os.Environ(), "MYCE_JOB_ID=example", "MYCE_ATTEMPT=2")
			log, err := cmd.CombinedOutput()
			if cmd.ProcessState.ExitCode() != tc.exit {
				t.Fatalf("%v: %s", err, log)
			}
			archive := filepath.Join(work, WrittenFiles)
			if info, err := os.Stat(archive); err != nil || info.Size() > 1<<20 {
				t.Fatalf("unexpected archive %v: %v", info, err)
			}
			names, left, err := Unpack(archive, t.TempDir())
			if err != nil || !slices.Equal(names, tc.want) {
				t.Fatalf("returned %q, want %q: %v", names, tc.want, err)
			}
			if tc.name == "newline" && (len(left) != 1 || bytes.Count(log, []byte("\n")) != 1 || bytes.Contains(log, []byte("with --output"))) {
				t.Fatalf("broken rerun hint: %q, %q", log, left)
			}
			for _, notice := range tc.notices {
				if !strings.Contains(string(log), notice) || !strings.Contains(strings.Join(left, "\n"), notice) {
					t.Errorf("missing %q in log %q or result %q", notice, log, left)
				}
			}
		})
	}
}

func TestReturnNoticesGroupOmissions(t *testing.T) {
	work := t.TempDir()
	script := `echo ok > log; mkdir 'big folder'
python3 -c 'for i in range(100): open("big folder/%03d" % i, "wb").truncate(2)'`
	argv := returnFiles([]string{"sh", "-c", script}, []string{"log"}, nil, []string{"log"})
	argv[2] = strings.Replace(argv[2], fmt.Sprint(ExtraMiB<<20), "100", 1)
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = work
	log, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, log)
	}
	// 50 fit. List 5 individually, then one folder covering the other 45.
	names, left, err := Unpack(filepath.Join(work, WrittenFiles), t.TempDir())
	if err != nil || len(names) != 51 || len(left) != ShortListLength+1 {
		t.Fatalf("names %d, notices %q: %v", len(names), left, err)
	}
	for _, report := range []string{string(log), strings.Join(left, "\n")} {
		if strings.Count(report, "--output ") != ShortListLength+1 ||
			!strings.Contains(report, "45 more files in 'big folder/' (90 bytes)") ||
			!strings.Contains(report, "--output 'big folder/'") {
			t.Fatalf("unbounded or inaccurate report: %s", report)
		}
	}
}

func TestReturnSizeCheckIsOptional(t *testing.T) {
	real, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	const interrupt = `if [ "$3" = -c ]; then exec "$REAL" "$@"; fi
sed '/dst.write(file/a\
                open(os.environ["INTERRUPTED"], "w").close(); raise SystemExit(1)
' | "$REAL" "$@"`
	for _, tc := range []struct {
		name, launcher string
		another        bool
	}{
		{"broken launcher", "exit 1", false},
		{"later interpreter", "exit 1", true},
		{"interrupted selection", interrupt, false},
		{"masked interruption", interrupt + " | cat", false},
		{"discarded stdout", `exec "$REAL" "$@" >/dev/null`, false},
		{"empty launcher", "exit 0", false},
		{"partial sort", `exec "$REAL" "$@"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin := t.TempDir()
			for _, tool := range strings.Fields("mkdir git mktemp find xargs sh sort head tar sed cat") {
				if tool == "sort" && tc.name == "partial sort" {
					if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\ncat >/dev/null; printf './log\\0'; exit 1\n"), 0755); err != nil {
						t.Fatal(err)
					}
					continue
				}
				path, err := exec.LookPath(tool)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(bin, "python3"), []byte("#!/bin/sh\n"+tc.launcher+"\n"), 0755); err != nil {
				t.Fatal(err)
			}
			path := bin
			if tc.another {
				path += ":" + os.Getenv("PATH")
			}
			work := t.TempDir()
			argv := returnFiles([]string{"sh", "-c", "echo ok > log; echo small > extra; echo 12345678901234567890 > large"}, []string{"log"}, nil, []string{"log"})
			argv[2] = strings.Replace(argv[2], fmt.Sprint(ExtraMiB<<20), "18", 1)
			cmd := exec.Command(argv[0], argv[1:]...)
			cmd.Dir = work
			marker := filepath.Join(bin, "interrupted")
			cmd.Env = append(os.Environ(), "PATH="+path, "REAL="+real, "INTERRUPTED="+marker)
			log, err := cmd.CombinedOutput()
			if tc.name == "partial sort" {
				if _, statErr := os.Stat(filepath.Join(work, WrittenFiles)); err == nil || !os.IsNotExist(statErr) || !strings.Contains(string(log), "could not collect") {
					t.Fatalf("partial list used or failure hidden: %v, archive: %v, log: %s", err, statErr, log)
				}
				return
			}
			if err != nil {
				t.Fatalf("%v: %s", err, log)
			}
			names, left, err := Unpack(filepath.Join(work, WrittenFiles), t.TempDir())
			if strings.HasPrefix(tc.launcher, interrupt) {
				if _, err := os.Stat(marker); err != nil {
					t.Fatal("the selector never reached its first write")
				}
			}
			want := []string{"extra", "large", "log"}
			note := "Returning all project files"
			if tc.another || tc.name == "discarded stdout" {
				want = []string{"extra", "log"}
				note = "--output large"
			}
			if err != nil || !slices.Equal(names, want) || len(left) != 1 || !strings.Contains(left[0], note) || !strings.Contains(string(log), note) || bytes.Count(log, []byte("\n")) != 1 {
				t.Fatalf("returned %q, notices %q, log %q: %v", names, left, log, err)
			}
		})
	}
}

// Simulate a second trial losing the connection while the first is already
// unpacked. Even staging every file must only pick up the user's own fixture.
func TestReturnStaysOutsideGitUntilVerified(t *testing.T) {
	dir, run := checkout(t, map[string]string{"tracked": "ok"})
	writeFiles(t, dir, map[string]string{"fixtures/.myce-result-expected/data": "fixture"})
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "answer", Size: 3, Mode: 0600}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	lost := errors.New("connection lost")
	streams := Archives{
		"a": func(w io.Writer) error { _, err := w.Write(buf.Bytes()); return err },
		"b": func(w io.Writer) error {
			cmd := exec.Command("git", "-C", dir, "add", "-A")
			if err := cmd.Run(); err != nil {
				return err
			}
			return lost
		},
	}
	if _, err := Receive(t.Context(), "", streams, dir, false); !errors.Is(err, lost) {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(run("ls-files")); got != "fixtures/.myce-result-expected/data\ntracked" {
		t.Fatalf("staged %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "a", "answer")); !os.IsNotExist(err) {
		t.Fatalf("published failed trial: %v", err)
	}
}

func TestReturnAcrossVolumes(t *testing.T) {
	other, err := os.MkdirTemp("/dev/shm", "myce-test-")
	if err != nil {
		t.Skip("no second writable volume")
	}
	defer os.RemoveAll(other)
	stage := t.TempDir()
	writeFiles(t, stage, map[string]string{"sub/answer": "complete", "probe": "test"})
	if os.Rename(filepath.Join(stage, "probe"), filepath.Join(other, "probe")) == nil {
		t.Skip("same volume")
	}
	writeFiles(t, other, map[string]string{"sub/answer": "previous"})
	if err := publishReturns(stage, other, map[string][]string{"sub/answer": {""}}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(other, "sub", "answer")); err != nil || string(got) != "complete" {
		t.Fatalf("got %q %v", got, err)
	}
}
