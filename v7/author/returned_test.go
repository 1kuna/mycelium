package author

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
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
			dest := filepath.Join(out, name)
			if data, err := os.ReadFile(dest); err != nil || string(data) != "result" {
				t.Fatalf("%s: %q, %v", name, data, err)
			}
			if info, err := os.Stat(dest); err != nil || info.Mode()&0111 == 0 {
				t.Fatalf("%s lost executable mode: %v", name, err)
			}
		}
		return
	}
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	if err := tw.WriteHeader(&tar.Header{Name: "output", Mode: 0755, Size: 6}); err != nil {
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

func TestLandReturnedCaseAliases(t *testing.T) {
	work := t.TempDir()
	if err := os.WriteFile(filepath.Join(work, "CaseProbe"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(work, "caseprobe")); errors.Is(err, fs.ErrNotExist) {
		t.Skip("requires a case-insensitive filesystem")
	} else if err != nil {
		t.Fatal(err)
	}
	dir, _ := checkout(t, map[string]string{".gitignore": ".mycelium/\n"})
	ctx := t.Context()
	_, sent, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	receipts := filepath.Join(".mycelium", "receipts", "fixture")
	if err := os.MkdirAll(receipts, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(receipts, "receipt.json"), receipt{JobID: "fixture", Source: sent}); err != nil {
		t.Fatal(err)
	}
	command := []string{"sh", "-c", "mkdir build; printf result > build/report.txt"}
	argv := returnFiles(command, []string{"BUILD"}, nil, []string{"BUILD/"})
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = work
	if log, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("worker failed: %v: %s", err, log)
	}
	archive := filepath.Join(work, WrittenFiles)
	got, err := Land(ctx, "fixture", map[string]string{"": archive}, true)
	if err != nil || !slices.Equal(got.Files, []string{"BUILD/report.txt"}) {
		t.Fatalf("landed %+v: %v", got, err)
	}
	if b, err := os.ReadFile("build/report.txt"); err != nil || string(b) != "result" {
		t.Fatalf("landed content %q: %v", b, err)
	}
}

func TestUnpackDistinctResultsWithCaseVariants(t *testing.T) {
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	for _, name := range []string{"Out.txt", "out.txt", "other.txt"} {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(name))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(name)); err != nil {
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
	out := t.TempDir()
	names, _, err := Unpack(archive, out)
	switch {
	case err == nil:
		if !slices.Equal(names, []string{"Out.txt", "out.txt", "other.txt"}) {
			t.Fatalf("unpacked %v", names)
		}
	case !errors.Is(err, ErrReturnedPathCollision):
		t.Fatal(err)
	default:
		if !slices.Equal(names, []string{"Out.txt"}) || !strings.Contains(err.Error(), `"Out.txt" and "out.txt"`) {
			t.Fatalf("unpacked %v: %v", names, err)
		}
	}
	entries, readErr := os.ReadDir(out)
	if readErr != nil || len(entries) != len(names) {
		t.Fatalf("expected only published files in the output folder, got %v: %v", entries, readErr)
	}
	for _, name := range names {
		contents, err := os.ReadFile(filepath.Join(out, name))
		if err != nil || string(contents) != name {
			t.Fatalf("%s: %q, %v", name, contents, err)
		}
	}
}

func TestUnpackReplacesUnreadableDestination(t *testing.T) {
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	if err := tw.WriteHeader(&tar.Header{Name: "report", Mode: 0600, Size: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), WrittenFiles)
	if err := os.WriteFile(archive, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	dest := filepath.Join(out, "report")
	if err := os.WriteFile(dest, []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	names, _, err := Unpack(archive, out)
	if err != nil || !slices.Equal(names, []string{"report"}) {
		t.Fatalf("unpacked %v: %v", names, err)
	}
	if body, err := os.ReadFile(dest); err != nil || string(body) != "new" {
		t.Fatalf("report = %q: %v", body, err)
	}
}

func TestReturnFilesPreservesExitStatus(t *testing.T) {
	for _, tc := range []struct {
		name, exit string
		want       int
	}{
		{"exit 137", "exit 137", 137},
		{"exit 143", "exit 143", 143},
		{"signal delivered to wrapper", `kill -TERM "$PPID"`, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work := t.TempDir()
			script := "echo changed > report.txt; " + tc.exit
			argv := returnFiles([]string{"sh", "-c", script}, nil, nil, nil)
			cmd := exec.CommandContext(t.Context(), argv[0], argv[1:]...)
			cmd.Dir = work
			log, err := cmd.CombinedOutput()
			if got := cmd.ProcessState.ExitCode(); got != tc.want {
				t.Errorf("exit status %d, want %d: %v: %s", got, tc.want, err, log)
			}
			out := t.TempDir()
			names, _, err := Unpack(filepath.Join(work, WrittenFiles), out)
			if err != nil || !slices.Equal(names, []string{"report.txt"}) {
				t.Fatalf("returned files %q: %v", names, err)
			}
			if data, err := os.ReadFile(filepath.Join(out, "report.txt")); err != nil || string(data) != "changed\n" {
				t.Fatalf("report = %q: %v", data, err)
			}
		})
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

func TestFailedReturnKeepsOriginal(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "answer")
	if err := os.WriteFile(target, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	// A directory opens but cannot be copied. This fails after the destination
	// has been opened, just like running out of space partway through a copy.
	prior, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if err := put(t.TempDir(), target, prior, filepath.Join(dir, "pending")); err == nil {
		t.Fatal("missing copy error")
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "original" {
		t.Fatalf("original after failed copy: %q, %v", got, err)
	}
}

func TestReturnProtectsLateSave(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"result": "returned", "answer": "mine"})
	target, source := filepath.Join(dir, "answer"), filepath.Join(dir, "result")
	prior, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	writeFiles(t, dir, map[string]string{"answer": "new save"})
	for _, old := range []os.FileInfo{nil, prior} {
		if err := put(source, target, old, filepath.Join(dir, "pending")); !errors.Is(err, fs.ErrExist) {
			t.Fatalf("late save: %v", err)
		}
		if got, err := os.ReadFile(target); err != nil || string(got) != "new save" {
			t.Fatalf("user file: %q %v", got, err)
		}
	}
}

func TestNewReturnWithoutExclusiveRename(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "output"), filepath.Join(dir, "answer")
	writeFiles(t, dir, map[string]string{"output": "complete"})
	// No hard link operation is needed, even if the volume also rejects
	// the no-replace rename flag with a permission error.
	unsupported := func(string, string) error { return fs.ErrPermission }
	if err := moveNew(from, to, unsupported); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(from); !os.IsNotExist(err) {
		t.Fatalf("staging still linked: %v", err)
	}
	writeFiles(t, dir, map[string]string{"output": "late"})
	if err := moveNew(from, to, unsupported); !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(to); err != nil || string(got) != "complete" {
		t.Fatalf("saved file: %q %v", got, err)
	}
}

func TestReturnStagingStaysOutOfInputs(t *testing.T) {
	root, run := checkout(t, map[string]string{"tracked": "ok"})
	const private = "data/.myce-put-1234"
	const fixture = "data/.myce-put-expected/file"
	writeFiles(t, root, map[string]string{private + "/.gitignore": putMarker, private + "/result": "partial", fixture: "keep"})
	tree := strings.TrimSpace(run("rev-parse", "HEAD^{tree}"))
	n, err := nameFiles(t.Context(), root, tree, nil, nil, nil, []string{"data"}, false, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(n.inputs) != 1 || n.inputs[fixture] == "" {
		t.Fatalf("input directory: %v", n.inputs)
	}
	var names []string
	if err := walkDirectory(t.Context(), root, source{Directory: "data"}, func(name, _ string, _ os.FileInfo) error { names = append(names, name); return nil }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{".myce-put-expected/file"}) {
		t.Fatalf("directory snapshot: %v", names)
	}
	pending := filepath.Join(t.TempDir(), "put.pending")
	for _, dir := range []string{filepath.Dir(fixture), private} {
		if err := os.WriteFile(pending, []byte(filepath.Join(root, dir)), 0600); err != nil {
			t.Fatal(err)
		}
		cleanReturnStaging(pending)
	}
	if _, err := os.Stat(filepath.Join(root, private)); !os.IsNotExist(err) {
		t.Fatalf("stale result: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, fixture)); err != nil {
		t.Fatal(err)
	}
}

func TestReturnCleanupFromAnotherDirectory(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0700); err != nil {
		t.Fatal(err)
	}
	pending := filepath.Join(root, "put.pending")
	t.Chdir(sub)
	dir, err := startReturnStaging("answer", pending)
	if err != nil {
		t.Fatal(err)
	}
	writeFiles(t, dir, map[string]string{"result": "unfinished"})
	t.Chdir(root)
	cleanReturnStaging(pending)
	for _, name := range []string{dir, pending} {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Errorf("left behind %s: %v", name, err)
		}
	}
}
