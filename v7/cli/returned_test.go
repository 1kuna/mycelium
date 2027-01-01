package cli

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestRunOutCountsDistinctDestinationFiles(t *testing.T) {
	t.Chdir(project(t))
	var data bytes.Buffer
	archive := tar.NewWriter(&data)
	const proof = "proof.answer"
	const other = "other/" + proof
	for _, name := range []string{proof, other} {
		if err := archive.WriteHeader(&tar.Header{Name: name, Size: int64(len(name)), Mode: 0600}); err != nil {
			t.Fatal(err)
		}
		if _, err := archive.Write([]byte(name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	f, url := newFake(t)
	f.finish = succeed(f, map[string]string{author.WrittenFiles: data.String(), proof: "declared output"})
	out := t.TempDir()
	_, diagnostic, code := runCLI(t, url, "", "run", "--output", proof, "--out", out, "--", "true")
	if code != 0 || !strings.Contains(diagnostic, "outputs verified: 2 file(s)") {
		t.Fatalf("run exited %d with %q", code, diagnostic)
	}
	for name, want := range map[string]string{proof: "declared output", other: other} {
		got, err := os.ReadFile(filepath.Join(out, filepath.FromSlash(name)))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", name, got, err, want)
		}
	}
}

func TestReturnedFilesExplainGitIgnoredOutputs(t *testing.T) {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	const omitted = "Left out data.bin (123456789 bytes). To get it, rerun with --output data.bin"
	content := "reports/\nrun notes.txt\n/myce/" + omitted + "\n"
	if err := writer.WriteHeader(&tar.Header{Name: ".myce-left", Size: int64(len(content)), Mode: 0600}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	f, url := newFake(t)
	result := f.put(archive.String())
	c, err := client.New(client.Config{Queue: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	job := contract.Job{OutputRefs: contract.FileManifest{author.WrittenFiles: result}}
	note, err := bringBack(t.Context(), c, "job", []ran{{job: job}}, t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{omitted, "Git ignores them", "reports/", "run notes.txt", "add --output for each file or folder you want back", "Keep the trailing slash for folders"} {
		if !strings.Contains(note, want) {
			t.Errorf("note %q does not contain %q", note, want)
		}
	}
	j := contract.Job{ID: jobID}
	succeed(f, map[string]string{author.WrittenFiles: archive.String()})(&j)
	f.add(j)
	_, diagnostic, code := runCLI(t, url, "", "result", j.ID, "--out", t.TempDir())
	if code != 0 || strings.TrimSpace(diagnostic) != omitted {
		t.Fatalf("result exited %d with %q", code, diagnostic)
	}
}

func TestProjectDoesNotWarnBeforeResults(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.resolveEligible = true
	_, note, code := runCLI(t, url, "", "run", "--id-only", "--output", "log.txt", "--", "echo", "{}", ":::", "one", "two")
	if code != 0 || strings.Contains(note, "100 MiB") {
		t.Errorf("exit %d, %s", code, note)
	}
}

func TestNewFanOutRejectsBraceOutputs(t *testing.T) {
	t.Chdir(project(t))
	const adapter = ".mycelium/adapter.yaml"
	for name, contents := range map[string]string{
		adapter: `project: example
entries:
  report:
    run: {command: [echo, report]}
    pieces: [{key: first}, {key: second}]
    outputs: {'result-{}.txt': reports}
`,
		"job.yaml": `name: report
project: example
run: {command: [echo, report]}
fan_out:
  pieces: [{key: first}, {key: second}]
outputs: {'result-{}.txt': reports}
`,
	} {
		if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		args   []string
		reject bool
	}{
		{"saved adapter loads", []string{"spec", "check", adapter}, false},
		{"saved job loads", []string{"spec", "check", "job.yaml"}, false},
		{"new adapter submission", []string{"run", "--id-only", "--entry", "report"}, true},
		{"new batch submission", []string{"submit", "job.yaml"}, true},
		{"new trial submission", []string{"run", "--id-only", "--output", "result-{}.txt", "--", "echo", "{}", ":::", "first", "second"}, true},
		{"fixed name for each trial", []string{"run", "--id-only", "--output", "result.txt", "--", "echo", "{}", ":::", "first", "second"}, false},
		{"literal name in one trial", []string{"run", "--id-only", "--output", "result-{}.txt", "--", "echo", "{}", ":::", "first"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, url := newFake(t)
			f.resolveEligible = true
			_, diagnostic, code := runCLI(t, url, "", tc.args...)
			f.mu.Lock()
			sent := slices.Contains(f.requests, "POST /api/jobs")
			f.mu.Unlock()
			if tc.reject {
				if code != 64 || sent || !strings.Contains(diagnostic, `output "result-{}.txt" uses {}`) ||
					!strings.Contains(diagnostic, "same basename or declare an output folder with a trailing slash") {
					t.Fatalf("exit %d, sent %t, diagnostic %q", code, sent, diagnostic)
				}
			} else if code != 0 || sent != (tc.args[0] == "run") {
				t.Fatalf("exit %d, sent %t, diagnostic %q", code, sent, diagnostic)
			}
		})
	}
}
