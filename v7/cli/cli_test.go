package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"debug/macho"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/smoketest"
)

const jobID = "new00000000000000000000000000001" // the fake's first submitted job

func TestVersionPrintsShippedLicenses(t *testing.T) {
	var out, stderr bytes.Buffer
	code := Main([]string{"version", "--licenses"}, nil, &out, &stderr)
	if code != 0 || out.String() != thirdPartyNotices || !strings.Contains(out.String(), "Copyright (c) 2016, Daniel Martí") {
		t.Fatalf("version --licenses exited %d with output %q and stderr %q", code, &out, &stderr)
	}
}

func TestResultArchiveCanContainTheOldScratchName(t *testing.T) {
	var data bytes.Buffer
	archive := tar.NewWriter(&data)
	name, value := author.WrittenFiles+".part", "command output"
	if err := archive.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(value))}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(archive, value); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	f, url := newFake(t)
	j := contract.Job{ID: jobID}
	succeed(f, map[string]string{author.WrittenFiles: data.String()})(&j)
	f.add(j)
	dir := filepath.Join(t.TempDir(), "results")
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	_, diagnostic, code := runCLI(t, url, "", "result", j.ID, "--out", dir)
	if code != 0 {
		t.Fatalf("result exited %d: %s", code, diagnostic)
	}
	got, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil || string(got) != value {
		t.Fatalf("returned file: %q (%v)", got, err)
	}
	if info, err := os.Stat(dir); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Fatalf("result directory is not private: %v (%v)", info, err)
	}
}

func TestResultFetchesDistinctOutputNames(t *testing.T) {
	var data bytes.Buffer
	archive := tar.NewWriter(&data)
	names := []string{"Out.txt", "out.txt", "other.txt"}
	for _, name := range names {
		if err := archive.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(name))}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(archive, name); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	for _, failed := range []bool{false, true} {
		test := "successful_job"
		if failed {
			test = "failed_job"
		}
		t.Run(test, func(t *testing.T) {
			f, url := newFake(t)
			j := contract.Job{ID: jobID}
			if failed {
				j.State, j.Attempt = contract.StateFailed, 2
				j.KeptFiles = map[int]contract.FileManifest{
					2: {author.WrittenFiles: f.put(data.String())},
				}
			} else {
				succeed(f, map[string]string{author.WrittenFiles: data.String()})(&j)
			}
			f.add(j)
			dir := t.TempDir()
			probe := filepath.Join(dir, "CaseProbe")
			if err := os.WriteFile(probe, nil, 0600); err != nil {
				t.Fatal(err)
			}
			_, probeErr := os.Stat(filepath.Join(dir, "caseprobe"))
			if err := os.Remove(probe); err != nil {
				t.Fatal(err)
			}
			args := []string{"result", j.ID, "--out", dir}
			relative := ""
			if failed {
				args = append(args, "--attempt", "2")
				relative = "kept"
			}
			_, diagnostic, code := runCLI(t, url, "", args...)
			wantNames := names
			switch {
			case probeErr == nil:
				if code == 0 || !strings.Contains(diagnostic, "name one file on this filesystem") {
					t.Fatalf("result exit %d: %s", code, diagnostic)
				}
				wantNames = names[:1]
				c, err := client.New(client.Config{Queue: url, Token: token})
				if err != nil {
					t.Fatal(err)
				}
				_, err = bringBack(t.Context(), c, j.ID, []ran{{job: j}}, t.TempDir(), true)
				command := "myce result " + j.ID
				if failed {
					command += " --attempt 2"
				}
				if !errors.Is(err, author.ErrReturnedPathCollision) || !strings.Contains(err.Error(), command+" --out DIR") {
					t.Fatalf("recovery command: %v", err)
				}
			case !errors.Is(probeErr, os.ErrNotExist) || code != 0:
				t.Fatalf("filesystem probe: %v; result exit %d: %s", probeErr, code, diagnostic)
			}
			for _, name := range wantNames {
				value, err := os.ReadFile(filepath.Join(dir, relative, name))
				if err != nil || string(value) != name {
					t.Fatalf("%s: %q, %v", name, value, err)
				}
			}
		})
	}
}

func TestResultKeepsValidFilesAfterAnInvalidName(t *testing.T) {
	f, url := newFake(t)
	j := contract.Job{ID: jobID}
	const bad = "report/01:bad.txt"
	succeed(f, map[string]string{bad: "invalid", "report/valid.txt": "kept"})(&j)
	f.add(j)
	dir := filepath.Join(t.TempDir(), "results")
	_, diagnostic, code := runCLI(t, url, "", "result", j.ID, "--out", dir)
	if code == 0 || !strings.Contains(diagnostic, "result_invalid") || !strings.Contains(diagnostic, bad) {
		t.Fatalf("result exit %d: %s", code, diagnostic)
	}
	got, err := os.ReadFile(filepath.Join(dir, "report", "valid.txt"))
	if err != nil || string(got) != "kept" {
		t.Fatalf("valid file: %q (%v)", got, err)
	}
}

func succeed(f *fakeAPI, out map[string]string) func(*contract.Job) {
	return func(j *contract.Job) {
		j.State = contract.StateSucceeded
		f.logs[j.ID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "hi\n"}}
		for name, data := range out {
			if j.OutputRefs == nil {
				j.OutputRefs = contract.FileManifest{}
			}
			j.OutputRefs[name] = f.put(data)
		}
	}
}

func capacityFixture(f *fakeAPI) {
	f.health.Machines = []contract.MachineHealth{{
		ID: "worker", Actions: []contract.HealthAction{
			{Cause: contract.CapacityVariant, Action: "Add and test a variant targeting xpu", Jobs: 2},
			{Cause: contract.CapacityDisk, Action: "Reduce the input size", Requests: 1},
		},
	}}
}

func ptr[T any](v T) *T { return &v }

// Golden stdout, stderr and exit codes for every consumer and operator row
// of the CLI table, against a fake API. No output ever holds the token.
func TestCLIGolden(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(project(t))
	os.WriteFile(filepath.Join(dir, "in.txt"), []byte("input bytes"), 0o600)
	running := contract.Job{ID: "job2aaaa", State: contract.StateRunning, Attempt: 2, Machine: "m1", Revision: 4}
	queued := contract.Job{ID: "job3bbbb", State: contract.StateQueued, Revision: 2,
		Hold: &contract.Hold{Kind: contract.ReasonWaitingForRoom, Reason: "waiting for 24 GB on a card"}}
	done := contract.Job{ID: "job4cccc", State: contract.StateSucceeded, Revision: 9}
	failed := contract.Job{ID: "job5dddd", State: contract.StateFailed, Revision: 9}
	expired := contract.Job{ID: "job6eeee", State: contract.StateSucceeded, FilesExpired: true}
	for _, tc := range []struct {
		name      string
		args      []string
		setup     func(f *fakeAPI)
		stdin     string
		stdout    string // exact, or a substring when prefixed with "~"
		stderr    string // substring
		code      int
		checkFile [2]string
	}{
		{name: "run attached", args: []string{"run", "--", "sh", "-c", "echo hi"}, setup: func(f *fakeAPI) { f.finish = succeed(f, nil) }, stdout: "hi\n", stderr: jobID + " succeeded"},
		{name: "run command failure exits with its code", args: []string{"run", "--wait", "--", "false"}, setup: func(f *fakeAPI) {
			f.finish = func(j *contract.Job) { j.State, j.ExitCode = contract.StateFailed, ptr(3) }
		}, stdout: "", stderr: "failed", code: 3},
		{name: "run detach", args: []string{"run", "--detach", "--", "true"}, stdout: jobID + "\n"},
		{name: "run accepts an ordinary query", args: []string{"run", "--detach", "--", "echo", "https://example.org/?q=access_token&api_version=1"}, stdout: jobID + "\n"},
		{name: "run refuses access token query", args: []string{"run", "--detach", "--", "echo", "https://example.org/?access_token=fixture"}, stderr: "keep credentials local", code: 64},
		{name: "run refuses API key query", args: []string{"run", "--detach", "--", "echo", "https://example.org/?v=1&api_key=fixture"}, stderr: "keep credentials local", code: 64},
		{name: "run ID only inline", args: []string{"run", "--id-only", "--", "true"}, stdout: jobID + "\n"},
		{name: "run ID only rejects explicit notify", args: []string{"run", "--id-only", "--notify", "orch-1", "--", "true"}, stderr: "cannot be combined", code: 64},
		{name: "run ID only rejects out", args: []string{"run", "--id-only", "--out", "o", "--entry", "report"}, stderr: "cannot be combined", code: 64},
		{name: "run notify", args: []string{"run", "--notify", "orch-1", "--", "true"}, stdout: jobID + "\n"},
		{name: "run out output", args: []string{"run", "--wait", "--out", filepath.Join(dir, "o"), "--output", "r.txt", "--", "sh", "-c", "echo hi > r.txt"},
			setup: func(f *fakeAPI) { f.finish = succeed(f, map[string]string{"r.txt": "hi\n"}) }, stdout: "hi\n", stderr: "outputs verified: 1 file(s)",
			checkFile: [2]string{filepath.Join(dir, "o", "r.txt"), "hi\n"}},
		{name: "run summary with out keeps logs out of the outcome", args: []string{"run", "--summary", "--out", filepath.Join(dir, "quiet"), "--output", "r.txt", "--", "true"},
			setup:  func(f *fakeAPI) { f.finish = succeed(f, map[string]string{"r.txt": "hi\n"}) },
			stderr: jobID + " succeeded. outputs verified: 1 file(s)", checkFile: [2]string{filepath.Join(dir, "quiet", "r.txt"), "hi\n"}},
		{name: "run out without output", args: []string{"run", "--portable=false", "--out", "o", "--", "true"}, stderr: "--out requires --output", code: 64},
		{name: "run wait detach", args: []string{"run", "--wait", "--detach", "--", "true"}, stderr: "require an attached run", code: 64},
		{name: "run wait explicit notify", args: []string{"run", "--wait", "--notify", "orch-1", "--", "true"}, stderr: "require an attached run", code: 64},
		{name: "run bad notify", args: []string{"run", "--notify", "no spaces", "--", "true"}, stderr: "registered target name", code: 64},
		{name: "run bad gpu", args: []string{"run", "--gpu", "tpu", "--", "true"}, stderr: "gpu must be cuda, xpu or metal", code: 1},
		{name: "run entry refuses gpu", args: []string{"run", "--entry", "e", "--gpu", "cuda"}, stderr: "--gpu is not supported with an adapter entry", code: 1},
		{name: "run entry prints receipt", args: []string{"run", "--entry", "report"}, stdout: `~"job_id":"` + jobID + `"`, stderr: "wake: myce wait " + jobID},
		{name: "run entry bad input", args: []string{"run", "--entry", "e", "--input", "../x=y"}, stderr: "entry_input_invalid", code: 64},
		{name: "run entry unreadable input", args: []string{"run", "--entry", "e", "--input", "data=missing.txt"}, stderr: "entry_input_invalid: inputs.data", code: 64},
		{name: "submit", args: []string{"submit", "job.yaml"}, stdout: jobID + "\n", stderr: "wake: myce wait " + jobID},
		{name: "submit usage", args: []string{"submit"}, stderr: "usage: myce submit", code: 1},
		{name: "spec check", args: []string{"spec", "check", "job.yaml"}, stdout: "job.yaml: valid (static checks only)\n"},
		{name: "spec resolve no target", args: []string{"spec", "check", "--resolve", "job.yaml"}, stdout: `~"eligible": false`, stderr: "no eligible target", code: 1},
		{name: "spec smoke", args: []string{"spec", "check", "--smoke", ".mycelium/adapter.yaml", "--", "true"}},
		{name: "spec usage", args: []string{"spec"}, stderr: "usage: myce spec check", code: 2},
		{name: "portability", args: []string{"portability", "--adapter", ".mycelium/adapter.yaml", "--entry", "report"}, stdout: "~/api/portability"},
		{name: "status fleet", args: []string{"status"}, setup: func(f *fakeAPI) {
			f.status = contract.CompactStatus{Counts: map[string]int{"running": 1, "waiting": 2, "available": 1}, Machines: []contract.CompactMachine{{ID: "m1", State: "idle"}}}
		}, stdout: "ok: 1 running, 2 waiting, 0 paused; 1 of 1 hyphae available.\nnext: none\n"},
		{name: "status replicas", args: []string{"status"}, setup: func(f *fakeAPI) {
			f.status.Replicas = []contract.ReplicaDevice{
				{Parent: "j", Name: "chat", Machine: "m", Device: "cuda:0", Running: 2, Draining: 1},
				{Parent: "j", Name: "chat", Machine: "m", Device: "cuda:1", Reason: "production holds device"},
			}
		}, stdout: "~service chat (j) m/cuda:0: loaded\nservice chat (j) m/cuda:1: not loaded (production holds device)"},
		{name: "status attention", args: []string{"status"}, setup: func(f *fakeAPI) {
			f.status = contract.CompactStatus{Jobs: []contract.CompactJob{{ID: "j1", Project: "example", State: contract.StateQueued, Reason: "needs a lock", Next: "fix uv.lock"}}}
		}, stdout: "attention: 0 running, 0 waiting, 0 paused; 0 of 0 hyphae available; job j1 queued: needs a lock.\nnext: fix uv.lock\nexample: 1 queued\n"},
		{name: "status json adds local", args: []string{"status", "--json"}, stdout: `~"local":{"queue":"http://`},
		{name: "status job running", args: []string{"status", "job2"}, stdout: "job2aaaa running · attempt 2 on m1. the worker has not reported the command's start yet\n"},
		{name: "status job quiet", args: []string{"status", "job2"}, setup: func(f *fakeAPI) {
			started := time.Now().Add(-time.Hour)
			f.jobs["job2aaaa"].StartedAt, f.jobs["job2aaaa"].QuietSeconds = &started, 2460
		}, stdout: "job2aaaa running for 1h0m · attempt 2 on m1. No CPU, disk, GPU or output for 41m0s, which earlier runs do not show to be a stall\n"},
		{name: "status job stays", args: []string{"status", "job2"}, setup: func(f *fakeAPI) {
			started := time.Now().Add(-time.Hour)
			f.jobs["job2aaaa"].StartedAt, f.jobs["job2aaaa"].StaysWhy = &started, "it has a sidecar"
		}, stdout: "job2aaaa running for 1h0m · attempt 2 on m1. It can't move to another machine: it has a sidecar\n"},
		{name: "wait summary deduplicates successes and reports failures", args: []string{"wait", "job4", done.ID, failed.ID, "--summary"},
			stdout: "1 succeeded, 1 failed or cancelled\n", stderr: failed.ID + " failed\n", code: 1},
		{name: "status job held", args: []string{"status", "job3"}, stdout: "job3bbbb queued. waiting for 24 GB on a card\n"},
		{name: "status job json", args: []string{"status", "job2", "--json"}, stdout: `~"machine":"m1"`},
		{name: "status job history", args: []string{"status", "job2", "--history"}, stdout: `~"reason":"newest entry"`},
		{name: "health", args: []string{"health"}, setup: capacityFixture, stdout: "~Add and test a variant targeting xpu. Could admit 2 waiting jobs."},
		{name: "health refusals", args: []string{"health"}, setup: capacityFixture, stdout: "~Could have cleared the disk check for 1 refused request."},
		{name: "health json", args: []string{"health", "--json"}, setup: capacityFixture, stdout: `~"historical_requests_eligible":1`},
		{name: "status usage", args: []string{"status", "a", "b", "--history"}, stderr: "usage: myce status", code: 1},
		{name: "wait help describes summary mode", args: []string{"wait", "--help"}, stderr: "for several job IDs, print totals with details only for failures"},
		{name: "wait includes command output by default", args: []string{"wait", "job4"}, setup: func(f *fakeAPI) {
			succeed(f, nil)(f.jobs[done.ID])
		}, stdout: "hi\njob4cccc succeeded\n"},
		{name: "wait summary includes command output for one ID", args: []string{"wait", "job4", "--summary"}, setup: func(f *fakeAPI) {
			succeed(f, nil)(f.jobs[done.ID])
		}, stdout: "hi\njob4cccc succeeded\n"},
		{name: "wait failed", args: []string{"wait", "job4", "job5"}, stderr: "job5dddd failed\n1 succeeded, 1 failed or cancelled", code: 1},
		{name: "wait unknown", args: []string{"wait", "missing", "--timeout", "2s"}, stderr: contract.CodeJobUnknown, code: 2},
		{name: "wait usage", args: []string{"wait"}, stderr: "wait requires at least one job ID", code: 2},
		{name: "result", args: []string{"result", "job4", "--out", filepath.Join(dir, "res")}, setup: func(f *fakeAPI) {
			f.jobs["job4cccc"].OutputRefs = contract.FileManifest{"sub/a.txt": f.put("A")}
		}, checkFile: [2]string{filepath.Join(dir, "res", "sub", "a.txt"), "A"}},
		{name: "result expired", args: []string{"result", "job6", "--out", dir}, stderr: "result_expired: retained result files expired", code: 1},
		{name: "result not accepted", args: []string{"result", "job5", "--out", dir}, stderr: "result_not_accepted", code: 1},
		{name: "result usage", args: []string{"result", "job4"}, stderr: "usage: myce result", code: 1},
		{name: "logs", args: []string{"logs", "job2"}, setup: func(f *fakeAPI) {
			f.logs["job2aaaa"] = []contract.Log{{Seq: 1, Attempt: 1, Text: "hello " + token}, {Seq: 2, Attempt: 1, Text: " and\n12 pas"}, {Seq: 3, Attempt: 1, Text: "sed\n"}}
		}, stdout: "hello [redacted] and\n12 passed\n"},
		{name: "logs of several attempts", args: []string{"logs", "job2"}, setup: func(f *fakeAPI) {
			f.logs["job2aaaa"] = []contract.Log{{Seq: 1, Attempt: 0, Text: "no wheel\n"}, {Seq: 2, Attempt: 1, Text: "cut o"}, {Seq: 3, Attempt: 2, Text: "one\n"}, {Seq: 4, Attempt: 2, Text: "two"}}
		}, stdout: "[attempt 0: environment failure]\nno wheel\n[attempt 1]\ncut o\n[attempt 2]\none\ntwo"},
		{name: "logs followed", args: []string{"logs", "job2", "--follow"}, setup: func(f *fakeAPI) {
			chunks := []contract.Log{{Seq: 1, Attempt: 1, Text: "12 pas"}, {Seq: 2, Attempt: 1, Text: "sed\n"}, {Seq: 3, Attempt: 2, Text: "again\n"}}
			f.logs["job2aaaa"] = chunks[:1]
			f.finish = func(j *contract.Job) { // each poll finds one more
				n := len(f.logs[j.ID]) + 1
				if f.logs[j.ID] = chunks[:n]; n == len(chunks) {
					j.State = contract.StateSucceeded
				}
			}
		}, stdout: "12 passed\n[attempt 2]\nagain\n"},
		{name: "pause", args: []string{"pause", "job3", "--reason", "later"}, setup: func(f *fakeAPI) {
			f.jobs[queued.ID].Spec.Project = "example"
		}, stdout: `~"route":"pause"`},
		{name: "pause yield needs confirm only with yield", args: []string{"pause", "job3", "--reason", "x", "--confirm-restart"}, stderr: "requires --yield", code: 1},
		{name: "resume", args: []string{"resume", "job3"}, stdout: `~"if_revision":0`},
		{name: "cancel", args: []string{"cancel", "job2"}, setup: func(f *fakeAPI) {
			f.jobs[running.ID].Spec.Project = "example"
			f.cancel = contract.Cancellation{JobID: ptr("job2aaaa"), State: "cancelled", WillNotRun: true, Release: ptr("confirmed")}
		}, stdout: `~"will_not_run":true`},
		{name: "cancel wait pending", args: []string{"cancel", "--wait", "--timeout", "100ms", "--project", "p", "--key", "k"}, setup: func(f *fakeAPI) {
			f.cancel = contract.Cancellation{JobID: ptr("job2aaaa"), State: "cancelled", WillNotRun: true, Release: ptr("pending")}
		}, stdout: `~"release":"pending"`, stderr: "release=pending", code: 75},
		{name: "cancel usage", args: []string{"cancel"}, stderr: "usage: myce cancel", code: 2},
		{name: "notify set", args: []string{"notify", "set", "orch", "--project", "p"}, stdin: "https://hooks.example/secret-path\n", stdout: "~/api/notify/receivers/p/orch"},
		{name: "notify usage", args: []string{"notify", "set", "orch"}, stderr: "usage: myce notify set", code: 1},
		{name: "project file put requires wheel", args: []string{"file", "put", "--project", "example", filepath.Join(dir, "in.txt")}, stderr: "--project requires --wheel", code: 1},
		{name: "empty project file put requires wheel", args: []string{"file", "put", "--project=", filepath.Join(dir, "in.txt")}, stderr: "--project requires --wheel", code: 1},
		{name: "file put rejects download size", args: []string{"file", "put", "--size-bytes", "1", filepath.Join(dir, "in.txt")}, stderr: "flag provided but not defined: -size-bytes", code: 1},
		{name: "file put", args: []string{"file", "put", filepath.Join(dir, "in.txt")}, stdout: `~"size_bytes":11`},
		{name: "agent host", args: []string{"host", "profile", "m1", "--agents=true"}, stdout: `~"action":"agents"`},
		{name: "clear agent host", args: []string{"host", "profile", "m1", "--agents=false"}, stdout: `~"action":"clear_agents"`},
		{name: "mixed profiles", args: []string{"host", "profile", "m1", "--agents", "--shared"}, stderr: "usage: myce host", code: 1},
		{name: "host profile", args: []string{"host", "profile", "m1", "--shared=true", "--interactive-reserve-gb", "8"}, stdout: `~"action":"profile"`},
		{name: "host clear profile", args: []string{"host", "profile", "m1", "--shared=false"}, stdout: `~"action":"clear_profile"`},
		{name: "host profile missing switch", args: []string{"host", "profile", "m1"}, stderr: "usage: myce host", code: 1},
		{name: "host off", args: []string{"host", "off", "m1", "--reason", "service"}, stdout: `~"off":true`},
		{name: "host status wait", args: []string{"host", "status", "m1", "--wait"}, stdout: `~"quiescent":true`},
		{name: "host device stop", args: []string{"host", "off", "m1", "gpu0", "--stop"}, stderr: "apply to whole hosts", code: 1},
		{name: "host unknown", args: []string{"host", "placement", "m1"}, stderr: "unknown command", code: 2},
		{name: "policy yaml", args: []string{"policy", "get", "--yaml"}, stdout: "tiers: [[production], ['*']]\n", stderr: "policy revision 3"},
		{name: "parity list", args: []string{"parity", "list", "--project", "p"}, stdout: "~GET /api/parity"},
		{name: "parity usage", args: []string{"parity", "add"}, stderr: "usage: myce parity", code: 2},
		{name: "extension add rejects root", args: []string{"extension", "add", "fixture", "--root", "cache"}, stderr: "flag provided but not defined: -root", code: 1},
		{name: "extension list rejects cache limit", args: []string{"extension", "list", "--environment-cache-bytes", "1"}, stderr: "flag provided but not defined: -environment-cache-bytes", code: 1},
		{name: "extension check rejects owner", args: []string{"extension", "check", "--owner", "operator", "fixture@1"}, stderr: "flag provided but not defined: -owner", code: 1},
		{name: "extension check rejects reason", args: []string{"extension", "check", "--reason", "qualification", "fixture@1"}, stderr: "flag provided but not defined: -reason", code: 1},
		{name: "version", args: []string{"version"}, stdout: `~"version":"dev"`},
		{name: "skill show", args: []string{"skill", "show"}, stdout: "~# Mycelium"},
		{name: "unknown", args: []string{"frobnicate"}, stderr: "unknown command", code: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if slices.Contains(tc.args, "--smoke") {
				smoketest.Require(t)
			}
			f, url := newFake(t)
			for _, j := range []contract.Job{running, queued, done, failed, expired} {
				f.add(j)
			}
			if tc.setup != nil {
				tc.setup(f)
			}
			stdout, stderr, code := runCLI(t, url, tc.stdin, tc.args...)
			if code != tc.code {
				t.Errorf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if want, ok := strings.CutPrefix(tc.stdout, "~"); ok && !strings.Contains(stdout, want) || !ok && stdout != tc.stdout {
				t.Errorf("stdout %q, want %q", stdout, tc.stdout)
			}
			if !strings.Contains(stderr, tc.stderr) {
				t.Errorf("stderr %q, want it to contain %q", stderr, tc.stderr)
			}
			if tc.checkFile[0] != "" {
				if b, err := os.ReadFile(tc.checkFile[0]); err != nil || string(b) != tc.checkFile[1] {
					t.Errorf("%s: %q %v", tc.checkFile[0], b, err)
				}
			}
			if strings.Contains(stdout+stderr, token) || strings.Contains(stdout+stderr, "secret-path") {
				t.Errorf("a secret reached the output:\n%s\n%s", stdout, stderr)
			}
		})
	}
}

func runCLI(t *testing.T, url, stdin string, args ...string) (string, string, int) {
	t.Helper()
	t.Setenv(contract.EnvQueue, url)
	t.Setenv(contract.EnvToken, token)
	t.Setenv("MYCE_NOTIFY", "")
	var out, errOut bytes.Buffer
	code := Main(args, strings.NewReader(stdin), &out, &errOut)
	return out.String(), errOut.String(), code
}

func TestHostMaintenanceOnOlderQueue(t *testing.T) {
	t.Setenv("CLAUDE_CODE_SESSION_ID", "11111111-1111-4111-8111-111111111111")
	for _, action := range []string{"off", "on"} {
		t.Run(action, func(t *testing.T) {
			var rejected, accepted atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request contract.HostOff
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Off != (action == "off") {
					t.Errorf("unexpected maintenance request: %+v %v", request, err)
					http.Error(w, "bad maintenance request", http.StatusBadRequest)
					return
				}
				if request.Owner != "" {
					rejected.Add(1)
					w.WriteHeader(http.StatusBadRequest)
					send(w, contract.APIError{Code: contract.CodeRequestInvalid, Field: "owner"})
					return
				}
				accepted.Add(1)
				send(w, contract.HostState{Machine: "fixture", Holds: []contract.HostHold{{ID: "timer", Reason: "timed fixture"}}})
			}))
			defer srv.Close()
			out, diagnostic, code := runCLI(t, srv.URL, "", "host", action, "fixture")
			if code != 0 || !strings.Contains(out, `"machine":"fixture"`) || rejected.Load() != 1 || accepted.Load() != 1 {
				t.Fatalf("exit %d: %q %q (%d rejected, %d accepted)", code, out, diagnostic, rejected.Load(), accepted.Load())
			}
			if action == "on" && !strings.Contains(diagnostic, "timed fixture") {
				t.Fatalf("timed hold missing from advice: %q", diagnostic)
			}
		})
	}
}

func TestHostWaitTimeout(t *testing.T) {
	for _, action := range []string{"status", "off"} {
		t.Run(action, func(t *testing.T) {
			var reads, writes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					writes.Add(1)
					send(w, contract.HostState{Machine: "fixture", Off: "maintenance"})
					return
				}
				reads.Add(1)
				select {
				case <-r.Context().Done():
				case <-time.After(200 * time.Millisecond):
					send(w, contract.HostState{Machine: "fixture", Quiescent: true})
				}
			}))
			defer srv.Close()
			out, diagnostic, code := runCLI(t, srv.URL, "", "host", action, "fixture", "--wait", "--timeout", "50ms")
			if code != 1 || !strings.Contains(diagnostic, "host maintenance wait timed out") ||
				strings.Contains(out, `"quiescent":true`) {
				t.Fatalf("exit %d: %q %q", code, out, diagnostic)
			}
			if action == "off" && (writes.Load() != 1 || reads.Load() != 0 || !strings.Contains(out, "fixture")) {
				t.Fatalf("maintenance acknowledgement or poll: %d writes, %d reads, %q", writes.Load(), reads.Load(), out)
			}
		})
	}
	t.Run("stalled poll", func(t *testing.T) {
		var reads atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if reads.Add(1) == 1 {
				send(w, contract.HostState{Machine: "fixture"})
				return
			}
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
				send(w, contract.HostState{Machine: "fixture", Quiescent: true})
			}
		}))
		defer srv.Close()
		out, diagnostic, code := runCLI(t, srv.URL, "", "host", "status", "fixture", "--wait", "--timeout", "1750ms")
		if reads.Load() != 2 || code != 1 || !strings.Contains(diagnostic, "host maintenance wait timed out") ||
			!strings.Contains(out, "fixture") || strings.Contains(out, `"quiescent":true`) {
			t.Fatalf("%d reads, exit %d: %q %q", reads.Load(), code, out, diagnostic)
		}
	})
}

// Another sender in the same checkout can finish the digest while a PATCH
// is stalled. Queue pings keep answering, but the upload must still resume.
func TestConcurrentReceipts(t *testing.T) {
	t.Chdir(project(t))
	queue, _ := newFake(t)
	store, err := files.OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	h := store.Handler()
	var held atomic.Bool
	entered, stalled := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/files/") {
			queue.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodPatch && held.CompareAndSwap(false, true) {
			_, _ = io.Copy(io.Discard, r.Body)
			close(entered)
			<-r.Context().Done()
			close(stalled)
			return
		}
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()
	run := func(key string) string {
		var out, stderr bytes.Buffer
		s := stdio{in: strings.NewReader(""), out: &out, err: &stderr}
		_, a := newFlags(s, "run")
		a.queue, a.token, a.joining = srv.URL, token, ""
		err := runEntry(ctx, s, a, "", "report", contract.Overrides{Key: key}, entryOptions{})
		var r entryRunReply
		if err != nil || json.Unmarshal(out.Bytes(), &r) != nil || r.JobID == "" || r.Key != key {
			t.Errorf("key %s: %v, %s %s", key, err, out.String(), stderr.String())
		}
		return r.JobID
	}
	first := make(chan string, 1)
	go func() { first <- run("same") }()
	select {
	case <-entered:
	case id := <-first:
		t.Fatalf("first sender ended before PATCH: %s", id)
	case <-ctx.Done():
		t.Fatal("first PATCH never arrived")
	}
	other := run("other")
	retry := run("same")
	select {
	case <-stalled:
	case <-ctx.Done():
		t.Fatal("client did not cancel the stalled PATCH")
	}
	original := <-first
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if original != retry || retry == other || len(queue.jobs) != 2 {
		t.Fatalf("receipts %q %q %q, jobs %d", original, retry, other, len(queue.jobs))
	}
}

func TestQuietStatusReportsDamagedState(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	dir := filepath.Join(home, ".local", "share", "mycelium")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	var out, diagnostic bytes.Buffer
	s := stdio{out: &out, err: &diagnostic}
	if err := quiet(t.Context(), s, nil); err != nil || out.String() != "off\n" {
		t.Fatalf("missing state: %v, stdout %q", err, out.String())
	}
	out.Reset()
	if err := os.WriteFile(filepath.Join(dir, "quiet.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := quiet(t.Context(), s, nil); err == nil || !strings.Contains(err.Error(), "quiet state") || out.Len() != 0 {
		t.Fatalf("damaged state: %v, stdout %q", err, out.String())
	}
}

// The options that keep stderr short still say why an upload is slow.
func TestQuietNoticeWithIDOnly(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("USERPROFILE", os.Getenv("HOME"))
	t.Chdir(t.TempDir())
	if out, err := exec.Command("git", "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v %s", err, out)
	}
	f, _ := newFake(t)
	var attempts atomic.Int32
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Make the upload wait while quiet so the notice is independent of
		// how much time the scheduler leaves between upload body reads.
		if r.Method == http.MethodPost && r.URL.Path == "/api/files/uploads/" && attempts.Add(1) <= 2 {
			refuse(w, http.StatusServiceUnavailable, "queue_unavailable")
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer queue.Close()
	if err := os.WriteFile("in.bin", []byte("input"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, stderr, code := runCLI(t, queue.URL, "", "quiet", "1m", "--rate", "0.1"); code != 0 || !strings.Contains(out, "0.1 MB/s") {
		t.Fatalf("quiet: %d %q %q", code, out, stderr)
	}
	out, stderr, code := runCLI(t, queue.URL, "", "run", "--portable", "--id-only", "--input", "in.bin", "--", "true")
	if code != 0 || out != jobID+"\n" || strings.Count(stderr, "share 0.1 MB/s") != 1 {
		t.Fatalf("run: %d %q %q", code, out, stderr)
	}
}

func TestAttachNotifyCLI(t *testing.T) {
	t.Chdir(t.TempDir()) // outside a checkout
	f, url := newFake(t)
	out, stderr, status := runCLI(t, url, "", "run", "--project", "p", "--id-only", "--", "true")
	if status != 0 {
		t.Fatal(stderr)
	}
	id := strings.TrimSpace(out)
	_, stderr, status = runCLI(t, url, "", "notify", "attach", id[:8], "done")
	var r contract.AttachNotifyRequest
	if status != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs/"+id+"/notify"]), &r) != nil || r.Project != "p" || r.Target != "done" {
		t.Fatalf("attach %d: %s %+v", status, stderr, r)
	}
}

func TestJobPriorityCLI(t *testing.T) {
	t.Chdir(t.TempDir()) // outside a checkout
	f, url := newFake(t)
	out, err, code := runCLI(t, url, "", "run", "--project", "p", "--priority", "low", "--preemptible", "--detach", "--", "echo", "ready")
	id := strings.TrimSpace(out)
	if code != 0 || f.jobs[id] == nil || f.jobs[id].Spec.JobPriority != "low" || !f.jobs[id].Spec.Preemptible {
		t.Fatalf("submit %d: %s %s", code, out, err)
	}
	_, err, code = runCLI(t, url, "", "priority", id, "--project", "p", "--priority", "urgent")
	var r contract.PriorityRequest
	if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs/"+id+"/priority"]), &r) != nil || r.Project != "p" || r.Priority != "urgent" {
		t.Fatalf("update %d: %s %+v", code, err, r)
	}
	dir := project(t)
	t.Chdir(dir)
	adapter := "project: example\nentries:\n  report:\n    class: test\n    priority: urgent\n    run: {command: [true]}\n"
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(adapter), 0o644); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	for _, level := range []string{"urgent", "normal"} {
		args := []string{"run", "--id-only", "--entry", "report", "--key", "entry-" + level}
		if level == "normal" {
			args = append(args, "--priority", level)
		}
		out, stderr, code := runCLI(t, url, "", args...)
		j := f.jobs[strings.TrimSpace(out)]
		if code != 0 || j == nil || j.Spec.JobPriority != level || j.Spec.Class != "test" || j.Spec.Priority != "" {
			t.Fatalf("entry priority %s: exit %d, %s %s", level, code, out, stderr)
		}
	}
}

func TestWaitForOriginalKeyUsesExplicitQueue(t *testing.T) {
	t.Chdir(project(t))
	_, queue := newFake(t)
	sub, release, err := author.LockEntry(t.Context(), "", "report", contract.Overrides{Key: "saved-key"})
	if err != nil {
		t.Fatal(err)
	}
	release()
	const job = "1234567890abcdef"
	if err := author.RecordJob(sub.Receipt, contract.Job{ID: job, State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	const config = "custom queue.json"
	if err := os.WriteFile(config, []byte(fmt.Sprintf(`{"queue":%q}`, queue)), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{[]string{"--queue", queue}, "myce wait " + job + " --queue " + shellWord(queue)},
		{[]string{"--config", config}, "myce wait " + job + " --config 'custom queue.json'"},
		{[]string{"--queue", strings.Replace(queue, "//", "//tester:confidential@", 1)}, "myce wait " + job + " with the same queue"},
	} {
		args := slices.Concat([]string{"run", "--entry", "report", "--key", "saved-key"}, tc.flags, []string{"--", "different"})
		_, diagnostic, code := runCLI(t, queue, "", args...)
		if code != 65 || !strings.Contains(diagnostic, tc.want) || strings.Contains(diagnostic, "confidential") {
			t.Errorf("exit %d, diagnostic %q, want %q", code, diagnostic, tc.want)
		}
	}
}

func TestWaitSurfacesShowTheWholeHold(t *testing.T) {
	t.Chdir(t.TempDir()) // outside a checkout
	deadline := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	for _, reason := range []contract.Reason{
		{Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium, By: &deadline, Detail: "RAM is short"},
		{Code: contract.ReasonDarwinRepair, Owner: contract.OwnerMycelium, By: &deadline},
		{Code: contract.ReasonDarwinJobCleanup, Owner: contract.OwnerOperator},
		{Code: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou},
		{Code: contract.ReasonMachineOff, Owner: contract.OwnerOperator, By: &deadline},
	} {
		if reason.Detail == "" {
			reason.Detail = "fixture detail"
		}
		reason.Next, reason.Machine = "fixture action", "fixture scope"
		h := reason.Hold()
		want := h.Code + " (owner " + string(h.Owner) + ") on fixture scope: " + reason.Detail
		if h.Code == contract.ReasonMachineOff {
			want += " (scheduled return " + deadline.Local().Format("2006-01-02 15:04:05 MST -07:00") + ")"
		}
		want += "; next: fixture action"
		for _, args := range [][]string{
			{"status", jobID}, {"status"}, {"health"}, {"wait", "--verbose", jobID}, {"run", "--wait", "--", "true"}, {"logs", "--follow", jobID},
			{"extension", "check", "--gpu", "cpu", "--host", "m1", "fixture@1"},
		} {
			t.Run(reason.Code+"/"+strings.Join(args, " "), func(t *testing.T) {
				f, url := newFake(t)
				f.resolveEligible = true
				f.add(contract.Job{ID: jobID, State: contract.StateQueued, Hold: h})
				f.status.Jobs = []contract.CompactJob{{ID: jobID, State: contract.StateQueued, Hold: h}}
				f.health.Waiting = []contract.WaitState{{ID: jobID, State: contract.StateQueued, Hold: h}}
				shown := false
				f.finish = func(j *contract.Job) {
					if shown {
						j.State, j.Hold = contract.StateSucceeded, nil
						return
					}
					j.Hold, shown = h, true
				}
				out, diagnostic, code := runCLI(t, url, "", args...)
				if h.Code != contract.ReasonMachineOff && strings.Contains(out+diagnostic, deadline.Format(time.RFC3339)) {
					t.Fatalf("ordinary wait showed a forecast: %q %q", out, diagnostic)
				}
				if args[0] == "extension" && (diagnostic != jobID+" queued. "+want+"\n" || !strings.Contains(out, "PASS check fixture@1")) {
					t.Fatalf("extension check: %q %q", out, diagnostic)
				}
				if code != 0 || !strings.Contains(out+diagnostic, want) || args[0] == "logs" && out != "" {
					t.Fatalf("exit %d: %q %q, want %q", code, out, diagnostic, want)
				}
			})
		}
	}
}

func TestJobTimingOnStatusWaitAndRunSummary(t *testing.T) {
	t.Chdir(t.TempDir())
	timing := &contract.JobTiming{ElapsedSeconds: 3873, CommandStarts: 12,
		LastRunSeconds: ptr(455.0), InterruptedSeconds: ptr(2460.0), Preemptions: 11}
	want := "1h4m33s after it was sent · last run 7m35s · started 12 times, 41m0s lost to interruptions"
	for _, args := range [][]string{
		{"status", jobID}, {"wait", jobID}, {"wait", "--verbose", jobID}, {"run", "--summary", "--", "true"},
	} {
		t.Run(strings.Join(args, "/"), func(t *testing.T) {
			f, url := newFake(t)
			f.add(contract.Job{ID: jobID, State: contract.StateSucceeded, Attempt: 17, Timing: timing})
			f.finish = func(j *contract.Job) {
				j.State, j.Attempt, j.Timing = contract.StateSucceeded, 17, timing
			}
			out, diagnostic, code := runCLI(t, url, "", args...)
			if code != 0 || !strings.Contains(out+diagnostic, want) {
				t.Fatalf("exit %d: %s%s", code, out, diagnostic)
			}
		})
	}
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, State: contract.StateRunning, StartedAt: ptr(time.Now().Add(-time.Minute)), Timing: timing})
	out, diagnostic, code := runCLI(t, url, "", "status", jobID)
	if code != 0 || !strings.Contains(out, "since it was sent · current run 7m35s · started 12 times") {
		t.Fatalf("running status %d: %s%s", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, url, "", "status", "--json", jobID)
	if code != 0 || !strings.Contains(out, `"command_starts":12`) || !strings.Contains(out, `"interrupted_seconds":2460`) {
		t.Fatalf("JSON status %d: %s%s", code, out, diagnostic)
	}
	single := &contract.JobTiming{ElapsedSeconds: 1051, CommandStarts: 1, LastRunSeconds: ptr(43.0)}
	if got := timingText(contract.StateSucceeded, "", single); got != "17m31s after it was sent · ran 43s" {
		t.Fatalf("single start timing: %q", got)
	}
}

func TestReservedCheckSelectsOnlyRequestedVariant(t *testing.T) {
	f, _ := newFake(t)
	f.waitFailure = http.StatusInternalServerError
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/resolve" {
			send(w, env.ResolveReport{Targets: []env.ResolveTarget{{
				Machine: "m1", Target: contract.ExecutionTarget{Platform: "fake"}, Eligible: true, DeviceIdentity: "card-A",
			}}})
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer server.Close()
	_, diagnostic, _ := runCLI(t, server.URL, "", "extension", "check", "--reserve", "--key", "window", "--gpu", "fake", "--device", "0", "--host", "m1", "fixture@1")
	if len(f.jobs) != 1 {
		t.Fatalf("missing check: %s", diagnostic)
	}
	for _, job := range f.jobs {
		x := contract.Extension{Digest: job.Spec.ExtensionDigest, Platforms: []string{"cpu", "fake"}}
		variants, err := env.Variants(job.Spec, &x)
		if err != nil || len(variants) != 1 || variants[0].Target.Platform != "fake" || job.Spec.CheckIdentity() != "card-A" {
			t.Fatalf("reserved check compiled to %v: %v", variants, err)
		}
	}
}

// A queue outage during a check's wait leaves the job queued (#3345).
func TestExtensionCheckWaitFailureKeepsJobQueued(t *testing.T) {
	f, url := newFake(t)
	f.resolveEligible, f.waitFailure = true, http.StatusInternalServerError
	f.add(contract.Job{ID: jobID, State: contract.StateQueued})
	_, diagnostic, code := runCLI(t, url, "", "extension", "check", "--gpu", "cpu", "--host", "m1", "fixture@1")
	var id string
	for _, j := range f.jobs {
		if j.Spec.Project == contract.ExtensionCheckProject {
			id = j.ID
		}
	}
	if code == 0 || id == "" || f.jobs[id].State != contract.StateQueued || slices.Contains(f.requests, "POST /api/jobs/cancel") ||
		!strings.Contains(diagnostic, "re-attach: myce wait "+id) {
		t.Fatalf("exit %d, requests %v: %q", code, f.requests, diagnostic)
	}
}

// The first invocation dies after the queue has committed the job. A fresh
// invocation has to recover the identity from the arguments alone.
func TestExtensionCheckReplaysAfterLostReply(t *testing.T) {
	f, _ := newFake(t)
	f.resolveEligible, f.finish = true, succeed(f, nil)
	firstCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var dropped atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/jobs" && dropped.CompareAndSwap(false, true) {
			reply := httptest.NewRecorder()
			f.ServeHTTP(reply, r)
			cancel()
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	args := []string{"check", "--gpu", "cpu", "--host", "m1", "fixture@1"}
	var out, diagnostic bytes.Buffer
	t.Setenv(contract.EnvQueue, srv.URL)
	t.Setenv(contract.EnvToken, token)
	firstErr := extension(firstCtx, stdio{in: strings.NewReader(""), out: &out, err: &diagnostic}, args)
	if !errors.Is(firstErr, context.Canceled) || !dropped.Load() {
		t.Fatalf("first check returned %v: %s %s", firstErr, out.String(), diagnostic.String())
	}
	run := func(extra ...string) {
		cmd := append([]string{"extension"}, args...)
		out, diagnostic, code := runCLI(t, srv.URL, "", append(cmd, extra...)...)
		if code != 0 || !strings.Contains(out, "PASS check fixture@1") {
			t.Fatalf("exit %d: %s %s", code, out, diagnostic)
		}
	}
	run("--digest", strings.Repeat("a", 64))
	f.mu.Lock()
	if len(f.jobs) != 1 || f.jobs[jobID].State != contract.StateSucceeded || f.jobs[jobID].Spec.WallTime != "" {
		t.Errorf("retry left %d jobs and original job %+v", len(f.jobs), f.jobs[jobID])
	}
	f.mu.Unlock()
	run("--key", "after-repair")
	run("--key", "after-repair")
	run("--timeout", "25h")
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.jobs) != 3 {
		t.Fatalf("fresh key, retry and changed timeout left %d jobs, want 3", len(f.jobs))
	}
	for _, j := range f.jobs {
		if j.Spec.WallTime == (25 * time.Hour).String() {
			return
		}
	}
	t.Fatal("authored timeout was lost")
}

func TestWaitExpiryReportsRecoveryOnlyOnce(t *testing.T) {
	h := contract.Reason{Code: contract.ReasonUpstream, Owner: contract.OwnerMycelium, Detail: "producer", Next: "nothing: it starts when the producer is accepted"}.Hold()
	for _, args := range [][]string{{"wait", jobID}, {"status", jobID}, {"logs", "--follow", jobID}} {
		f, url := newFake(t)
		j := contract.Job{ID: jobID, State: contract.StateFailed, DiagnosticCode: "give_up_at_reached", Hold: h}
		j.Next = j.FailureAction()
		f.add(j)
		out, diagnostic, _ := runCLI(t, url, "", args...)
		text := out + diagnostic
		if !strings.Contains(text, h.Summary()) || strings.Contains(text, h.Next) || strings.Count(text, "--supersedes "+j.ID) != 1 {
			t.Errorf("%v: %s", args, text)
		}
	}
}

func TestWaitReportsResultFilesWithoutJobLookups(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/wait" {
			t.Errorf("unexpected lookup %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "invalid wait", 400)
			return
		}
		var reply contract.WaitReply
		for _, id := range req.IDs {
			files := &contract.WaitResultFiles{Names: []string{"a/report.txt", "b/report.txt"}, More: 5, Bytes: 12000}
			if id == "expired" {
				files = &contract.WaitResultFiles{Names: []string{"old.txt"}, Expired: true}
			}
			reply.Jobs = append(reply.Jobs, contract.WaitState{ID: id, State: contract.StateSucceeded, ResultFiles: files})
		}
		send(w, reply)
	}))
	defer server.Close()
	out, diagnostic, code := runCLI(t, server.URL, "", "wait", "--summary", "ready", "expired")
	if code != 0 || out != "2 succeeded, 0 failed or cancelled\n" || diagnostic != "expired: Its files expired: old.txt.\nready: Its files: a/report.txt, b/report.txt and 5 more (12 kB total). To get them: myce result ready --out DIR\n" {
		t.Fatalf("wait exit %d: %q %q", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, server.URL, "", "wait", "a", "b", "c", "d", "e", "f", "g", "h", "i")
	if code != 0 || out != "9 succeeded, 0 failed or cancelled\n" || diagnostic != "To fetch retained files, repeat the wait with --out DIR.\n" {
		t.Fatalf("batch wait exit %d: %q %q", code, out, diagnostic)
	}
}

func TestWaitTimeoutWhileReadingOutput(t *testing.T) {
	var readingOutput atomic.Bool
	var available atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/wait":
			send(w, contract.WaitReply{Jobs: []contract.WaitState{{ID: jobID, State: contract.StateSucceeded}}})
		case "/api/jobs/" + jobID:
			if available.Load() {
				send(w, contract.Job{ID: jobID, State: contract.StateSucceeded})
				return
			}
			readingOutput.Store(true)
			<-r.Context().Done()
		case "/api/jobs/" + jobID + "/logs":
			send(w, []contract.Log{})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	out, diagnostic, code := runCLI(t, server.URL, "", "wait", "--timeout", "500ms", jobID)
	if !readingOutput.Load() || code != 0 || out != jobID+" succeeded\n" || diagnostic != "" {
		t.Fatalf("wait output read %t, code %d, stdout %q, stderr %q", readingOutput.Load(), code, out, diagnostic)
	}
	destination := filepath.Join(t.TempDir(), "my job's output")
	out, diagnostic, code = runCLI(t, server.URL, "", "wait", "--timeout", "500ms", "--out", destination, jobID)
	if code != 3 || !strings.Contains(diagnostic, jobID+" succeeded") ||
		!strings.Contains(diagnostic, "wait timed out during output retrieval") ||
		!strings.Contains(diagnostic, "without --timeout: myce wait '--out="+strings.ReplaceAll(destination, "'", `'\''`)+"' "+jobID) ||
		strings.Contains(diagnostic, "Outputs verified") {
		t.Fatalf("download timeout: exit %d, stdout %q, stderr %q", code, out, diagnostic)
	}
	available.Store(true)
	out, diagnostic, code = runCLI(t, server.URL, "", "wait", "--timeout", "500ms", jobID)
	if code != 0 || out != jobID+" succeeded\n" || diagnostic != "" {
		t.Fatalf("repeat wait: exit %d, stdout %q, stderr %q", code, out, diagnostic)
	}
}

func TestWaitAcrossProtocolBatches(t *testing.T) {
	ids := make([]string, 257)
	for i := range ids {
		ids[i] = fmt.Sprintf("job-%04d", i)
	}
	polls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		polls++
		want := ids[:256]
		if polls == 2 {
			want = ids[256:]
		}
		if !slices.Equal(req.IDs, want) {
			t.Errorf("poll %d requested %d IDs, want %d in order", polls, len(req.IDs), len(want))
		}
		rows := make([]contract.WaitState, 0, len(req.IDs))
		for _, id := range req.IDs {
			state, revision := contract.StateSucceeded, uint64(2)
			if polls == 1 {
				state, revision = contract.StateRunning, 1
			}
			if polls == 3 && req.After[id] != 1 {
				t.Errorf("poll lost revision for %s", id)
			}
			rows = append(rows, contract.WaitState{ID: id, State: state, Revision: revision})
		}
		send(w, contract.WaitReply{Jobs: rows})
	}))
	defer server.Close()
	out, diagnostic, code := runCLI(t, server.URL, "", append([]string{"wait"}, ids...)...)
	if code != 0 || polls != 3 || out != "257 succeeded, 0 failed or cancelled\n" || diagnostic != waitNotice {
		t.Fatalf("exit %d, polls %d: %q %q", code, polls, out, diagnostic)
	}
	t.Run("documented batch limit", func(t *testing.T) {
		guide, err := os.ReadFile("../../docs/jobs.md")
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("queue requests of up to %d IDs each", contract.WaitBatchSize)
		if !strings.Contains(strings.Join(strings.Fields(string(guide)), " "), want) {
			t.Errorf("the guide should describe the per-request limit as %q", want)
		}
	})
	for _, first := range []int{1, 2} {
		t.Run(fmt.Sprintf("hold-in-batch-%d", first), func(t *testing.T) {
			var calls atomic.Int64
			var repaired atomic.Bool
			held := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req contract.WaitRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				n := int(calls.Add(1))
				if !repaired.Load() && n > first && req.Seconds != 0 {
					t.Error("intervention waited for another revision")
				}
				if !repaired.Load() && n > first+1 {
					t.Error("repeated intervention scan")
					w.WriteHeader(400)
					return
				}
				var reply contract.WaitReply
				for _, id := range req.IDs {
					row := contract.WaitState{ID: id, State: contract.StateQueued, Revision: uint64(n)}
					if repaired.Load() {
						row.State = contract.StateSucceeded
					} else if n >= first && (id == ids[0] || id == ids[len(ids)-1]) {
						row.Hold = contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou,
							Detail: "repair " + id, Next: "resume after repairing the input"}.Hold()
					}
					reply.Jobs = append(reply.Jobs, row)
				}
				send(w, reply)
			}))
			defer held.Close()
			out, diagnostic, code := runCLI(t, held.URL, "", append([]string{"wait"}, ids...)...)
			if code != 5 || out != "" || strings.Count(diagnostic, "Action needed") != 1 || strings.Count(diagnostic, "repair job-0000") != 1 || strings.Count(diagnostic, "repair job-0256") != 1 {
				t.Fatalf("exit %d after %d calls: %q %q", code, calls.Load(), out, diagnostic)
			}
			repaired.Store(true)
			out, diagnostic, code = runCLI(t, held.URL, "", append([]string{"wait"}, ids...)...)
			if code != 0 || diagnostic != "" || out != "257 succeeded, 0 failed or cancelled\n" {
				t.Fatalf("reattach exit %d: %q %q", code, out, diagnostic)
			}
		})
	}
	t.Run("unreachable peer batch", func(t *testing.T) {
		f, _ := newFake(t)
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch calls.Add(1) {
			case 1:
				f.ServeHTTP(w, r)
			case 2:
				refuse(w, http.StatusServiceUnavailable, "queue_restarting")
			default:
				refuse(w, http.StatusNotFound, contract.CodeJobUnknown)
			}
		}))
		defer srv.Close()
		for _, id := range ids[:len(ids)-1] {
			j := contract.Job{ID: id, State: contract.StateQueued}
			if id == ids[0] {
				j.Hold = contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou,
					Detail: "repair input", Next: "resume after repairing the input"}.Hold()
			}
			f.add(j)
		}
		_, diagnostic, code := runCLI(t, srv.URL, "", append([]string{"wait"}, ids...)...)
		if calls.Load() != 2 || code != 5 || !strings.Contains(diagnostic, "repair input") || !strings.Contains(diagnostic, "Could not check all remaining jobs") {
			t.Fatalf("exit %d: %q", code, diagnostic)
		}
	})
}

func TestWaitPrefix(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/wait" {
			refuse(w, http.StatusNotFound, contract.CodeJobUnknown)
			return
		}
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		job := contract.WaitState{ID: jobID, Revision: 1, State: contract.StateRunning}
		if calls.Add(1) == 1 {
			if !slices.Equal(req.IDs, []string{"new"}) {
				t.Errorf("first read: %+v", req)
			}
		} else {
			if !slices.Equal(req.IDs, []string{jobID}) || req.After[jobID] != 1 {
				t.Errorf("repeat read: %+v", req)
			}
			job.State, job.Revision = contract.StateSucceeded, 2
		}
		send(w, contract.WaitReply{Jobs: []contract.WaitState{job}})
	}))
	defer srv.Close()
	_, diagnostic, code := runCLI(t, srv.URL, "", "wait", "new")
	if code != 0 || calls.Load() != 2 {
		t.Fatalf("exit %d, calls %d: %s", code, calls.Load(), diagnostic)
	}
}

func TestWaitStallIsNotAJobFailure(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 2 {
			send(w, contract.WaitReply{Jobs: []contract.WaitState{{ID: "demo", Revision: 1, State: contract.StateSucceeded}}})
			return
		}
		if r.URL.Path != "/api/wait" { // reading the output back is a courtesy
			refuse(w, http.StatusNotFound, contract.CodeJobUnknown)
			return
		}
		refuse(w, http.StatusInternalServerError, contract.CodeQueueStalled)
	}))
	defer srv.Close()
	out, diagnostic, code := runCLI(t, srv.URL, "", "wait", "demo", "--timeout", "5s")
	if code != 0 || out != "demo succeeded\n" || diagnostic != "" {
		t.Fatalf("recovered wait exit %d: %q %q", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, srv.URL, "", "wait", "demo", "--timeout", "100ms")
	if code != 3 || out != "" || !strings.Contains(diagnostic, "wait timed out") || strings.Contains(diagnostic, "jobs failed") {
		t.Fatalf("timed out wait exit %d: %q %q", code, out, diagnostic)
	}
}

func TestAgentWaitDownloadsFanOutAfterReconnectAndPeerFailures(t *testing.T) {
	f, _ := newFake(t)
	const parent, downstream, cancelled = "parent-job", "downstream-job", "cancelled-job"
	f.add(contract.Job{ID: parent, State: contract.StateSucceeded, FanOut: &contract.FanOutState{
		Children: []string{"child-a", "child-b"},
		Results: map[string]contract.PieceResult{
			"a": {OutputRefs: contract.FileManifest{"report.txt": f.put("first")}},
			"b": {OutputRefs: contract.FileManifest{"report.txt": f.put("second")}},
		},
	}})
	var disconnected atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/wait" {
			if !strings.HasPrefix(r.URL.Path, "/api/files/blobs/") && r.URL.Path != "/api/jobs/"+parent && r.URL.Path != "/api/jobs/"+downstream && r.URL.Path != "/api/jobs/"+cancelled {
				t.Errorf("unexpected result lookup %s", r.URL.Path)
			}
			f.ServeHTTP(w, r)
			return
		}
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.After[parent] > 0 && !disconnected.Swap(true) {
			refuse(w, http.StatusServiceUnavailable, "queue_restarting")
			return
		}
		rows := map[string]contract.WaitState{
			parent:     {ID: parent, State: contract.StateRunning, Revision: 1, Reason: "first piece accepted"},
			downstream: {ID: downstream, State: contract.StateQueued, Revision: 1, Reason: "waiting_on_upstream"},
			cancelled:  {ID: cancelled, State: contract.StateRunning, Revision: 1},
		}
		if req.After[parent] > 0 {
			for _, id := range req.IDs {
				if req.After[id] != 1 {
					t.Errorf("lost revision on reconnect: %+v", req)
				}
			}
			rows[parent] = contract.WaitState{ID: parent, State: contract.StateSucceeded, Revision: 2}
			rows[downstream] = contract.WaitState{ID: downstream, State: contract.StateFailed, Revision: 2,
				Reason: "report parser exited", Next: "fix the parser"}
			rows[cancelled] = contract.WaitState{ID: cancelled, State: contract.StateCancelled, Revision: 2}
		}
		var wait contract.WaitReply
		for _, id := range req.IDs {
			wait.Jobs = append(wait.Jobs, rows[id])
		}
		send(w, wait)
	}))
	defer srv.Close()

	dir := t.TempDir()
	out, diagnostic, code := runCLI(t, srv.URL, "", "wait", "--timeout", "10s", "--out", dir, parent, downstream, cancelled)
	for piece, expected := range map[string]string{"a": "first", "b": "second"} {
		data, err := os.ReadFile(filepath.Join(dir, parent, piece, "report.txt"))
		if err != nil || string(data) != expected {
			t.Errorf("piece %s: %q, %v", piece, data, err)
		}
	}
	if code != 1 || out != "" || !disconnected.Load() || strings.Count(diagnostic, "1 succeeded, 2 failed or cancelled") != 1 ||
		!strings.Contains(diagnostic, "Outputs verified: 2 file(s)") || !strings.Contains(diagnostic, "next: fix the parser") ||
		!strings.Contains(diagnostic, cancelled+" cancelled") || strings.Contains(diagnostic, "first piece") ||
		strings.Contains(diagnostic, "waiting_on_upstream") || strings.Contains(diagnostic, "still waiting") {
		t.Fatalf("exit %d: %q %q", code, out, diagnostic)
	}
}

func TestWaitResumeActionUsesQueueAndTypedTarget(t *testing.T) {
	for _, mode := range []string{"typed", "old queue", "two spaces", "newline", "control", "private joining file"} {
		t.Run(mode, func(t *testing.T) {
			const parent, child = "parent-job", "child-job"
			const private = "private'fixture-token"
			names := map[string]string{
				"two spaces":           "queue  config.json",
				"newline":              "queue\nconfig.json",
				"control":              "queue\tconfig.json",
				"private joining file": private + ".json",
			}
			h := contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou, Next: "fix it, then myce resume " + child}
			if mode != "old queue" {
				h.ResumeJob = parent
			}
			var resumed atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/wait":
					send(w, contract.WaitReply{Jobs: []contract.WaitState{{ID: child, State: contract.StatePaused, Hold: h.Hold()}}})
				case "/api/jobs/" + child:
					send(w, contract.Job{ID: child, State: contract.StatePaused, Hold: h.Hold()})
				case "/api/jobs/" + parent:
					send(w, contract.Job{ID: parent, State: contract.StatePaused})
				case "/api/jobs/" + parent + "/resume":
					resumed.Store(true)
					send(w, struct{}{})
				default:
					http.NotFound(w, r)
				}
			})
			server := httptest.NewUnstartedServer(handler)
			t.Cleanup(server.Close)
			t.Setenv(contract.EnvToken, token)
			t.Setenv(contract.EnvQueue, "")
			t.Setenv(contract.EnvJoin, "")
			var connection []string
			if name, ok := names[mode]; ok {
				server.StartTLS()
				path := filepath.Join(t.TempDir(), name)
				joinToken := token
				if mode == "private joining file" {
					joinToken = private
				}
				doc := fmt.Sprintf(`{"version":1,"address":%q,"fingerprint":"%x","token":%q}`,
					server.URL, sha256.Sum256(server.Certificate().Raw), joinToken)
				if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
					t.Fatal(err)
				}
				t.Setenv(contract.EnvToken, "")
				connection = []string{"--joining-file", path}
			} else {
				server.Start()
				connection = []string{"--queue", server.URL}
			}
			call := func(args []string) (string, string, int) {
				var out, diagnostic bytes.Buffer
				code := Main(args, strings.NewReader(""), &out, &diagnostic)
				return out.String(), diagnostic.String(), code
			}
			_, diagnostic, code := call(append([]string{"wait", child}, connection...))
			if code != 5 || strings.Contains(diagnostic, "fixture-token") || strings.Contains(diagnostic, "myce resume "+child) {
				t.Fatalf("wait exited %d: %s", code, diagnostic)
			}
			status, _, code := call(append([]string{"status", child}, connection...))
			if code != 0 {
				t.Fatalf("status exited %d", code)
			}
			for _, output := range []string{diagnostic, status} {
				if mode != "typed" && mode != "two spaces" {
					if strings.Contains(output, "myce resume") || !strings.Contains(output, "same queue and authentication") {
						t.Fatalf("expected plain guidance: %s", output)
					}
					continue
				}
				_, command, found := strings.Cut(strings.TrimSpace(output), "then run ")
				if !found {
					t.Fatalf("no resume command: %s", output)
				}
				argv, err := exec.Command("sh", "-c", `myce() { printf '%s\0' "$@"; }; `+command).Output()
				if err != nil {
					t.Fatal(err)
				}
				args := strings.Split(strings.TrimSuffix(string(argv), "\x00"), "\x00")
				if !slices.Equal(args, append([]string{"resume", parent}, connection...)) {
					t.Fatalf("unexpected arguments: %q", args)
				}
				resumed.Store(false)
				if _, diagnostic, code := call(args); code != 0 || !resumed.Load() {
					t.Fatalf("printed resume exited %d: %s", code, diagnostic)
				}
			}
		})
	}
}

func TestAgentWaitReturnsOneInterventionAndCanReattach(t *testing.T) {
	f, url := newFake(t)
	hold := func(code, next string) *contract.Hold {
		return contract.Reason{Code: code, Owner: contract.OwnerYou, Detail: "fixture", Next: next}.Hold()
	}
	f.add(contract.Job{ID: "parent", State: contract.StateQueued, PieceHolds: []contract.PieceHold{
		{Count: 2, Hold: *hold(contract.ReasonCantRunAnywhere, "add a variant")},
		{Count: 3, Hold: *hold(contract.ReasonParityRequired, "compare outputs before myce parity add")},
		{Count: 1, Hold: *contract.Reason{Code: contract.ReasonRetrying, Owner: contract.OwnerMycelium}.Hold()},
	}})
	f.add(contract.Job{ID: "peer", State: contract.StatePaused, Hold: hold(contract.ReasonNeedsYou, "fix the inputs")})
	out, diagnostic, code := runCLI(t, url, "", "wait", "parent", "peer")
	if code != 5 || out != "" || strings.Count(diagnostic, "Action needed") != 1 ||
		!strings.Contains(diagnostic, "parent (2 pieces)") || !strings.Contains(diagnostic, "next: add a variant") ||
		!strings.Contains(diagnostic, "parent (3 pieces)") || !strings.Contains(diagnostic, "myce parity add") ||
		!strings.Contains(diagnostic, "next: fix the inputs") || strings.Contains(diagnostic, "retrying") {
		t.Fatalf("exit %d: %q %q", code, out, diagnostic)
	}
	parentFile, peerFile := f.put("first"), f.put("second")
	f.mu.Lock()
	f.jobs["parent"].OutputRefs = contract.FileManifest{"proof.txt": parentFile}
	f.jobs["peer"].OutputRefs = contract.FileManifest{"proof.txt": peerFile}
	f.jobs["parent"].State, f.jobs["parent"].PieceHolds = contract.StateSucceeded, nil
	f.jobs["peer"].State, f.jobs["peer"].Hold = contract.StateSucceeded, nil
	f.mu.Unlock()
	out, diagnostic, code = runCLI(t, url, "", "wait", "parent", "peer")
	if code != 0 || diagnostic != "" || out != "2 succeeded, 0 failed or cancelled\n" {
		t.Fatalf("reattach exit %d: %q %q", code, out, diagnostic)
	}
	dir := t.TempDir()
	out, diagnostic, code = runCLI(t, url, "", "wait", "--out", dir, "parent", "peer")
	if code != 0 || diagnostic != "" || out != "2 succeeded. Verified 2 files.\n" {
		t.Fatalf("download exit %d: %q %q", code, out, diagnostic)
	}
	for id, want := range map[string]string{"parent": "first", "peer": "second"} {
		got, err := os.ReadFile(filepath.Join(dir, id, "proof.txt"))
		if err != nil || string(got) != want {
			t.Fatalf("%s output: %q, %v", id, got, err)
		}
	}
}

// One wait covers a batch: it ends once only stalled jobs are left, names
// each cause once, and the same facts are one lookup away afterwards.
func TestWaitReportsBatchWithStall(t *testing.T) {
	f, url := newFake(t)
	stall := &contract.Stall{QuietSeconds: 577, LongestRunSeconds: 87, Runs: 3, Machine: "m1"}
	f.add(contract.Job{ID: "good", State: contract.StateSucceeded})
	for _, id := range []string{"bad1", "bad2"} {
		f.add(contract.Job{ID: id, State: contract.StateFailed, Reason: "exit status 2", Next: "read myce logs " + id})
	}
	f.add(contract.Job{ID: "hung", State: contract.StateRunning, Stall: stall})
	f.add(contract.Job{ID: "slow", State: contract.StateRunning})
	if _, diagnostic, code := runCLI(t, url, "", "wait", "good", "bad1", "bad2", "hung", "slow", "--timeout", "1s"); code != 3 {
		t.Fatalf("a working job must keep the wait open: exit %d: %q", code, diagnostic)
	}
	f.mu.Lock()
	f.jobs["slow"].State = contract.StateSucceeded
	f.mu.Unlock()
	out, diagnostic, code := runCLI(t, url, "", "wait", "good", "bad1", "bad2", "hung", "slow")
	want := `2 succeeded, 2 failed or cancelled, 1 stalled so far. Stalled jobs keep running.
hung stalled: no CPU, disk, GPU or output for 9m37s on m1; 3 finished runs took at most 1m27s; next: inspect with myce logs hung or keep waiting with myce wait --verbose hung
bad1 bad2 failed. exit status 2; next: read myce logs JOB_ID
`
	if code != 5 || out != "" || diagnostic != want {
		t.Fatalf("exit %d: %q\n%s", code, out, diagnostic)
	}
	f.mu.Lock()
	f.status = contract.CompactStatus{Jobs: []contract.CompactJob{
		{ID: "good", Name: "a", State: contract.StateSucceeded}, {ID: "slow", Name: "a", State: contract.StateSucceeded},
		{ID: "bad1", Name: "gate", State: contract.StateFailed, Reason: "exit status 2", Next: "read myce logs bad1"},
		{ID: "bad2", Name: "gate", State: contract.StateFailed, Reason: "exit status 2", Next: "read myce logs bad2"},
		{ID: "piece", Parent: "bad1", Name: "gate", State: contract.StateFailed, Reason: "exit status 2"},
		{ID: "wrong", Name: "fit", State: contract.StateSucceeded, Reason: "its result was found wrong", Next: "run it again",
			RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Refused: "different"}}},
		{ID: "fan", Name: "sweep", State: contract.StateCancelled, RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Refused: "different"}}},
		{ID: "used", Parent: "fan", Name: "sweep", State: contract.StateSucceeded, Reason: "its result was found wrong", Next: "run it again", RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Refused: "different"}}},
		{ID: "whole", Name: "sweep", State: contract.StateFailed, Reason: "b failed. Also, the result of a was found wrong", RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Refused: "different"}}},
		{ID: "named", Parent: "whole", Name: "sweep", State: contract.StateSucceeded, Reason: "its result was found wrong", RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Refused: "different"}}},
		{ID: "right", Name: "fit", State: contract.StateSucceeded, RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda"}}},
		{ID: "hung", Name: "gate", State: contract.StateRunning, Stall: stall}}}
	f.mu.Unlock()
	out, diagnostic, code = runCLI(t, url, "", "status", "--project", "p", "--since", "24h")
	want = `p: 4 succeeded, 3 failed, 1 stalled, 1 cancelled
bad1 bad2 gate failed. exit status 2; next: read myce logs JOB_ID
wrong fit must not be used: its result was found wrong; next: run it again
used sweep must not be used: its result was found wrong; next: run it again
whole sweep failed. b failed. Also, the result of a was found wrong; next: check myce status whole
hung gate stalled: no CPU, disk, GPU or output for 9m37s on m1; 3 finished runs took at most 1m27s; next: inspect with myce logs hung or keep waiting with myce wait --verbose hung
`
	if code != 0 || diagnostic != "" || out != want {
		t.Fatalf("exit %d: %q\n%s", code, diagnostic, out)
	}
}

func TestHealthSummaryKeepsActionableWaits(t *testing.T) {
	f, url := newFake(t)
	upstream := func(id string) *contract.Hold {
		return &contract.Hold{Code: contract.ReasonUpstream, Owner: contract.OwnerMycelium, Detail: id}
	}
	f.health.Waiting = []contract.WaitState{
		{ID: "first", State: contract.StateQueued, Hold: upstream("a")},
		{ID: "second", State: contract.StateQueued, Hold: upstream("b")},
		{ID: "parent", State: contract.StateQueued, PieceHolds: []contract.PieceHold{{Count: 1, Hold: *upstream("c")}}},
		{ID: "peer", State: contract.StateQueued, PieceHolds: []contract.PieceHold{{Count: 1, Hold: *upstream("d")}}},
		{ID: "repair", State: contract.StateQueued, Hold: &contract.Hold{Code: contract.ReasonUpstream, Owner: contract.OwnerYou, Next: "fix input"}},
	}
	out, err, code := runCLI(t, url, "", "health", "--summary")
	if code != 0 || !strings.Contains(out, "2 jobs, example first") || !strings.Contains(out, "2 jobs, example parent") || !strings.Contains(out, "fix input") || strings.Contains(out, "second") {
		t.Fatalf("summary: %s %s", out, err)
	}
	out, err, code = runCLI(t, url, "", "health")
	if code != 0 || !strings.Contains(out, "second") || !strings.Contains(out, "peer") {
		t.Fatalf("full: %s %s", out, err)
	}
}

func TestHealthPrintsRetryingWebhooks(t *testing.T) {
	var out bytes.Buffer
	report := contract.HealthReport{Webhooks: &contract.WebhookFailures{
		SubmissionRetrying: 2, CompletionRetrying: 4,
		SubmissionCauses: contract.WebhookRetries{"receiver_unreachable": 2},
		CompletionCauses: contract.WebhookRetries{"receiver_http_409": 3, "receiver_http_503": 1},
	}}
	if err := printHealth(&out, report, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Webhook delivery retrying after failure (2 submission, 4 completion)") {
		t.Fatalf("missing webhook failures in %q", out.String())
	}
	for _, want := range []string{"2 submission (receiver_unreachable)", "DNS", "1 completion (receiver_http_503)", "3 completion (receiver_http_409)", "delivery_id", "2xx"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %s in %q", want, out.String())
		}
	}
}

func TestHealthSaysWhatIsWrongWithAWorker(t *testing.T) {
	var out bytes.Buffer
	now := time.Date(2026, 12, 23, 15, 42, 0, 0, time.UTC)
	report := contract.HealthReport{Now: now, Machines: []contract.MachineHealth{
		{ID: "dedicated", MachineCare: "restart pending"},
		{ID: "away", Down: true, LastSeen: now.Add(-200 * time.Second)},
		{ID: "clearing", Leftover: &contract.BuildCleanupHold{Cause: contract.Cause{Reason: "an installer is waiting for the kernel"}}},
		{ID: "watched", OOMD: "user@1000.service"},
		{ID: "held", UnconfirmedReleases: []contract.UnconfirmedRelease{{
			Ref: contract.AttemptRef{Job: "original", Attempt: 2}, Devices: []string{"xpu:0"}, Since: now.Add(-2 * time.Minute),
		}}},
	}}
	if err := printHealth(&out, report, false); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"dedicated\n  Machine care: restart pending", "away\n  DOWN: its worker has not checked in for 3m20s.",
		"clearing\n  Clearing a stopped environment setup: an installer is waiting for the kernel. It keeps only its own folder and memory",
		"held\n  Release unconfirmed for attempt original/2 on xpu:0 after 2m0s.",
		"watched\n  systemd-oomd watches user@1000.service", "sudo systemctl set-property user@1000.service ManagedOOMMemoryPressure=auto"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}

func TestHealthPrintsReliability(t *testing.T) {
	var out bytes.Buffer
	report := contract.HealthReport{Reliability: &contract.Reliability{Ran: 200, Affected: 3, Interrupted: 1,
		Faults: []contract.AttemptTally{{Cause: "contact_expired", Jobs: 1, Attempts: 2, Hours: 1.5}},
		Yields: &contract.AttemptTally{Cause: "scarce_yield", Jobs: 4, Attempts: 9, Hours: 6}}}
	if err := printHealth(&out, report, true); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Mycelium delayed or broke 3 of 200 jobs with an attempt that ended (1.5%). For 1 of those jobs, the command had already started.",
		"contact expired: 1 job, 2 attempts, 1.5 h.",
		"Policy stops, not faults: 4 jobs gave up a scarce machine in 9 stops, 6.0 h.",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}

func TestEntryRunIncludesPortabilityInReceiptOutput(t *testing.T) {
	f, url := newFake(t)
	f.keys["portability"] = jobID
	f.add(contract.Job{ID: jobID, State: contract.StateQueued, Portability: &contract.JobPortability{
		FleetMachines: 2, EligibleMachines: 1, Blocked: []contract.PortabilityBlock{
			{Machine: "mac", Cause: contract.CapacityVariant, Targets: []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "metal"}}},
		},
	}})
	t.Chdir(project(t))
	stdout, stderr, code := runCLI(t, url, "", "run", "--entry", "report", "--key", "portability")
	var r entryRunReply
	if err := json.Unmarshal([]byte(stdout), &r); code != 0 || err != nil || r.Portability == nil ||
		r.Portability.EligibleMachines != 1 || !strings.Contains(stderr, "darwin/arm64/metal") {
		t.Fatalf("exit %d stdout %q stderr %q decode %v", code, stdout, stderr, err)
	}
}

func TestSubmissionNoticePrintsConfirmedMissingTools(t *testing.T) {
	for _, tc := range []struct {
		tools    []string
		wantLink bool
	}{
		{[]string{"ffmpeg", "uv"}, true},
		{[]string{"uv", "xcodebuild"}, false},
	} {
		var out strings.Builder
		j := contract.Job{State: contract.StateQueued, Portability: &contract.JobPortability{MissingTools: tc.tools}}
		submissionNotice(&out, j, contract.Spec{}, "")
		text := out.String()
		want := "This job is waiting. No computer that could run it has: " + strings.Join(tc.tools, ", ") + ". It will start when one does.\n"
		if !strings.HasPrefix(text, want) ||
			strings.Contains(text, "environments.md#tools-for-a-command") != tc.wantLink {
			t.Fatalf("submission notice for %v: %q", tc.tools, text)
		}
	}
}

func TestStatusPrintsWorkerBinaryAndService(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"host_states":{"worker-a/xpu:1":"off: maintenance"},"hyphas":[{"id":"worker-a","version":"v7.0.1","worker_service":"pending: local unit differs from generated unit"}]}`)
	}))
	defer srv.Close()
	out, stderr, code := runCLI(t, srv.URL, "", "status")
	if code != 0 || !strings.Contains(out, "worker-a reported binary v7.0.1 · worker service pending: local unit differs from generated unit") {
		t.Fatalf("plain status exit %d: stdout %q, stderr %q", code, out, stderr)
	}
	if !strings.Contains(out, "worker-a/xpu:1 is off: maintenance") || !strings.Contains(out, "next: myce host status worker-a\n") {
		t.Fatalf("device hold should point to its host: %q", out)
	}
}

func TestStatusPrintsWheelImageWithdrawal(t *testing.T) {
	const reason = "the worker could not create a copy-on-write environment view"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"hyphas":[{"id":"worker-a","detail":%q,"wheel_image_view_failure":%q}]}`, "wheel images: "+reason, reason)
	}))
	defer srv.Close()
	out, stderr, code := runCLI(t, srv.URL, "", "status")
	if code != 0 || !strings.Contains(out, "worker-a") || !strings.Contains(out, reason) {
		t.Fatalf("plain status exit %d: stdout %q, stderr %q", code, out, stderr)
	}
}

func TestStatusPrintsStartupResourceWarning(t *testing.T) {
	const warning = "Worker process's visible cgroup limits at startup: 8 GiB RAM, 2 CPU cores."
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"hyphas":[{"id":"worker-a","cgroup_warning":%q}]}`, warning)
	}))
	defer srv.Close()
	out, stderr, code := runCLI(t, srv.URL, "", "status")
	if code != 0 || !strings.Contains(out, "worker-a "+warning) {
		t.Fatalf("plain status exit %d: stdout %q, stderr %q", code, out, stderr)
	}
}

// A wrong token is refused, and the refusal never echoes the token used.
func TestUnauthenticated(t *testing.T) {
	_, url := newFake(t)
	t.Setenv(contract.EnvQueue, url)
	t.Setenv(contract.EnvToken, "")
	var out, errOut bytes.Buffer
	code := Main([]string{"status", "--token", "wrong-token-value"}, strings.NewReader(""), &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), contract.CodeAuthRequired) || strings.Contains(errOut.String(), "wrong-token-value") {
		t.Fatalf("exit %d stderr %q", code, errOut.String())
	}
}

// project is a fixture checkout: an adapter with two plain entries
// (report is the default) and a batch file.
func project(t *testing.T) string {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, ".mycelium"), 0o755)
	os.WriteFile(filepath.Join(dir, ".mycelium", "adapter.yaml"), []byte("project: example\ndefault: report\nentries:\n  report:\n    run: {command: [sh, -c, echo report]}\n  e:\n    run: {command: [\"true\"]}\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "job.yaml"), []byte("name: batch\nproject: example\nrun: {command: [\"true\"]}\n"), 0o644)
	os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(".mycelium/receipts/\n"), 0o644)
	commitProject(t, dir)
	return dir
}

func commitProject(t *testing.T, dir string) {
	t.Helper()
	for _, args := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "fixture"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
}

func TestRunNarrowsSavedEntryOS(t *testing.T) {
	t.Chdir(project(t))
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(`
project: example
entries:
  report:
    run: {command: [echo, report]}
    targets: [{os: linux, arch: amd64}, {os: darwin, arch: arm64}]
    requirement_reasons: {target: verify both system families}
  portable:
    run: {command: [echo, portable]}
`), 0600); err != nil {
		t.Fatal(err)
	}
	f, url := newFake(t)
	f.resolveEligible = true
	for _, tc := range []struct {
		entry, system, diagnostic string
	}{
		{"report", "macos/arm64", ""},
		{"report", "linux/arm64", "linux/amd64, macos/arm64"},
		{"portable", "macos/arm64", ""},
	} {
		t.Run(tc.entry+"/"+tc.system, func(t *testing.T) {
			_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--entry", tc.entry, "--os", tc.system)
			if tc.diagnostic != "" {
				if code != 64 || !strings.Contains(diagnostic, tc.diagnostic) {
					t.Fatalf("exit %d, diagnostic %q", code, diagnostic)
				}
				return
			}
			var req adviceRequest
			if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &req) != nil || req.Spec == nil ||
				!slices.Equal(req.Spec.Targets, []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64"}}) {
				t.Fatalf("exit %d, diagnostic %q, request %+v", code, diagnostic, req)
			}
		})
	}
	keys := map[string]string{}
	for _, system := range []string{"macos", "linux", "macos/arm64", "darwin/arm64", "Mac", "OSX"} {
		var spec contract.Spec
		_, diagnostic, code := runCLI(t, url, "", "run", "--id-only", "--entry", "report", "--os", system+": native filesystem coverage")
		if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec) != nil || spec.SubmissionKey == "" {
			t.Fatalf("submit %s: exit %d, diagnostic %q, spec %+v", system, code, diagnostic, spec)
		}
		want := contract.ExecutionTarget{OS: "darwin", Arch: "arm64"}
		if system == "linux" {
			want = contract.ExecutionTarget{OS: "linux", Arch: "amd64"}
		}
		if !slices.Equal(spec.Targets, []contract.ExecutionTarget{want}) {
			t.Errorf("submit %s: targets %+v, want %+v", system, spec.Targets, want)
		}
		if spec.RequirementReasons["target"] != "verify both system families; native filesystem coverage" {
			t.Errorf("submit %s: target reasons %v", system, spec.RequirementReasons)
		}
		keys[system] = spec.SubmissionKey
	}
	if keys["macos"] != keys["macos/arm64"] || keys["macos"] != keys["darwin/arm64"] ||
		keys["macos"] != keys["Mac"] || keys["macos"] != keys["OSX"] || keys["macos"] == keys["linux"] {
		t.Fatalf("submission keys don't reflect narrowed targets: %v", keys)
	}
	if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--entry", "portable", "--os", "macos/arm64", "--class", "production"); code != 64 ||
		!strings.Contains(diagnostic, "production") || !strings.Contains(diagnostic, "targets") {
		t.Fatalf("production without declared targets: exit %d, diagnostic %q", code, diagnostic)
	}
}

func TestRunBareOSRefusesWithoutChangingLocalReceipt(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	sub, unlock, err := author.LockEntry(t.Context(), "", "report", contract.Overrides{OS: "linux"})
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	if err := author.RecordJob(sub.Receipt, contract.Job{ID: "1111111111111111", State: contract.StateSucceeded}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(sub.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	out, diagnostic, code := runCLI(t, url, "", "run", "--id-only", "--entry", "report", "--os", "linux")
	if code != 64 || out != "" || !strings.Contains(diagnostic, "myce run --os 'linux: verify the linux kernel name' -- uname -s") || len(f.requests) != 0 {
		t.Fatalf("retry exited %d with %q, %q, requests %v", code, out, diagnostic, f.requests)
	}
	if after, err := os.ReadFile(sub.Receipt); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("retry changed the existing receipt: %v", err)
	}
}

func TestRunOSReasonSpellings(t *testing.T) {
	t.Chdir(project(t))
	const reason = "checks APFS behavior"
	f, url := newFake(t)
	for _, args := range [][]string{
		{"--os", "darwin", "--reason", reason},
		{"--os", "darwin: " + reason},
		{"--needs", "{os: darwin}", "--reason", reason},
		{"--needs", "{os: 'darwin: " + reason + "'}"},
	} {
		argv := slices.Concat([]string{"run", "--id-only"}, args, []string{"--", "uname", "-s"})
		_, diagnostic, code := runCLI(t, url, "", argv...)
		var spec contract.Spec
		if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec) != nil ||
			!slices.Equal(spec.Targets, []contract.ExecutionTarget{{OS: "darwin"}}) || spec.RequirementReasons["target"] != reason {
			t.Fatalf("%v: exit %d, diagnostic %q, targets %v, reasons %v", args, code, diagnostic, spec.Targets, spec.RequirementReasons)
		}
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--needs", "{os: darwin}"}, "myce run --os 'macos:"},
		{[]string{"--os", "darwin", "--reason", " "}, "give an OS and a reason"},
		{[]string{"--reason", reason}, "use --reason with an OS"},
		{[]string{"--wrong"}, "See myce run --help."},
	} {
		requests := len(f.requests)
		argv := slices.Concat([]string{"run"}, tc.args, []string{"--", "uname", "-s"})
		_, diagnostic, code := runCLI(t, url, "", argv...)
		if code != 64 || !strings.Contains(diagnostic, tc.want) || strings.Contains(diagnostic, "Usage:") || len(f.requests) != requests {
			t.Fatalf("%v: exit %d, diagnostic %q, requests %v", tc.args, code, diagnostic, f.requests[requests:])
		}
	}
}

func TestRunBareOSLeavesKeyAvailable(t *testing.T) {
	for _, fix := range []string{"remove", "explain"} {
		t.Run(fix, func(t *testing.T) {
			t.Chdir(project(t))
			f, url := newFake(t)
			args := []string{"run", "--id-only", "--queue", strings.Replace(url, "//", "//test-user:test-password@", 1)}
			opts := []string{"--", "echo", "test-command"}
			if fix == "remove" {
				args = append(args, "--key", fix)
				opts = []string{"--entry", "report"}
			}
			out, diagnostic, code := runCLI(t, url, "", slices.Concat(args, []string{"--os", "linux"}, opts)...)
			if code != 64 || out != "" || strings.Contains(diagnostic, "test-password") || strings.Contains(diagnostic, "test-command") ||
				!strings.Contains(diagnostic, "A filtered test can pass without running anything") {
				t.Fatalf("refusal exited %d with %q, %q", code, out, diagnostic)
			}
			if _, err := os.Stat(".mycelium/receipts"); !os.IsNotExist(err) || len(f.requests) != 0 {
				t.Fatalf("refusal staged work or queried the queue: %v, %v", err, f.requests)
			}
			if fix == "explain" {
				args = append(args, "--os", "linux: coverage")
			}
			out, diagnostic, code = runCLI(t, url, "", append(args, opts...)...)
			if code != 0 || f.jobs[strings.TrimSpace(out)] == nil {
				t.Fatalf("corrected run exited %d with %q, %q", code, out, diagnostic)
			}
		})
	}
}

func TestRunBareOSPreservesProtectedSpec(t *testing.T) {
	t.Chdir(project(t))
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(`
project: example
entries:
  production:
    class: production
    targets: [{os: linux, arch: amd64}, {os: darwin, arch: arm64}]
    run: {command: ["true"]}
  deadline:
    run: {command: ["true"]}
  saved-deadline:
    priority: deadline
    deadline: "2099-01-01T00:00:00Z"
    run: {command: ["true"]}
  ephemeral:
    advanced: {worker_data: ephemeral}
    run: {command: ["true"]}
`), 0600); err != nil {
		t.Fatal(err)
	}
	f, url := newFake(t)
	for _, entry := range []string{"production", "deadline", "saved-deadline", "ephemeral"} {
		args := []string{"run", "--id-only", "--entry", entry, "--os", "macos/arm64"}
		if entry == "deadline" {
			args = append(args, "--class", "deadline", "--deadline", "2099-01-01T00:00:00Z")
		}
		id, diagnostic, code := runCLI(t, url, "", args...)
		var spec contract.Spec
		if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec) != nil ||
			!slices.Equal(spec.Targets, []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64"}}) || len(spec.RequirementReasons) != 0 {
			t.Fatalf("%s: exited %d, %q, spec targets %+v, reasons %+v", entry, code, diagnostic, spec.Targets, spec.RequirementReasons)
		}
		wire := f.bodies["POST /api/jobs"]
		retry, diagnostic, code := runCLI(t, url, "", args...)
		if code != 0 || retry != id || f.bodies["POST /api/jobs"] != wire {
			t.Fatalf("%s retry: exited %d, %q, job %q (was %q)", entry, code, diagnostic, retry, id)
		}
	}
	if slices.Contains(f.requests, "POST /api/submissions") {
		t.Fatalf("a protected submission required recovery: %+v", f.requests)
	}
	_, diagnostic, code := runCLI(t, url, "", "run", "--id-only", "--entry", "deadline", "--class", "deadline", "--os", "macos")
	if code != 64 || !strings.Contains(diagnostic, "Remove --os") {
		t.Fatalf("deadline without date: exited %d, %q", code, diagnostic)
	}
}

func TestInvalidWorkerDataRefusedBeforeUpload(t *testing.T) {
	t.Chdir(project(t))
	files := map[string]string{
		".mycelium/adapter.yaml": `
project: example
entries:
  report:
    advanced: {worker_data: Ephemeral}
    run: {command: [cat, payload.txt]}
`,
		"job.yaml": `
name: report
project: example
advanced: {worker_data: Ephemeral}
run: {command: [cat, payload.txt]}
inputs: {payload.txt: payload.txt}
`,
		"payload.txt": "fixture payload",
	}
	for name, data := range files {
		if err := os.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{{"run", "--id-only", "--entry", "report"}, {"submit", "job.yaml"}} {
		f, url := newFake(t)
		out, diag, code := runCLI(t, url, "", args...)
		f.mu.Lock()
		requests := slices.Clone(f.requests)
		f.mu.Unlock()
		if code == 0 || out != "" || !strings.Contains(diag, "worker_data must be empty (the default) or ephemeral") || len(requests) != 0 {
			t.Errorf("%v: exit %d, stdout %q, diagnostic %q, requests %v", args, code, out, diag, requests)
		}
	}
}

func TestRunSavedEntryOverrides(t *testing.T) {
	t.Chdir(project(t))
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(`
project: example
entries:
  report:
    run: {command: [echo, report]}
    outputs: {original.txt: reports}
  private:
    advanced: {worker_data: ephemeral}
    run: {command: [echo, private]}
`), 0600); err != nil {
		t.Fatal(err)
	}
	f, url := newFake(t)
	for _, mode := range []string{"--resolve", "--detach"} {
		for _, project := range []string{"other", "Example", " example", "example ", ""} {
			_, diagnostic, code := runCLI(t, url, "", "run", mode, "--entry", "report", "--project="+project)
			if code != 64 || !strings.Contains(diagnostic, "must match the adapter project") || len(f.requests) != 0 {
				t.Fatalf("%s project %q: exit %d, diagnostic %q, requests %v", mode, project, code, diagnostic, f.requests)
			}
		}
	}
	for _, mode := range []string{"--resolve", "--detach"} {
		_, diagnostic, code := runCLI(t, url, "", "run", mode, "--entry", "private", "--output", "extra.txt")
		if code != 64 || !strings.Contains(diagnostic, "the entry owner can declare the file") || len(f.requests) != 0 {
			t.Fatalf("%s ephemeral output: exit %d, diagnostic %q, requests %v", mode, code, diagnostic, f.requests)
		}
	}
	for _, mode := range []string{"--detach", "--id-only"} {
		out, diagnostic, code := runCLI(t, url, "", "run", mode, "--entry", "report", "--project", "example",
			"--name", "one run", "--output", "original.txt", "--output", "extra.txt")
		var spec contract.Spec
		if code != 0 || out != jobID+"\n" || diagnostic != "" ||
			json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec) != nil || spec.Project != "example" || spec.Name != "one run" ||
			!maps.Equal(spec.Outputs, map[string]string{"original.txt": "reports", "extra.txt": "results"}) {
			t.Fatalf("%s: exit %d, stdout %q, diagnostic %q, spec %+v", mode, code, out, diagnostic, spec)
		}
	}
}

func TestRunSavedEntryDetachNotifies(t *testing.T) {
	for _, tc := range []struct {
		label, env string
		flags      []string
	}{
		{"inherited receiver", "agent", nil},
		{"explicit receiver", "inherited", []string{"--notify", "agent"}},
	} {
		t.Run(tc.label, func(t *testing.T) {
			t.Chdir(project(t))
			f, _ := newFake(t)
			var target string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/api/jobs/notify" {
					f.mu.Lock()
					target = r.Header.Get(contract.HeaderCompletionTarget)
					f.mu.Unlock()
				}
				f.ServeHTTP(w, r)
			}))
			defer srv.Close()
			t.Setenv(contract.EnvQueue, srv.URL)
			t.Setenv(contract.EnvToken, token)
			t.Setenv("MYCE_NOTIFY", tc.env)
			var out, diag bytes.Buffer
			args := append([]string{"run", "--detach", "--entry", "report"}, tc.flags...)
			code := Main(args, strings.NewReader(""), &out, &diag)
			f.mu.Lock()
			defer f.mu.Unlock()
			if code != 0 || out.String() != jobID+"\n" || target != "agent" || slices.Contains(f.requests, "POST /api/jobs") {
				t.Fatalf("exit %d, output %q, diagnostic %q, receiver %q, requests %v", code, &out, &diag, target, f.requests)
			}
		})
	}
}

type diagnosticWriter func([]byte) (int, error)

func (w diagnosticWriter) Write(p []byte) (int, error) { return w(p) }

func TestRunAnnouncesLargestNamedInputsBeforeUpload(t *testing.T) {
	t.Chdir(t.TempDir())
	write := func(name, contents string, size int64) {
		t.Helper()
		if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(name, size); err != nil {
			t.Fatal(err)
		}
	}
	write("main.py", "import helper\n", int64(len("import helper\n")))
	write("helper.py", "# keep this comment\n", 2_000_000)
	args := []string{"run", "--id-only"}
	for i := range 6 {
		name := fmt.Sprintf("f%d.txt", i)
		write(name, "", 1)
		args = append(args, "--input", name)
	}
	write("large.bin", "", 3_000_000)
	args = append(args, "--input", "large.bin", "--", "python3", "main.py")
	const notice = "Also sending 5.0 MB total: large.bin (3.0 MB), helper.py (2.0 MB)"
	f, _ := newFake(t)
	var diag bytes.Buffer
	var announced, sawUpload atomic.Bool
	w := diagnosticWriter(func(p []byte) (int, error) {
		if strings.Contains(string(p), notice) {
			announced.Store(true)
		}
		return diag.Write(p)
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/files/uploads/" && !sawUpload.Swap(true) {
			if !announced.Load() {
				t.Error("largest inputs and total were not announced before the first upload")
			}
		}
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	t.Setenv(contract.EnvQueue, srv.URL)
	t.Setenv(contract.EnvToken, token)
	t.Setenv("MYCE_NOTIFY", "")
	if code := Main(args, strings.NewReader(""), io.Discard, w); code != 0 || !sawUpload.Load() {
		t.Fatalf("exit %d, upload %t, diagnostic %q", code, sawUpload.Load(), &diag)
	}
}

// init writes the smallest adapter into an empty checkout.
func TestInit(t *testing.T) {
	_, url := newFake(t)
	t.Chdir(t.TempDir())
	stdout, stderr, code := runCLI(t, url, "", "init", "--entry", "hello", "--output", "result.txt", "--", "sh", "x")
	want := "Created .mycelium/adapter.yaml: entry hello runs sh x.\nIt runs on any machine type the lock and platform fit; production needs explicit targets.\nAdd .mycelium/receipts/ and accepted/ to .gitignore, then commit the source (git init first in a new project).\nRun: myce run --out accepted\n"
	if code != 0 || stdout != want {
		t.Fatalf("exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	if _, err := os.Stat(".mycelium/adapter.yaml"); err != nil {
		t.Fatal(err)
	}
}

// standInPixi writes an empty lock without solving or downloading anything.
func standInPixi(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte("#!/bin/sh\nprintf 'version: 6\\nenvironments: {}\\npackages: []\\n' > \"${3%/*}/pixi.lock\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", "")
}

// program is a project command without the wrapper that returns its files.
func program(spec *contract.Spec) []string {
	return spec.Run.Command[slices.Index(spec.Run.Command, "myce-files")+1:]
}

func TestPortableCommand(t *testing.T) {
	standInPixi(t)
	f, url := newFake(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile("measure.py", []byte("from math import sqrt\nprint(42)"), 0644); err != nil {
		t.Fatal(err)
	}
	for file, src := range map[string]string{
		"__main__.py":             "import decimal",
		"analysis/__main__.py":    "import os, sys as system\nurl = 'https://example.org'",
		"dual.py":                 "import random",
		"dual/__init__.py":        "",              // The package shadows dual.py even without __main__.
		"measure/__main__.py":     "import random", // A namespace directory loses to measure.py.
		"hidden/__init__.py":      "",
		"hidden/__main__.py":      "import random",
		"hidden.py":               "import decimal",
		"checks/__init__.py":      "import fractions",
		"checks/start.py":         "from . import helper\nfrom .nested import parser as p",
		"checks/helper.py":        "from . import start\nimport httpx\nurl = 'https://example.org/local-only'",
		"checks/nested/parser.py": "from ..helper import url\nimport orjson\nconfig = Path('private-name.json').read_text()",
		"checks/plain.py":         "import helper",
		"helper.py":               "import wrong_search_path",
		"unused.py":               "import unrelated\nopen('unused')",
		"data.py": "'''\n" + strings.Repeat("open('example')\n", 8) + `'''
open('measure.py')
open('report', 'w')
open(name)
open('/etc/hosts')
open('.env')
# open('example')
with open('./private-name.json', 'rb') as f: pass`,
		"data.js": "require('./loader')",
		"loader.js": "let docs = `\n" + strings.Repeat("fs.readFile('example')\n", 8) + "`;" + `
fs.readFileSync('measure.py')
fs.writeFileSync('out', '')
fs.readFile('a' + name, cb)
/* fs.readFile('ignored') */ fs.promises.readFile('private-name.json', 'utf8')`,
	} {
		if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(src), 0644); err != nil {
			t.Fatal(err)
		}
	}
	// Linux arm64 executable header. Neither resolution nor submission
	// should try executing this file on the submitting machine.
	header := make([]byte, 64)
	copy(header, "\x7fELF\x02\x01\x01")
	header[16], header[18] = 2, 183
	if err := os.WriteFile("worker", header, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".gitattributes", []byte("excluded.py export-ignore\nhidden/__init__.py export-ignore\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("excluded.py", []byte("raise Exception()"), 0644); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	for _, dest := range []string{"analysis", "analysis/__main__.py/item", "Analysis/__Main__.py", ".myce-temp", "MEASURE.py"} {
		_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--input", dest+"=measure.py", "--", "python3", "measure.py")
		if code != 64 || !strings.Contains(diagnostic, "--input") || strings.Contains(diagnostic, dir) {
			t.Fatalf("conflicting destination %q: %d %q", dest, code, diagnostic)
		}
	}
	for _, python := range []string{"python3", "python3.12"} {
		for _, args := range [][]string{{"excluded.py"}, {"-u", "-W", "ignore", "--", "excluded.py"}, {"-m", "excluded"}, {"-m", "dual"}, {"-m", "hidden"}} {
			cmd := append([]string{"run", "--portable", "--", python}, args...)
			if _, diagnostic, code := runCLI(t, url, "", cmd...); code != 64 || !strings.Contains(diagnostic, "missing from frozen source") {
				t.Fatalf("excluded script %s %v: %d %q", python, args, code, diagnostic)
			}
		}
	}
	if out, _, code := runCLI(t, url, "", "run", "--resolve", "--gpu", "cuda", "--", "./worker"); code != 1 || !strings.Contains(out, `"eligible": false`) {
		t.Fatalf("missing target: %d %s", code, out)
	}
	if out, _, code := runCLI(t, url, "", "run", "--resolve", "--summary", "--gpu", "cuda", "--", "./worker"); code != 1 ||
		!strings.Contains(out, `"eligible":false`) || strings.Contains(out, "discovery") {
		t.Fatalf("blocked preview: %d %s", code, out)
	}
	for _, option := range []string{"--wait", "--out=preview", "--key=preview", "--detach", "--id-only", "--notify=auto"} {
		if _, _, code := runCLI(t, url, "", "run", "--resolve", "--summary", option, "--", "./worker"); code != 64 {
			t.Fatalf("preview accepted %q: %d", option, code)
		}
	}
	f.mu.Lock()
	body, jobs := f.bodies["POST /api/resolve"], len(f.keys)
	f.mu.Unlock()
	var req adviceRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil || req.Spec == nil || jobs != 0 || strings.Contains(body, dir) {
		t.Fatalf("resolve: %v, %d submissions, %s", err, jobs, body)
	}
	if len(req.Spec.Targets) != 1 || req.Spec.Targets[0].OS != "linux" || req.Spec.Targets[0].Arch != "arm64" || !slices.Equal(req.Spec.Needs.Platform.Required, []string{"cuda"}) {
		t.Fatalf("wrong native target: %+v", req.Spec)
	}
	for _, invalid := range []string{"{platform: cpu, min_device_memory_gb: 2}", "{host_memory_gb: -1}", "{unknown: 42}", "null"} {
		if _, diagnostic, code := runCLI(t, url, "", "run", "--needs", invalid, "--", "python3", "measure.py"); code != 64 {
			t.Fatalf("invalid requirements %q: %d %s", invalid, code, diagnostic)
		}
	}
	// Even if a script supports CPU, this run requires an accelerator.
	const resources = "{platform: [cpu, cuda, xpu], min_cpu_cores: 3, host_memory_gb: 8, min_device_memory_gb: 16, tools: [tar], disk: {min_scratch_bytes: 2048}}"
	f.resolveEligible = true
	if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--input", "analysis/data=measure.py", "--", "python3", "analysis"); code != 0 {
		t.Fatalf("disjoint input: %d %s", code, diagnostic)
	}
	out, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--resumable", "--priority", "low", "--needs", resources, "--", "python3", "measure.py")
	var report struct{ Discovery author.Discovery }
	if code != 0 || json.Unmarshal([]byte(out), &report) != nil ||
		!slices.Equal(report.Discovery.Observed.Files, []string{"measure.py"}) || !slices.Equal(report.Discovery.Inferred.Imports, []string{"math"}) {
		t.Fatalf("resource check: %d %q %s", code, diagnostic, out)
	}
	f.mu.Lock()
	body = f.bodies["POST /api/resolve"]
	f.mu.Unlock()
	var preview adviceRequest
	if err := json.Unmarshal([]byte(body), &preview); err != nil || preview.Spec == nil || strings.Contains(body, "math") {
		t.Fatalf("preview: %v %s", err, body)
	}
	run := func() (string, string, int) {
		return runCLI(t, url, "", "run", "--portable", "--resumable", "--priority", "low", "--needs", resources, "--id-only", "--", "python3", "measure.py")
	}
	for range 2 {
		if out, diagnostic, code := run(); code != 0 || out != jobID+"\n" {
			t.Fatalf("portable replay: %d %q %q", code, out, diagnostic)
		}
	}
	f.mu.Lock()
	submitted := f.jobs[jobID].Spec
	f.mu.Unlock()
	for _, spec := range []contract.Spec{*preview.Spec, submitted} {
		if !spec.Resumable || spec.CheckpointPolicy != "local_files" || spec.JobPriority != "low" || spec.Preemptible {
			t.Fatalf("lost checkpoint or restart policy: %+v", spec)
		}
		n := spec.Needs
		// Keep the submitted platform list stable for keyed retries after upgrades.
		if !slices.Equal(n.Platform.Required, []string{"cpu", "cuda", "xpu"}) || n.MinCPUCores != 3 || n.HostMemoryGB != 8 ||
			n.MinDeviceMemoryGB != 16 || !slices.Equal(n.Tools, []string{"tar", "python3"}) || spec.Disk == nil || spec.Disk.MinScratchBytes != 2048 {
			t.Fatalf("lost requirements: %+v %+v", n, spec.Disk)
		}
	}
	if preview.Spec.SubmissionKey != submitted.SubmissionKey {
		t.Fatal("preview and submission keys differ")
	}
	if _, diagnostic, code := runCLI(t, url, "", "run", "--needs", resources, "--key", submitted.SubmissionKey, "--", "python3", "measure.py"); code != 65 || !strings.Contains(diagnostic, "submission_key_conflict") {
		t.Fatalf("replayed checkpoint job as an ordinary command: %d %q", code, diagnostic)
	}
	if _, _, code := runCLI(t, url, "", "run", "--resumable", "--reference", "result=measure.py", "--", "python3", "measure.py"); code != 64 {
		t.Fatalf("accepted an incompatible checkpoint request: %d", code)
	}
	for _, tc := range []struct {
		args, files, imports []string
		network              bool
	}{
		{[]string{"-Iu", "-X", "dev", "-Wignore", "./measure.py"}, []string{"measure.py"}, []string{"math"}, false},
		{[]string{"-m", "measure"}, []string{"measure.py"}, []string{"math", "measure"}, false},
		{[]string{"-um", "analysis"}, []string{"analysis/__main__.py"}, []string{"analysis", "os", "sys"}, true},
		{[]string{"analysis/"}, []string{"analysis/__main__.py"}, []string{"os", "sys"}, true},
		{[]string{"-u", "--", "."}, []string{"__main__.py"}, []string{"decimal"}, false},
		{[]string{"-m", "pytest", "missing.py"}, nil, []string{"pytest"}, false},
		{[]string{"-I", "-m", "excluded"}, nil, []string{"excluded"}, false},
		{[]string{"-m", "checks.start"}, []string{"checks/start.py"}, []string{"checks", "fractions", "httpx", "orjson"}, true},
		{[]string{"checks/plain.py"}, []string{"checks/plain.py"}, []string{"helper", "httpx"}, true},
		{[]string{"-P", "checks/plain.py"}, []string{"checks/plain.py"}, []string{"helper"}, false},
		{[]string{"-u", "-c", "print(42)", "missing.py"}, nil, nil, false},
	} {
		cmd := append([]string{"run", "--resolve", "--", "python3"}, tc.args...)
		out, diagnostic, code := runCLI(t, url, "", cmd...)
		var report struct{ Discovery author.Discovery }
		if code != 0 || json.Unmarshal([]byte(out), &report) != nil ||
			!slices.Equal(report.Discovery.Observed.Files, tc.files) ||
			!slices.Equal(report.Discovery.Inferred.Imports, tc.imports) || report.Discovery.Inferred.Network != tc.network {
			t.Fatalf("discovery %v: %d %q %s", tc.args, code, diagnostic, out)
		}
	}
	t.Run("infer reads without disclosing paths or staging data", func(t *testing.T) {
		for _, tc := range []struct{ command, site string }{
			{"python3 -m checks.start", "checks/nested/parser.py:3"},
			{"python3 data.py", "data.py:17"},
			{"node data.js", "loader.js:14"},
		} {
			for _, args := range [][]string{nil, {"--input", "private-name.json=measure.py"}} {
				cmd := append([]string{"run", "--resolve"}, args...)
				cmd = append(append(cmd, "--"), strings.Fields(tc.command)...)
				out, diagnostic, code := runCLI(t, url, "", cmd...)
				var report struct{ Discovery author.Discovery }
				if code != 0 || json.Unmarshal([]byte(out), &report) != nil {
					t.Fatalf("%v: %d %s %s", cmd, code, diagnostic, out)
				}
				reads := report.Discovery.Inferred.UnstagedReads
				if args == nil && !slices.Equal(reads, []string{tc.site}) || args != nil && len(reads) != 0 {
					t.Fatalf("%s %v: %s", tc.command, args, out)
				}
				f.mu.Lock()
				body := f.bodies["POST /api/resolve"]
				f.mu.Unlock()
				if strings.Contains(body, tc.site) || args == nil && strings.Contains(out+body, "private-name.json") {
					t.Fatal("inferred input path disclosed or hint reached queue")
				}
			}
		}
	})
	var defaultID string
	for i := range 2 {
		out, diagnostic, code := runCLI(t, url, "", "run", "--portable", "--id-only", "--", "python3", "measure.py")
		if code != 0 || out == "" || out == jobID+"\n" || (i > 0 && out != defaultID) {
			t.Fatalf("default portable replay: %d %q %q", code, out, diagnostic)
		}
		defaultID = out
	}
	if err := os.WriteFile("measure.py", []byte("print(43)"), 0644); err != nil {
		t.Fatal(err)
	}
	// An uncommitted edit is new work, so it can't adopt the committed run.
	if out, diagnostic, code := runCLI(t, url, "", "run", "--portable", "--id-only", "--", "python3", "measure.py"); code != 0 || out == "" || out == defaultID {
		t.Fatalf("edited source: %d %q %q", code, out, diagnostic)
	}
	// A name labels the project's job. Only --portable=false leaves the project out.
	for _, tc := range []struct {
		flag    string
		project bool
	}{{"--detach", true}, {"--portable=false", false}} {
		_, diagnostic, code := runCLI(t, url, "", "run", "--name", "suite", "--id-only", tc.flag, "--", "python3", "measure.py")
		f.mu.Lock()
		var spec contract.Spec
		err := json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec)
		f.mu.Unlock()
		if code != 0 || err != nil || spec.Name != "suite" || (len(spec.Files) > 0) != tc.project {
			t.Fatalf("%s: %d %v %q %+v", tc.flag, code, err, diagnostic, spec)
		}
	}
	if _, diagnostic, code := runCLI(t, url, "", "run", "--portable=false", "--os", "macos", "--", "true"); code != 64 || !strings.Contains(diagnostic, "--portable=false") {
		t.Fatalf("project option without the project: %d %q", code, diagnostic)
	}
	if _, diagnostic, code := runCLI(t, url, "", "run", "--portable=false", "--resolve", "--needs", "{tools: [git]}", "--", "git", "--version"); code != 64 ||
		!strings.Contains(diagnostic, "myce run --resolve --needs '{tools: [git]}' -- git --version") {
		t.Fatalf("project preview without the project: %d %q", code, diagnostic)
	}
	t.Run("bounded local hints", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		// Neither a large import graph nor an explicit input should lead
		// to extra reads beyond the shared source budget.
		for file, src := range map[string]string{
			"start.py":  "import helper, staged\n#" + strings.Repeat("a", 600<<10),
			"helper.py": "import numpy\n#" + strings.Repeat("b", 600<<10) + "\nimport past_limit",
		} {
			if err := os.WriteFile(file, []byte(src), 0600); err != nil {
				t.Fatal(err)
			}
		}
		for _, pkg := range []string{"first", "second"} {
			if err := os.Mkdir(pkg, 0755); err != nil {
				t.Fatal(err)
			}
			manifest := strings.Repeat(" ", 600<<10) + "{\"main\":\"run.js\"}"
			if err := os.WriteFile(filepath.Join(pkg, "package.json"), []byte(manifest), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(pkg, "run.js"), []byte("require('"+pkg+"')"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		commitProject(t, dir)
		for _, preload := range []string{"./first", "./second"} {
			out, errOut, code := runCLI(t, url, "", "run", "--resolve", "--", "node", "-r", preload, "./second")
			var report struct{ Discovery author.Discovery }
			if code != 0 || json.Unmarshal([]byte(out), &report) != nil ||
				report.Discovery.Inferred.Partial != (preload == "./first") ||
				!slices.Equal(report.Discovery.Inferred.Imports, []string{"second"}) {
				t.Fatalf("Node entry and preload metadata: %d %s %s", code, errOut, out)
			}
		}
		input := filepath.Join(t.TempDir(), "local-only.py")
		if err := os.WriteFile(input, []byte("import private_input_package"), 0600); err != nil {
			t.Fatal(err)
		}
		out, errOut, code := runCLI(t, url, "", "run", "--resolve", "--input", "staged.py="+input, "--", "python3", "start.py")
		var preview struct{ Discovery author.Discovery }
		if code != 0 || json.Unmarshal([]byte(out), &preview) != nil || !preview.Discovery.Inferred.Partial ||
			!slices.Equal(preview.Discovery.Inferred.Imports, []string{"helper", "numpy", "staged"}) || strings.Contains(out, input) {
			t.Fatalf("import limits: %d %s %s", code, errOut, out)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.Contains(f.bodies["POST /api/resolve"], "numpy") {
			t.Fatal("inferred package names reached the queue")
		}
	})
}

func TestPortableSummary(t *testing.T) {
	cost := 1.25
	base := env.ResolveTarget{Machine: "b", Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
		Eligible: true, Reason: "eligible", Devices: []string{"cuda:0"}, Freshness: "fresh",
		Comparison: "matched", ReadyCost: &cost, Revision: "omit", Scope: "omit", DeviceIdentity: "omit"}
	r := env.ResolveReport{Targets: []env.ResolveTarget{base, base, base, base, base}, Notes: []string{"private setup"}}
	r.Targets[1].Machine, r.Targets[1].Revision = "a", "different"
	r.Targets[2].ResourceWait = "waiting for RAM"
	r.Targets[3].ReadyCost = nil
	r.Targets[4].Devices = []string{"cuda:1"}
	r.Targets[4].Eligible, r.Targets[4].Reason, r.Targets[4].Comparison = false, "wrong output", "mismatch"
	var out bytes.Buffer
	var d author.Discovery
	d.Inferred.Network, d.Inferred.Partial = true, true
	d.Inferred.UnstagedReads = []string{"lib.py:4"}
	if err := printResolveSummary(stdio{out: &out}, &r, &d); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"machines":["a","b"]`, "linux/amd64/cuda", "waiting for RAM", "cuda:1", "mismatch", "wrong output", "private setup", "network", "partial", "lib.py:4", "--input"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q: %s", want, out.String())
		}
	}
	if strings.Contains(out.String(), `"omit"`) || strings.Count(out.String(), `"target":`) != 4 ||
		strings.Count(out.String(), `"ready_cost_seconds":1.25`) != 3 {
		t.Fatalf("lost decision or printed evidence identity: %s", out.String())
	}
}

func TestPortableReference(t *testing.T) {
	f, url := newFake(t)
	dir := t.TempDir()
	want := filepath.Join(t.TempDir(), "private-answer")
	t.Chdir(dir)
	if err := os.WriteFile("measure.py", []byte("print(42)"), 0644); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	call := func(file string, opts ...string) (string, string, int) {
		args := append([]string{"run", "--reference", "out=" + file}, opts...)
		return runCLI(t, url, "", append(args, "--", "python3", "measure.py")...)
	}
	if _, _, code := call("measure.py", "--id-only"); code != 64 {
		t.Fatal("accepted a reference included in the source archive")
	}
	for _, file := range []string{".aws/credentials", ".config/myce/caller.token", ".config/myce/fleet.env"} {
		secret := filepath.Join(t.TempDir(), filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(secret), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		alias := filepath.Join(t.TempDir(), "data")
		if err := os.Symlink(filepath.Dir(secret), alias); err == nil {
			secret = filepath.Join(alias, filepath.Base(secret))
		}
		if _, diagnostic, code := call(secret, "--id-only"); code != 64 || !strings.Contains(diagnostic, "credential") {
			t.Fatalf("accepted restricted reference %s: %d %q", file, code, diagnostic)
		}
		if _, diagnostic, code := runCLI(t, url, "", "run", "--portable", "--input", "item="+secret, "--", "python3", "measure.py"); code != 64 || !strings.Contains(diagnostic, "credential") {
			t.Fatalf("accepted restricted input %s: %d %q", file, code, diagnostic)
		}
	}
	for i, value := range []string{"answer-one", "answer-two"} {
		if err := os.WriteFile(want, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, code := call(want, "--input", "label="+want); code != 64 {
			t.Fatal("uploaded a reference as an input")
		}
		if i == 0 {
			f.resolveEligible = true
			for _, args := range [][]string{{"--resolve", "--verified"}, {"--resolve", "--verified", "--summary"}} {
				if out, diagnostic, code := call(want, args...); code == 0 || out != "" || !strings.Contains(diagnostic, "v8 queue") {
					t.Fatalf("accepted advice from an older queue: %d %q %q", code, out, diagnostic)
				}
			}
		}
		for range 2 {
			if _, diagnostic, code := call(want, "--id-only"); code != 0 {
				t.Fatalf("reference submission: %s", diagnostic)
			}
		}
		hash := fmt.Sprintf("%x", sha256.Sum256([]byte(value)))
		f.mu.Lock()
		jobs, body := len(f.keys), f.bodies["POST /api/jobs"]
		_, leaked := f.blobs[hash]
		f.mu.Unlock()
		if jobs != i+1 || leaked || strings.Contains(body, want) || strings.Contains(body, value) || !strings.Contains(body, hash) {
			t.Fatalf("jobs=%d leaked=%t body=%s", jobs, leaked, body)
		}
	}
}

func TestPortableQualification(t *testing.T) {
	f, _ := newFake(t)
	dir := t.TempDir()
	t.Chdir(dir)
	want := filepath.Join(t.TempDir(), "answer")
	for _, name := range []string{"measure.c", "measure.sycl.cpp", want} {
		if err := os.WriteFile(name, []byte("42"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	commitProject(t, dir)
	var phase atomic.Int32
	var work atomic.Value
	var loseReply atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/jobs" && phase.Load() == 1 && loseReply.Swap(false) {
			// The queue accepts the final submission, but the reply is lost.
			f.ServeHTTP(httptest.NewRecorder(), r)
			return
		}
		if r.URL.Path != "/api/resolve" {
			f.ServeHTTP(w, r)
			return
		}
		if r.URL.Query().Get("check_tools") != "1" {
			t.Error("qualification must check required tools before staging trials")
		}
		var req adviceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Spec == nil {
			t.Errorf("invalid qualification resolve request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		work.Store(req.Spec.ComparisonWork())
		report := env.ResolveReport{ReferenceChecked: true, TrialKeys: phase.Load() >= 0, Targets: []env.ResolveTarget{{
			Machine: "two", Target: contract.ExecutionTarget{Platform: "cpu"},
			Scope: strings.Repeat("b", 64), Revision: strings.Repeat("a", 64), Freshness: "fresh", Eligible: true, Comparison: "unverified",
		}}}
		if phase.Load() > 0 {
			report.Targets[0].Comparison = "matched"
		}
		if phase.Load() == 2 {
			report.Targets[0].Freshness = "stale"
		}
		for _, id := range []string{"gpu-0", "gpu-1", "offline"} {
			route := env.ResolveTarget{Machine: "one", Target: contract.ExecutionTarget{Platform: "xpu"},
				Devices: []string{id}, Scope: strings.Repeat("b", 64), Revision: strings.Repeat("a", 64), Freshness: "fresh", Eligible: true, Comparison: "unverified"}
			if phase.Load() > 0 {
				route.Comparison = "matched"
			}
			if id == "offline" || phase.Load() == 2 {
				route.Freshness = "stale"
			}
			if id == "gpu-0" && phase.Load() == 3 {
				route.Comparison, route.Eligible = "mismatch", false
			}
			report.Targets = append(report.Targets, route)
		}
		send(w, report)
	}))
	defer server.Close()
	run := func(wantCode, wantJobs int, flags ...string) string {
		t.Helper()
		args := append([]string{"run", "--qualify"}, flags...)
		out, diagnostic, code := runCLI(t, server.URL, "", append(args, "--reference", "out="+want, "--", "./measure", "arg")...)
		if code != wantCode || len(f.jobs) != wantJobs {
			t.Fatalf("qualification: %d jobs, exit %d: %s %s", len(f.jobs), code, diagnostic, out)
		}
		return out
	}
	run(64, 0, "--os", "linux", "--key", "standalone")
	if slices.Contains(f.requests, "POST /api/submissions") {
		t.Fatal("standalone qualification looked up an ordinary submission")
	}
	f.waitFailure = http.StatusInternalServerError
	phase.Store(-1) // A worker-only revision cannot recover individual tool repairs.
	run(1, 0)
	phase.Store(0)
	run(1, 3)
	f.waitFailure = 0
	f.finish = func(j *contract.Job) {
		j.State = contract.StateSucceeded
		phase.Store(1)
	}
	if out := run(0, 3); !strings.Contains(out, `"targets":`) {
		t.Fatalf("missing target report after recovery: %s", out)
	}
	if out := run(0, 3, "--summary"); strings.TrimSpace(out) != `{"failed":0,"jobs":[],"matched":3,"mismatched":0}` {
		t.Fatalf("expected only counts and no repeat jobs: %s", out)
	}
	for _, job := range f.jobs {
		spec := job.Spec
		if spec.Trial == nil || spec.Trial.Scope != strings.Repeat("b", 64) || spec.Trial.Revision != strings.Repeat("a", 64) ||
			len(spec.Targets) != 1 || spec.ComparisonWork() != work.Load() ||
			spec.Files[".myce-source.tar"].SHA256 == "" || spec.Run.Command[len(spec.Run.Command)-1] != "arg" {
			t.Fatalf("qualification changed work identity: %+v", spec)
		}
		variants, err := env.Variants(spec, nil)
		if err != nil || len(variants) != 1 || variants[0].Target != spec.Targets[0] {
			t.Fatalf("trial target: %+v %v", variants, err)
		}
		if spec.Targets[0].Platform == "cpu" {
			if !slices.Equal(spec.AllowedMachines, []string{"two"}) || spec.Needs.GPU != nil || !slices.Equal(variants[0].Tools, []string{"sh", "cc"}) {
				t.Fatalf("unbound CPU trial: %+v", spec)
			}
		} else if spec.Needs.GPU == nil || len(spec.Needs.GPU.Devices) != 1 ||
			!slices.Equal(spec.AllowedMachines, []string{"one"}) || !slices.Equal(variants[0].Tools, []string{"sh", "icpx"}) {
			t.Fatalf("unbound qualification trial: %+v", job.Spec)
		}
	}
	phase.Store(2)
	run(1, 3) // all matches are stale
	phase.Store(3)
	if out := run(1, 3, "--summary"); !strings.Contains(out, `"comparison":"mismatch"`) {
		t.Fatalf("summary hid a card mismatch: %s", out)
	}

	// Asking for the result must keep a mismatch from reaching the final
	// submission, and must never leave a trial's machine or card pin on it.
	result := t.TempDir()
	flags := []string{"--summary", "--out", result, "--key", "one-command"}
	if out := run(1, 3, flags...); !strings.Contains(out, `"comparison":"mismatch"`) {
		t.Fatalf("qualified run hid a mismatch: %s", out)
	}
	noStage := func() {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(".mycelium", "receipts", "*", "*"))
		if err != nil || len(files) != 0 {
			t.Fatalf("unaccepted trials left staged files: %v %v", files, err)
		}
	}
	noStage()
	phase.Store(0)
	f.finish = func(j *contract.Job) {
		succeed(f, map[string]string{"out": "42"})(j)
		phase.Store(1)
	}
	f.waitFailure = http.StatusInternalServerError
	run(1, 6, flags...)
	noStage()
	if f.keys["one-command"] != "" {
		t.Fatal("submitted final work before the new trials completed")
	}
	f.waitFailure = 0
	loseReply.Store(true)
	run(1, 7, flags...)
	source := filepath.Join(filepath.Dir(onlyReceipt(t)), "source.tar")
	phase.Store(3)
	if out := run(1, 7, flags...); !strings.Contains(out, `"comparison":"mismatch"`) {
		t.Fatalf("retry ignored a changed comparison: %s", out)
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("lost the pending submission's frozen source: %v", err)
	}
	phase.Store(1)
	for range 2 {
		if out := run(0, 7, flags...); out != "" {
			t.Fatalf("unexpected summary output: %s", out)
		}
	}
	final := f.jobs[f.keys["one-command"]]
	if len(f.jobs) != 7 || final == nil || !final.Spec.VerifiedOnly || final.Spec.Trial != nil || len(final.Spec.AllowedMachines) > 0 ||
		final.Spec.Needs.GPU != nil || len(final.Spec.Targets) != 2 || final.Spec.ComparisonWork() != work.Load() {
		t.Fatalf("expected one verified, unpinned result, got %d jobs and %+v", len(f.jobs), final)
	}
	if data, err := os.ReadFile(filepath.Join(result, "out")); err != nil || string(data) != "42" {
		t.Fatalf("verified download: %q, %v", data, err)
	}
	if data, err := os.ReadFile(onlyReceipt(t)); err != nil || !bytes.Contains(data, []byte(final.ID)) {
		t.Fatalf("missing final receipt: %s, %v", data, err)
	}
	// A caller that waits through the SDK needs the verified job receipt
	// without a second freeze, download, or a trial's machine pin.
	var adopted entryRunReply
	if data := run(0, 7, "--verified", "--key", "one-command"); json.Unmarshal([]byte(data), &adopted) != nil ||
		adopted.JobID != final.ID || !adopted.Spec.VerifiedOnly || len(adopted.Spec.AllowedMachines) != 0 {
		t.Fatalf("expected the original verified receipt: %s", data)
	}
	phase.Store(3)
	run(1, 7, "--verified", "--key", "blocked")
	run(1, 7, flags...)
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		t.Fatalf("frozen source after failed requalification: %v", err)
	}
	if data, err := os.ReadFile(onlyReceipt(t)); err != nil || !bytes.Contains(data, []byte(final.ID)) {
		t.Fatalf("failed requalification replaced receipt: %s, %v", data, err)
	}

	// The SDK consumes the JSON report, not individual stderr lines.
	phase.Store(0)
	f.finish = func(j *contract.Job) {
		j.State, j.Reason, j.Next = contract.StateFailed, "check native libraries", "inspect the failed attempt"
	}
	for range 2 {
		out := run(1, 10, "--key", "missing-libraries", "--summary")
		var report struct {
			Failures map[string]struct {
				Machine, State, Reason, Next string
				Devices                      []string
				Target                       contract.ExecutionTarget
			}
		}
		if err := json.Unmarshal([]byte(out), &report); err != nil || len(report.Failures) != 3 {
			t.Fatalf("missing failure diagnostics: %s", out)
		}
		for id, failure := range report.Failures {
			job := f.jobs[id]
			if job == nil || failure.Machine != job.Spec.AllowedMachines[0] || failure.Target != job.Spec.Targets[0] ||
				failure.State != "failed" || failure.Reason != job.Reason || failure.Next != job.Next ||
				job.Spec.Needs.GPU != nil && !slices.Equal(failure.Devices, job.Spec.Needs.GPU.Devices) {
				t.Fatalf("trial %s on wrong route or missing diagnosis: %+v", id, failure)
			}
		}
	}
	run(1, 13, "--os", "linux: native reference coverage", "--key", "os-coverage")
	var trial contract.Spec
	if err := json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &trial); err != nil ||
		trial.Trial == nil || trial.RequirementReasons["target"] != "native reference coverage" {
		t.Fatalf("qualification trial lost its target reason: %v, %v", trial.RequirementReasons, err)
	}
}

func TestPortableUniversalExecutable(t *testing.T) {
	f, url := newFake(t)
	f.resolveEligible = true
	dir := t.TempDir()
	t.Chdir(dir)
	// The second image lies beyond discovery's initial read of the file.
	const arm = 2 << 20
	image := make([]byte, arm+4096)
	binary.BigEndian.PutUint32(image, macho.MagicFat)
	binary.BigEndian.PutUint32(image[4:], 3)
	table := image[8:]
	for _, slice := range []macho.FatArchHeader{
		{Cpu: macho.CpuAmd64, SubCpu: 3, Offset: 4096, Size: 4096, Align: 12},
		{Cpu: macho.Cpu386, SubCpu: 3, Offset: 8192, Size: 4096, Align: 12}, // legacy slice alongside usable builds
		{Cpu: macho.CpuArm64, Offset: arm, Size: 4096, Align: 12},
	} {
		n, err := binary.Encode(table, binary.BigEndian, slice)
		if err != nil {
			t.Fatal(err)
		}
		table = table[n:]
		header := macho.FileHeader{Magic: macho.Magic64, Cpu: slice.Cpu, SubCpu: slice.SubCpu, Type: macho.TypeExec}
		if slice.Cpu == macho.Cpu386 {
			header.Magic = macho.Magic32
		}
		if _, err := binary.Encode(image[slice.Offset:], binary.LittleEndian, header); err != nil {
			t.Fatal(err)
		}
	}
	for name, data := range map[string][]byte{"both": image, "truncated": image[:arm+64], "thin": image[arm:]} {
		if err := os.WriteFile(name, data, 0755); err != nil {
			t.Fatal(err)
		}
	}
	binary.LittleEndian.PutUint32(image[arm+4:], uint32(macho.CpuAmd64))
	if err := os.WriteFile("mismatched", image, 0755); err != nil {
		t.Fatal(err)
	}
	// A Haswell-only slice cannot satisfy a generic amd64 target. Its
	// presence must not prevent using the portable arm64 slice.
	binary.LittleEndian.PutUint32(image[arm+4:], uint32(macho.CpuArm64))
	binary.BigEndian.PutUint32(image[12:], 8)
	binary.LittleEndian.PutUint32(image[4096+8:], 8)
	if err := os.WriteFile("hybrid", image, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("specialized", image[4096:8192], 0755); err != nil {
		t.Fatal(err)
	}
	elf := make([]byte, 64)
	copy(elf, "\x7fELF\x02\x01\x01")
	elf[16], elf[18] = 2, 183
	if err := os.WriteFile("linux-arm", elf, 0755); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	arches := []contract.ExecutionTarget{{OS: "darwin", Arch: "amd64"}, {OS: "darwin", Arch: "arm64"}}
	for name, want := range map[string][]contract.ExecutionTarget{"both": arches, "thin": arches[1:], "hybrid": arches[1:]} {
		_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "./"+name)
		f.mu.Lock()
		body := f.bodies["POST /api/resolve"]
		f.mu.Unlock()
		var request adviceRequest
		if code != 0 || json.Unmarshal([]byte(body), &request) != nil || request.Spec == nil || !slices.Equal(request.Spec.Targets, want) {
			t.Fatalf("%s native targets: %d %s %.500s", name, code, diagnostic, body)
		}
	}
	for _, name := range []string{"truncated", "mismatched", "specialized"} {
		if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "./"+name); code != 64 || !strings.Contains(diagnostic, "executable") {
			t.Fatalf("accepted invalid universal image %s: %d %s", name, code, diagnostic)
		}
	}
	t.Run("honor declared OS and architecture", func(t *testing.T) {
		for _, tc := range []struct{ system, file string }{
			{"linux", "thin"}, {"macos/amd64", "thin"}, {"macos", "linux-arm"}, {"linux/amd64", "linux-arm"},
		} {
			if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--os", tc.system, "--", "./"+tc.file); code != 64 ||
				!strings.Contains(diagnostic, "executable") {
				t.Errorf("executable %s for %s: %d %s", tc.file, tc.system, code, diagnostic)
			}
		}
		for _, name := range []string{"both", "thin"} {
			_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--os", "macos/arm64", "--", "./"+name)
			var request adviceRequest
			if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &request) != nil ||
				request.Spec == nil || !slices.Equal(request.Spec.Targets, arches[1:]) {
				t.Errorf("%s arm64 route: %d %s %+v", name, code, diagnostic, request.Spec)
			}
		}
	})
}

func TestPortableNativeVariants(t *testing.T) {
	f, url := newFake(t)
	dir, bin, build := t.TempDir(), t.TempDir(), t.TempDir()
	t.Chdir(dir)
	for _, name := range []string{
		"measure job.c", "measure job.cu", "measure job.sycl.cpp", "measure job.metal.mm",
		"other.c", "other.cu", "ambiguous.c", "ambiguous.cc", "ambiguous.cu", "explicit.c", "explicit.cu", "solo.cpp",
	} {
		if err := os.WriteFile(name, []byte(name), 0644); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(name, "measure job.") {
			if err := os.WriteFile(filepath.Join(build, name), []byte(name), 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.WriteFile("explicit", []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"cc", "nvcc", "icpx", "clang++"} {
		// Stand in for accelerator toolchains. Check the exact unit compiled
		// and have the resulting executable print the original argument.
		suffix := map[string]string{"cc": ".c", "nvcc": ".cu", "icpx": ".sycl.cpp", "clang++": ".metal.mm"}[tool]
		prefix := ""
		if tool == "icpx" {
			prefix = "test \"$1\" = -fsycl\nshift\n"
		} else if tool == "clang++" {
			prefix = "test \"$1 $2 $3 $4 $5 $6\" = '-std=c++17 -fobjc-arc -framework Metal -framework Foundation'\nshift 6\n"
		}
		script := "#!/bin/sh\nset -eu\n" + prefix + "test \"$1\" = -o\ntest \"$3\" = \"$2\"" + suffix +
			"\ntest -f \"$3\"\ncat > \"$2\" <<'EOF'\n#!/bin/sh\nprintf '%s\\n' \"$1\"\nEOF\nchmod +x \"$2\"\n"
		if err := os.WriteFile(filepath.Join(bin, tool), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	commitProject(t, dir)
	f.resolveEligible = true
	const literal = "$(exit 3); *"
	resolve := func(options ...string) contract.Spec {
		t.Helper()
		args := append([]string{"run", "--resolve"}, options...)
		out, diagnostic, code := runCLI(t, url, "", append(args, "--", "./measure job", literal)...)
		f.mu.Lock()
		defer f.mu.Unlock()
		var request adviceRequest
		if code != 0 || !strings.Contains(out, `"native_builds"`) ||
			json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &request) != nil || request.Spec == nil {
			t.Fatalf("resolve: %d %s %s", code, diagnostic, out)
		}
		return *request.Spec
	}
	base := resolve()
	gpu := resolve("--gpu", "--lock", "none")
	if want := []string{"cuda", "metal", "xpu"}; !slices.Equal(gpu.Needs.Platform.Required, want) {
		t.Fatalf("GPU platforms = %v, want %v", gpu.Needs.Platform.Required, want)
	}
	t.Run("native builds honor the requested system", func(t *testing.T) {
		spec := resolve("--os", "linux/amd64")
		variants, err := env.Variants(spec, nil)
		if err != nil || len(variants) != 4 {
			t.Fatalf("native routes: %+v, %v", variants, err)
		}
		for _, v := range variants {
			if v.Target.OS != "linux" || v.Target.Arch != "amd64" {
				t.Errorf("unrestricted build target %+v", v.Target)
			}
		}
	})
	body, err := json.Marshal(adviceRequest{Spec: &base})
	if err != nil {
		t.Fatal(err)
	}
	report, err := env.Resolve(t.Context(), body, contract.View{Machines: []contract.MachineView{{
		ID: "fixture", Fresh: true, Inventory: contract.Inventory{
			Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda", "xpu"}},
			LogicalCPUs: 8, RAMBytes: 16 << 30,
			Tools: []string{"sh", "cc", "nvcc"}, ToolsAsked: []string{"sh", "cc", "nvcc", "icpx"},
			Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}, {ID: "xpu:0", Platform: "xpu", MemoryBytes: 8 << 30}},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	targets := report.(env.ResolveReport).Targets
	if len(targets) != 3 || !targets[0].Eligible || !targets[1].Eligible || targets[2].Eligible ||
		targets[2].Target.Platform != "xpu" || !strings.Contains(targets[2].Reason, "icpx missing") {
		t.Fatalf("missing compiler should affect only XPU: %+v", targets)
	}
	for _, tc := range []struct {
		options   []string
		platforms []string
	}{
		{nil, []string{"cpu", "cuda", "metal", "xpu"}},
		{[]string{"--gpu", "xpu"}, []string{"xpu"}},
		{[]string{"--gpu", "metal"}, []string{"metal"}},
		{[]string{"--needs", "{platform: cpu}"}, []string{"cpu"}},
		{[]string{"--needs", "{platform: {preferred: [xpu]}}"}, []string{"xpu", "cuda", "metal"}},
		{[]string{"--needs", "{platform: [cpu, cuda, xpu], min_device_memory_gb: 2}"}, []string{"cuda", "xpu"}},
		{[]string{"--needs", "{gpu: {shardable: true}}"}, []string{"cuda", "xpu", "metal"}},
		{[]string{"--needs", "{memory_gb: 2}"}, []string{"cpu", "cuda", "metal", "xpu"}},
	} {
		spec := base
		if len(tc.options) > 0 {
			spec = resolve(tc.options...)
		}
		variants, err := env.Variants(spec, nil)
		if err != nil || len(variants) != len(tc.platforms) || spec.ComparisonWork() != base.ComparisonWork() {
			t.Fatalf("variants for %v: %+v %v", tc.options, variants, err)
		}
		for i, v := range variants {
			platform := tc.platforms[i]
			tool := map[string]string{"cpu": "cc", "cuda": "nvcc", "xpu": "icpx", "metal": "clang++"}[platform]
			if v.Target.Platform != platform || !slices.Equal(v.Tools, []string{"sh", tool}) {
				t.Fatalf("wrong route for %v: %+v", tc.options, v)
			}
			if len(tc.options) == 0 {
				cmd := exec.Command(spec.Run.Command[0], spec.Run.Command[1:]...)
				cmd.Dir = build
				cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), contract.EnvPlatform+"="+platform)
				if out, err := cmd.CombinedOutput(); err != nil || string(out) != literal+"\n" {
					t.Fatalf("%s build and run: %v %q", platform, err, out)
				}
			}
		}
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--gpu", "metal", "--", "./other"}, "leave no way to run"},
		{[]string{"--gpu", "cuda", "--", "./ambiguous"}, "ambiguous build for ambiguous on cpu"},
		{[]string{"--gpu", "cuda", "--", "./solo"}, "solo.cpp requires cpu"},
		{[]string{"--needs", "{platform: any}", "--", "./solo"}, "solo.cpp requires cpu"},
		{[]string{"--needs", "{platform: {preferred: [xpu]}}", "--", "./solo"}, "solo.cpp requires cpu"},
		{[]string{"--needs", "{min_device_memory_gb: 2}", "--", "./solo"}, "CPU work cannot select a GPU"},
		{[]string{"--needs", "{gpu: {shardable: true}}", "--", "./solo"}, "CPU work cannot select a GPU"},
	} {
		_, diagnostic, code := runCLI(t, url, "", append([]string{"run", "--resolve"}, tc.args...)...)
		if code != 64 || !strings.Contains(diagnostic, tc.want) {
			t.Fatalf("incompatible %v: %d %s", tc.args, code, diagnostic)
		}
	}
	// A broad request cannot turn a single CPU implementation into a GPU variant.
	for _, needs := range []string{"{platform: [cpu, metal]}", "{platform: {preferred: [cpu]}}"} {
		_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--needs", needs, "--", "./solo")
		f.mu.Lock()
		body := f.bodies["POST /api/resolve"]
		f.mu.Unlock()
		var request adviceRequest
		if code != 0 || json.Unmarshal([]byte(body), &request) != nil || request.Spec == nil ||
			!slices.Equal(request.Spec.Needs.Platform.Required, []string{"cpu"}) {
			t.Fatalf("single CPU variant for %s: %d %s %s", needs, code, diagnostic, body)
		}
	}
	if out, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "./explicit"); code != 0 || strings.Contains(out, "native_build") {
		t.Fatalf("committed executable: %d %s %s", code, diagnostic, out)
	}
	want := filepath.Join(t.TempDir(), "answer")
	if err := os.WriteFile(want, []byte("42"), 0600); err != nil {
		t.Fatal(err)
	}
	f.resolveReferenceChecked = true
	preview := resolve("--reference", "out="+want)
	for range 2 {
		out, diagnostic, code := runCLI(t, url, "", "run", "--verified", "--reference", "out="+want, "--key", "native-variants", "--id-only", "--", "./measure job", literal)
		if code != 0 || out != jobID+"\n" {
			t.Fatalf("verified replay: %d %s %s", code, diagnostic, out)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	submitted := f.jobs[jobID].Spec
	if len(f.jobs) != 1 || submitted.SubmissionKey != "native-variants" || !submitted.VerifiedOnly ||
		submitted.ComparisonWork() != preview.ComparisonWork() {
		t.Fatalf("verified submission changed work identity: %+v", submitted)
	}
}

func TestPortableNativeBuild(t *testing.T) {
	f, url := newFake(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll("app/util", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("lib", 0755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"report job.c":      "#include <stdio.h>\nint main(int argc, char **argv) { puts(argv[1]); }",
		"reduce.cu":         "int main() {}",
		"package.json":      `{"main":"./analysis"}`,
		"app/package.json":  `{"main":"main.js"}`,
		"app/main.js":       "throw Error()",
		"lib/package.json":  `{"main":"missing.js"}`,
		"lib/index.js":      "require('node:fs')",
		"app/util/index.js": "require('node:path')",
		"package-lock.json": `{"lockfileVersion":3}`,
		".python-version":   "3.12\n",
		"requirements.txt":  "# standard library only\n",
		".gitattributes":    "omitted export-ignore\nexcluded.mjs export-ignore\napp/main.js export-ignore\n",
		"excluded.mjs":      "throw Error()",
		"analysis.js":       "const x = require('csv-parse/sync')",
		"run.mjs": `import {readFile} from 'node:fs/promises'
import 'dotenv/config'
await import('@scope/pkg/internal')
import './local.js'
await import('https://example.org/private')`,
		"local.js":  "require('./run.mjs')\nrequire('transitive')",
		"setup.cjs": "require('./app/util')\nrequire('preload')",
		"unused.js": "require('unrelated')",
		"omitted.c": "int main() {}",
	} {
		if err := os.WriteFile(name, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for name, header := range map[string]string{
		"count":      "#!/usr/bin/env python3\nimport csv\n",
		"versioned":  "#!/usr/bin/env python3.12\nimport csv\n",
		"absolute":   "#!/usr/bin/python3.12\n",
		"unbuffered": "#!/usr/bin/env -S python3 -u\nimport csv\n",
		"report":     "#!/usr/bin/env node\nconst fs = require('node:fs')\n",
		"system":     "#!/usr/bin/python3\n",
		"omitted":    "#!/usr/bin/env python3\n",
		"unsplit":    "#!/usr/bin/env python3 -u\n",
	} {
		if err := os.WriteFile(name, []byte(header), 0755); err != nil {
			t.Fatal(err)
		}
	}
	commitProject(t, dir)
	f.resolveEligible = true
	var discovery author.Discovery
	resolve := func(args ...string) contract.Spec {
		t.Helper()
		out, diagnostic, code := runCLI(t, url, "", append([]string{"run", "--resolve", "--"}, args...)...)
		f.mu.Lock()
		defer f.mu.Unlock()
		var r adviceRequest
		var report struct{ Discovery author.Discovery }
		if code != 0 || json.Unmarshal([]byte(out), &report) != nil ||
			json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &r) != nil || r.Spec == nil || len(f.keys) != 0 {
			t.Fatalf("resolve: %d %s %s", code, diagnostic, out)
		}
		discovery = report.Discovery
		return *r.Spec
	}
	for _, args := range [][]string{{"npm", "test"}, {"./report"}} {
		if spec := resolve(args...); spec.Environment.Backend != "npm" || len(spec.Environment.Files["package-lock.json"])*len(spec.Environment.Files["package.json"]) == 0 || !slices.Equal(program(&spec), args) {
			t.Fatalf("missing npm recipe for %v: %v", args, spec.Environment)
		}
		if args[0] == "./report" && !slices.Equal(discovery.Inferred.Imports, []string{"node:fs"}) {
			t.Fatalf("Node executable: %+v", discovery)
		}
	}
	node := []string{"node", "--enable-source-maps", "--require", "node:path", "--"}
	args := append(slices.Clone(node), "run.mjs", "missing.cjs")
	if spec := resolve(args...); spec.Environment.Backend != "npm" || !slices.Equal(program(&spec), args) ||
		!slices.Equal(discovery.Observed.Files, []string{"run.mjs"}) || !discovery.Inferred.Network ||
		!slices.Equal(discovery.Inferred.Imports, []string{"@scope/pkg", "dotenv", "node:fs", "node:path", "transitive"}) {
		t.Fatalf("Node module: %+v %+v", spec, discovery)
	}
	resolve("node", "-r", "./setup.cjs", "--import=./local.js", "analysis")
	if !slices.Equal(discovery.Observed.Files, []string{"analysis.js", "local.js", "setup.cjs"}) ||
		!slices.Equal(discovery.Inferred.Imports, []string{"@scope/pkg", "csv-parse", "dotenv", "node:fs", "node:path", "preload", "transitive"}) ||
		!discovery.Inferred.Network {
		t.Fatalf("Node preloads: %+v", discovery)
	}
	for _, flag := range []string{"--require", "--import", "--loader"} {
		if _, diagnostic, code := runCLI(t, url, "", "run", "--portable", "--", "node", flag+"=./excluded.mjs", "analysis"); code != 64 || !strings.Contains(diagnostic, "missing from frozen source") {
			t.Fatalf("excluded preload %s: %d %s", flag, code, diagnostic)
		}
	}
	resolve("node", "--no-warnings", "analysis")
	if !slices.Equal(discovery.Observed.Files, []string{"analysis.js"}) || !slices.Equal(discovery.Inferred.Imports, []string{"csv-parse"}) {
		t.Fatalf("implicit Node script: %+v", discovery)
	}
	for _, flag := range []string{"--eval", "--print", "-", "--test", "--unknown-option"} {
		resolve("node", flag, "excluded.mjs")
	}
	excluded := append([]string{"run", "--resolve", "--"}, node...)
	for _, entry := range []string{"excluded.mjs", "app"} {
		if _, diagnostic, code := runCLI(t, url, "", append(excluded, entry)...); code != 64 || !strings.Contains(diagnostic, "missing from frozen source") {
			t.Fatalf("excluded Node entry %s: %d %s", entry, code, diagnostic)
		}
	}
	resolve("node", "--enable-source-maps", ".")
	if !slices.Equal(discovery.Observed.Files, []string{"analysis.js"}) || !slices.Equal(discovery.Inferred.Imports, []string{"csv-parse"}) {
		t.Fatalf("Node package main: %+v", discovery)
	}
	resolve("node", "app/util")
	if !slices.Equal(discovery.Observed.Files, []string{"app/util/index.js"}) || !slices.Equal(discovery.Inferred.Imports, []string{"node:path"}) {
		t.Fatalf("Node directory index: %+v", discovery)
	}
	resolve("node", "lib")
	if !slices.Equal(discovery.Observed.Files, []string{"lib/index.js"}) || !slices.Equal(discovery.Inferred.Imports, []string{"node:fs"}) {
		t.Fatalf("Node package index fallback: %+v", discovery)
	}
	for _, args := range [][]string{{"./count"}, {"./unbuffered"}, {"./versioned"}, {"python3.12", "-u", "count"}} {
		spec := resolve(args...)
		if spec.Environment.LockFile != "requirements.txt" || spec.Environment.Python != "3.12" || !slices.Equal(program(&spec), args) ||
			len(spec.Needs.Tools) != 0 || !slices.Equal(discovery.Inferred.Imports, []string{"csv"}) {
			t.Fatalf("script %v: %+v %+v", args, spec.Environment, discovery)
		}
	}
	if spec := resolve("python3.11", "count"); spec.Environment.Python != "3.11" {
		t.Fatalf("lost explicit interpreter: %+v", spec.Environment)
	}
	for name, want := range map[string]string{
		"./absolute": "python3.12 absolute",
		"./system":   "python3 system", "./omitted": "missing from frozen source", "./unsplit": "explicit interpreter",
	} {
		if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", name); code != 64 || !strings.Contains(diagnostic, want) {
			t.Fatalf("script %s: %d %s", name, code, diagnostic)
		}
	}
	if spec := resolve("./reduce"); !slices.Equal(spec.Needs.Platform.Required, []string{"cuda"}) || !slices.Contains(spec.Needs.Tools, "nvcc") {
		t.Fatalf("wrong CUDA build: %v", spec)
	}
	for _, args := range [][]string{{"--gpu", "xpu", "--", "./reduce"}, {"--", "npm", "--token=local-only"}} {
		_, diagnostic, code := runCLI(t, url, "", append([]string{"run", "--resolve"}, args...)...)
		if code != 64 || strings.Contains(diagnostic, "local-only") {
			t.Fatalf("invalid request: %d %s", code, diagnostic)
		}
	}
	const literal = "$(exit 3); *"
	spec := resolve("./report job", literal)
	if _, err := os.Stat("report job"); !os.IsNotExist(err) {
		t.Fatal("resolution created a binary")
	}
	if _, err := exec.LookPath("cc"); err == nil {
		argv := spec.Run.Command
		if out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput(); err != nil || string(out) != literal+"\n" {
			t.Fatalf("native command: %v %s", err, out)
		}
	}
}

func TestPortableReportsMappedCommandPaths(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.resolveEligible = true
	external := filepath.Join(t.TempDir(), "external")
	if err := os.Mkdir(external, 0755); err != nil {
		t.Fatal(err)
	}
	input, output := filepath.Join(external, "fixture.txt"), filepath.Join(external, "run.log")
	if err := os.WriteFile(input, []byte("fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf("cat %s %s > %s", shellWord(input), shellWord(input), shellWord(output))
	for _, flag := range []string{"--resolve", "--id-only"} {
		_, diagnostic, code := runCLI(t, url, "", "run", "--portable", "--lock", "none", flag, "--", "sh", "-c", script)
		if code != 0 {
			t.Fatalf("%s exited %d: %s", flag, code, diagnostic)
		}
		for from, to := range map[string]string{input: "fixture.txt", output: "outside-external/run.log"} {
			note := fmt.Sprintf("Path in command text changes from %q to %q", from, to)
			if strings.Count(diagnostic, note) != 1 {
				t.Errorf("%s should print %q once: %s", flag, note, diagnostic)
			}
		}
		var spec contract.Spec
		if flag == "--resolve" {
			var request adviceRequest
			if json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &request) != nil || request.Spec == nil {
				t.Fatal("missing resolve spec")
			}
			spec = *request.Spec
		} else if err := json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec); err != nil {
			t.Fatal(err)
		}
		want := []string{"sh", "-c", "cat fixture.txt fixture.txt > outside-external/run.log"}
		if !slices.Equal(spec.Run.Command, want) {
			t.Errorf("%s command = %q, want %q", flag, spec.Run.Command, want)
		}
	}
}

func TestPortableLockSelection(t *testing.T) {
	standInPixi(t)
	files := map[string]string{
		"requirements.txt": "docker==7.1.0\nruff==0.14.0\nuv==0.14.0\npytest[testing]==9.0.0 \\\n    --hash=sha256:" + strings.Repeat("a", 64) + "\ntorch==2.9.0 ; sys_platform == 'linux'\n",
		"pylock.toml":      "lock-version = '1.0'\ncreated-by = 'uv'\n[[packages]]\nname = 'pytest'\nversion = '9.0.0'\nwheels = [{ url = 'https://files.pythonhosted.org/packages/pytest-9.0.0-py3-none-any.whl', size = 1, hashes = { sha256 = '" + strings.Repeat("a", 64) + "' } }]\n",
		"uv.lock":          "version = 1\n[[package]]\nname = \"demo\"\nsource = { virtual = \".\" }\n",
		"pyproject.toml":   "[project]\nname = 'demo'\nversion = '1'\nrequires-python = '>=3.12'\n",
		"package-lock.json": `{"lockfileVersion":3,"packages":{
"":{"bin":{"own":"own.js"}},
"node_modules/odd":{"bin":"odd.js"},
"node_modules/typescript":{"bin":{"tsc":"bin/tsc"},"dev":true},
"node_modules/mac":{"bin":{"mac":"mac.js"},"os":["darwin"],"optional":true},
"node_modules/a/node_modules/b":{"bin":{"nested":"b.js"}}}}`,
		"package.json":    "{}",
		"pixi.lock":       "version: 6\nenvironments:\n  default:\n    channels: []\n    packages:\n      linux-64: []\n      osx-arm64: []\npackages: []\n",
		"pixi.toml":       "[workspace]\nname = 'demo'\nchannels = []\nplatforms = ['linux-64', 'osx-arm64']\n",
		".python-version": "3.12\n",
	}
	py := []string{"requirements.txt", ".python-version"}
	npm := []string{"package-lock.json", "package.json"}
	uv := []string{"uv.lock", "pyproject.toml"}
	pixi := []string{"pixi.lock", "pixi.toml"}
	join := func(sets ...[]string) []string { return slices.Concat(sets...) }
	setup := func(t *testing.T, names []string) {
		t.Helper()
		dir := t.TempDir()
		t.Chdir(dir)
		for _, name := range names {
			if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(name, []byte(files[filepath.Base(name)]), 0644); err != nil {
				t.Fatal(err)
			}
		}
		for name, data := range map[string]string{"run.sh": "#!/bin/sh\n", "tsx.sh": "#!/usr/bin/env tsx\n", "app.js": "console.log(1)", "run.py": "print(42)\n", "system.py": "#!/usr/bin/python3\n"} {
			if err := os.WriteFile(name, []byte(data), 0755); err != nil {
				t.Fatal(err)
			}
		}
		commitProject(t, dir)
	}
	const npmLock, reqs = "package-lock.json", "requirements.txt"
	for _, tc := range []struct {
		name    string
		files   []string
		command string // may start with --lock
		lock    string // "" for installed tools
		tools   string // required from the worker
		unused  string
		refuse  string
		python  string
	}{
		{name: "nested Python", files: []string{"ci/requirements.txt", "ci/.python-version"}, command: "--lock ci/requirements.txt python3 run.py", lock: "ci/requirements.txt"},
		{name: "nested Pixi", files: []string{"ci/pixi.toml", "ci/pixi.lock"}, command: "--lock ci/pixi.lock sh run.sh", lock: "ci/pixi.lock"},
		{name: "nested Pixi without manifest", files: []string{"ci/pixi.lock"}, command: "--lock ci/pixi.lock sh run.sh", refuse: "restore ci/pixi.toml beside ci/pixi.lock"},
		{name: "root Pixi without manifest", files: []string{"pixi.lock"}, command: "--lock pixi.lock sh run.sh", refuse: "restore pixi.toml beside pixi.lock"},
		{name: "nested uv", files: []string{"ci/pyproject.toml", "ci/uv.lock", "ci/.python-version"}, command: "--lock ci/uv.lock python3 run.py", lock: "ci/uv.lock"},
		{name: "escaping lock", files: py, command: "--lock ../requirements.txt python3 run.py", refuse: "inside the checkout"},
		{name: "shell installs requirements", files: py, command: "bash run.sh", lock: reqs, tools: "bash"},
		{name: "executable shell script", files: py, command: "./run.sh", lock: reqs, tools: "sh"},
		{name: "shell installs npm", files: npm, command: "sh run.sh", lock: npmLock, tools: "sh"},
		{name: "pinned pytest", files: py, command: "pytest -q", lock: reqs},
		{name: "pinned uv executable", files: py, command: "--lock requirements.txt uv --version", lock: reqs},
		{name: "pinned pylock pytest", files: []string{"pylock.toml", ".python-version"}, command: "pytest", lock: "pylock.toml"},
		{name: "conditional torch", files: py, command: "torchrun run.py", lock: reqs, tools: "torchrun"},
		{name: "tsx outside the lock", files: npm, command: "tsx run.ts", lock: npmLock, tools: "tsx"},
		{name: "tsx script outside the lock", files: npm, command: "./tsx.sh", lock: npmLock, tools: "tsx"},
		{name: "package named like a tool", files: py, command: "docker build .", tools: "docker", unused: reqs},
		{name: "npm command", files: npm, command: "tsc", tools: "tsc", unused: npmLock},
		{name: "invalid UTF-8 command", files: py, command: "a\xff", tools: "a\ufffd", unused: reqs},

		{name: "mixed pytest", files: join(py, npm), command: "pytest", lock: reqs},
		{name: "mixed tsx", files: join(uv, npm), command: "tsx run.ts", lock: npmLock, tools: "tsx"},
		{name: "mixed python", files: join(uv, npm), command: "python3 run.py", lock: "uv.lock"},
		{name: "mixed shell", files: join(py, npm), command: "bash run.sh", refuse: "--lock requirements.txt, --lock package-lock.json or --lock none"},
		{name: "uv shell beside npm", files: join(uv, npm), command: "bash run.sh", lock: "uv.lock", unused: npmLock},
		{name: "uv script beside npm", files: join(uv, npm), command: "./run.sh", lock: "uv.lock", unused: npmLock},
		{name: "Pixi shell beside npm", files: join(pixi, npm), command: "make", lock: "pixi.lock", unused: npmLock},
		{name: "uv before requirements", files: join(uv, py), command: "bash run.sh", lock: "uv.lock"},
		{name: "uv picks its lock", files: join(uv, pixi), command: "uv run --frozen run.py", lock: "uv.lock"},
		{name: "pixi picks its lock", files: join(uv, pixi), command: "pixi run test", lock: "pixi.lock"},
		{name: "uv or Pixi", files: join(uv, pixi), command: "python3 run.py", refuse: "--lock uv.lock, --lock pixi.lock"},

		{name: "choose npm", files: join(py, npm), command: "--lock package-lock.json bash run.sh", lock: npmLock, tools: "bash"},
		{name: "choose npm command", files: join(py, npm), command: "--lock package-lock.json tsc", lock: npmLock},
		{name: "choose nested npm command", files: npm, command: "--lock package-lock.json nested", lock: npmLock, tools: "nested"},
		{name: "choose optional npm command", files: npm, command: "--lock package-lock.json mac", lock: npmLock, tools: "mac"},
		{name: "choose a Python tool", files: py, command: "--lock requirements.txt ruff", lock: reqs, tools: "ruff"},
		{name: "choose another language", files: join(py, npm), command: "--lock package-lock.json python3 run.py", lock: npmLock, tools: "python3"},
		{name: "choose Pixi", files: join(uv, pixi), command: "--lock pixi.lock python3 run.py", lock: "pixi.lock"},
		{name: "choose none", files: join(uv, npm), command: "--lock none bash run.sh", tools: "bash"},
		{name: "choose none for a system interpreter", files: py, command: "--lock none ./system.py", tools: "python3"},
		{name: "choose a missing lock", files: py, command: "--lock uv.lock python3 run.py", refuse: "restore uv.lock"},
		{name: "choose an unknown lock", files: py, command: "--lock other.lock python3 run.py", refuse: "or none"},

		{name: "unversioned Python beside a shell", files: py[:1], command: "bash run.sh", tools: "bash", unused: reqs},
		{name: "unversioned Python beside Rust", files: py[:1], command: "rustc --version", lock: "pixi.lock", unused: reqs},
		{name: "unversioned Python beside Node", files: py[:1], command: "node app.js", lock: "pixi.lock"},
		{name: "default Python version", files: py[:1], command: "python3 run.py", lock: reqs, python: "3.12"},
		{name: "explicit lock gets default Python", files: py[:1], command: "--lock requirements.txt sh run.sh", lock: reqs, tools: "sh", python: "3.12"},
		{name: "versioned command", files: py[:1], command: "python3.11 run.py", lock: reqs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, url := newFake(t)
			f.resolveEligible = true
			setup(t, tc.files)
			if strings.HasPrefix(tc.name, "unversioned Python beside") {
				bin := t.TempDir()
				for _, tool := range []string{"rustc", "node"} {
					if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\necho 24.0.0\n"), 0755); err != nil {
						t.Fatal(err)
					}
				}
				t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			}
			command := strings.Fields(tc.command)
			var flags []string
			if command[0] == "--lock" {
				flags, command = command[:2], command[2:]
			}
			args := slices.Concat(flags, []string{"--"}, command)
			if tc.refuse != "" {
				_, diagnostic, code := runCLI(t, url, "", append([]string{"run"}, args...)...)
				if code == 0 || !strings.Contains(diagnostic, tc.refuse) || strings.Contains(diagnostic, "--python") || strings.Contains(diagnostic, "myce init") {
					t.Fatalf("refusal: %d %s", code, diagnostic)
				}
				f.mu.Lock()
				submitted := len(f.jobs)
				f.mu.Unlock()
				if submitted != 0 {
					t.Fatalf("refused command submitted %d jobs", submitted)
				}
				return
			}
			out, diagnostic, code := runCLI(t, url, "", append([]string{"run", "--resolve"}, args...)...)
			f.mu.Lock()
			body := f.bodies["POST /api/resolve"]
			f.mu.Unlock()
			var req adviceRequest
			var report struct{ Discovery author.Discovery }
			if code != 0 || json.Unmarshal([]byte(out), &report) != nil || json.Unmarshal([]byte(body), &req) != nil || req.Spec == nil {
				t.Fatalf("resolve: %d %s %s", code, diagnostic, out)
			}
			if got := req.Spec; got.Environment.LockFile != tc.lock || strings.Join(got.Needs.Tools, " ") != tc.tools ||
				strings.Join(report.Discovery.Observed.UnusedLocks, " ") != tc.unused {
				t.Fatalf("lock %q, tools %v, unused %v", got.Environment.LockFile, got.Needs.Tools, report.Discovery.Observed.UnusedLocks)
			}
			if tc.python != "" && req.Spec.Environment.Python != tc.python {
				t.Fatalf("Python %q, want %q", req.Spec.Environment.Python, tc.python)
			}
			_, diagnostic, code = runCLI(t, url, "", append([]string{"run", "--detach"}, args...)...)
			if tc.python != "" && strings.Count(diagnostic, "Using Python "+tc.python) != 1 {
				t.Fatalf("expected one default version notice: %s", diagnostic)
			}
			if code != 0 || strings.Contains(diagnostic, "does not install") != (tc.unused != "") {
				t.Fatalf("submission: %d %s", code, diagnostic)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			for _, job := range f.jobs {
				if job.Spec.ComparisonWork() != req.Spec.ComparisonWork() {
					t.Fatal("submission differs from the preview")
				}
			}
		})
	}
	t.Run("invalid detected lock", func(t *testing.T) {
		_, url := newFake(t)
		original := files[reqs]
		files[reqs] = "-e .\n"
		setup(t, py)
		files[reqs] = original
		_, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "bash", "run.sh")
		if code != 64 || !strings.Contains(diagnostic, reqs) || !strings.Contains(diagnostic, "local filesystem") || !strings.Contains(diagnostic, "--lock none") {
			t.Fatalf("lock diagnosis: %d %s", code, diagnostic)
		}
	})
	t.Run("unsafe metadata", func(t *testing.T) {
		f, url := newFake(t)
		f.resolveEligible = true
		setup(t, py)
		// An ignored lock never reaches the job, so it must not block a shell.
		if err := os.WriteFile(".git/info/exclude", []byte("package-lock.json\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(npmLock, []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "bash", "run.sh"); code != 0 {
			t.Fatalf("ignored lock: %d %s", code, diagnostic)
		}
		for _, tc := range []struct {
			name, want string
			write      func(string) error
		}{
			{".python-version", "regular", func(name string) error { return os.Symlink("run.py", name) }},
			{".python-version", "1 MiB", func(name string) error { return os.WriteFile(name, make([]byte, 1<<20+1), 0600) }},
			{reqs, "regular", func(name string) error { return os.Symlink("run.py", name) }},
			{reqs, "1 MiB", func(name string) error { return os.WriteFile(name, make([]byte, 1<<20+1), 0600) }},
		} {
			setup(t, py)
			if err := os.Remove(tc.name); err != nil {
				t.Fatal(err)
			}
			if err := tc.write(tc.name); err != nil {
				t.Skip(err)
			}
			commitProject(t, ".")
			if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--", "bash", "run.sh"); code != 64 || !strings.Contains(diagnostic, tc.want) {
				t.Fatalf("%s %s: %d %s", tc.name, tc.want, code, diagnostic)
			}
			if _, diagnostic, code := runCLI(t, url, "", "run", "--resolve", "--lock", "none", "--", "bash", "run.sh"); code != 0 {
				t.Fatalf("%s without a lock: %d %s", tc.name, code, diagnostic)
			}
		}
	})
	t.Run("retry", func(t *testing.T) {
		f, url := newFake(t)
		setup(t, join(py, npm))
		run := func(lock, key string) (string, int) {
			args := []string{"run", "--id-only", "--lock", lock}
			if key != "" {
				args = append(args, "--key", key)
			}
			out, diagnostic, code := runCLI(t, url, "", append(args, "--", "bash", "run.sh")...)
			return out + diagnostic, code
		}
		f.interruptUpload = true
		if out, code := run(reqs, "retry"); code == 0 {
			t.Fatalf("upload was not interrupted: %s", out)
		}
		f.interruptUpload = false
		// The saved submission keeps its choice, even after HEAD moves.
		if err := os.WriteFile("later.txt", []byte("later"), 0600); err != nil {
			t.Fatal(err)
		}
		commitProject(t, ".")
		if out, code := run("none", "retry"); code != 65 || !strings.Contains(out, "submission_key_conflict") {
			t.Fatalf("retried with another lock: %d %s", code, out)
		}
		first, code := run(reqs, "retry")
		if code != 0 || len(f.jobs) != 1 || f.jobs[f.keys["retry"]].Spec.Environment.LockFile != reqs {
			t.Fatalf("retry: %d %s", code, first)
		}
		if out, code := run(reqs, "retry"); code != 65 || !strings.Contains(out, "submission_key_conflict") || !strings.Contains(out, "myce wait "+f.keys["retry"]) {
			t.Fatalf("retry of acknowledged key with changed checkout: %d %s", code, out)
		}
		if out, err := exec.Command("git", "checkout", "-q", "--detach", "HEAD^").CombinedOutput(); err != nil {
			t.Fatalf("restore original checkout: %v %s", err, out)
		}
		if again, code := run(reqs, "retry"); code != 0 || again != first || len(f.jobs) != 1 {
			t.Fatalf("repeated retry: %d %s", code, again)
		}
		// Naming the detected lock is the same submission.
		for range 2 {
			for _, args := range [][]string{nil, {"--lock", reqs}} {
				args = append(append([]string{"run", "--id-only"}, args...), "--", "python3", "run.py")
				if out, diagnostic, code := runCLI(t, url, "", args...); code != 0 || len(f.jobs) != 2 {
					t.Fatalf("explicit default: %d jobs, %d %s %s", len(f.jobs), code, diagnostic, out)
				}
			}
		}
	})
	t.Run("qualification", func(t *testing.T) {
		f, _ := newFake(t)
		setup(t, join(py, npm))
		want := filepath.Join(t.TempDir(), "answer")
		if err := os.WriteFile(want, []byte("42"), 0600); err != nil {
			t.Fatal(err)
		}
		var matched atomic.Bool
		f.finish = func(j *contract.Job) {
			succeed(f, map[string]string{"out": "42"})(j)
			matched.Store(true)
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/resolve" {
				f.ServeHTTP(w, r)
				return
			}
			comparison := "unverified"
			if matched.Load() {
				comparison = "matched"
			}
			send(w, env.ResolveReport{ReferenceChecked: true, TrialKeys: true, Targets: []env.ResolveTarget{{
				Machine: "one", Target: contract.ExecutionTarget{Platform: "cpu"}, Scope: strings.Repeat("b", 64),
				Revision: strings.Repeat("a", 64), Freshness: "fresh", Eligible: true, Comparison: comparison}}})
		}))
		defer server.Close()
		out, diagnostic, code := runCLI(t, server.URL, "", "run", "--qualify", "--lock", npmLock, "--reference", "out="+want,
			"--out", t.TempDir(), "--", "bash", "run.sh")
		if code != 0 || len(f.jobs) != 2 {
			t.Fatalf("qualification: %d jobs, %d %s %s", len(f.jobs), code, diagnostic, out)
		}
		for _, job := range f.jobs {
			if job.Spec.Environment.LockFile != npmLock || !slices.Contains(job.Spec.Needs.Tools, "bash") {
				t.Fatalf("lost the chosen lock: %+v", job.Spec)
			}
		}
	})
}

func TestPortableUVRun(t *testing.T) {
	f, url := newFake(t)
	f.resolveEligible = true
	dir := t.TempDir()
	t.Chdir(dir)
	// A metadata check may see the frozen pair, never job code or the caller's credentials.
	const checker = `#!/bin/sh
set -eu
test "$*" = "lock --check --offline --no-build --no-cache --no-python-downloads --no-config"
test -f uv.lock && test -f pyproject.toml && test ! -e report.py
test -z "${MYCE_TOKEN:-}"
test -z "${UV_PYTHON:-}"
first=${PATH%%:*}
case ":$PATH:" in *:"${0%/*}":*) exit 1 ;; esac
PATH=/usr/bin:/bin
test "$(readlink "$first/python3.12")" = "$(readlink "${0%/*}/python3.12")"
for alias in python python3 python3.13; do test ! -e "$first/$alias"; done
! grep -q 'stale' pyproject.toml
`
	// Simulate a venv link and check that uv can find its base on PATH.
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	base = filepath.Join(base, "python3.12")
	if err := os.WriteFile(base, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.Symlink(base, filepath.Join(bin, "python3.12")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("UV_PYTHON", "ignored")
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte(checker), 0700); err != nil {
		t.Fatal(err)
	}
	// A project-local environment can precede both external tools.
	for _, name := range []string{"python3.12", "uv"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	// uv does its own interpreter discovery. Its directory also contains
	// a good versioned Python above and aliases into this checkout.
	for _, name := range []string{"python", "python3", "python3.13"} {
		if err := os.Symlink(filepath.Join(dir, "python3.12"), filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", strings.Join([]string{dir, bin, os.Getenv("PATH")}, string(os.PathListSeparator)))
	t.Setenv("MYCE_TOKEN", "local-test-credential")
	const lock = "version = 1\n[[package]]\nname='report'\nversion='1'\nsource={virtual='.'}\n"
	const project = "[project]\nname='report'\nversion='1'\nrequires-python='>=3.12'\n"
	for name, data := range map[string]string{
		"uv.lock":        lock,
		"pyproject.toml": project,
		"report.py":      "import csv\n",
		".gitattributes": "hidden.py export-ignore\n",
		"hidden.py":      "print(1)",
		"inline.py":      "# /// script\n# dependencies = ['extra']\n# ///\n",
	} {
		if err := os.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	commitProject(t, dir)
	resolve := func(args ...string) (string, string, int) {
		return runCLI(t, url, "", append([]string{"run", "--resolve", "--", "uv", "run"}, args...)...)
	}
	check := func(args, want []string) {
		t.Helper()
		out, diag, code := resolve(args...)
		f.mu.Lock()
		defer f.mu.Unlock()
		var req adviceRequest
		var report struct{ Discovery author.Discovery }
		if code != 0 || json.Unmarshal([]byte(out), &report) != nil ||
			json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &req) != nil || req.Spec == nil ||
			!slices.Equal(program(req.Spec), want) || req.Spec.Environment.LockFile != "uv.lock" ||
			len(req.Spec.Needs.Tools) != 0 || !slices.Contains(report.Discovery.Inferred.Imports, "csv") ||
			!slices.Contains(report.Discovery.Observed.Files, "report.py") || len(f.keys) != 0 {
			t.Fatalf("uv run %v: %d %s %s, spec %+v", args, code, diag, out, req.Spec)
		}
	}
	check([]string{"python3", "-u", "report.py", "--with", "a b"}, []string{"python3", "-u", "report.py", "--with", "a b"})
	check([]string{"python3.12", "report.py"}, []string{"python3.12", "report.py"})
	check([]string{"--frozen", "report.py", "a b"}, []string{"python", "report.py", "a b"})
	check([]string{"-m", "report"}, []string{"python", "-m", "report"})
	for _, args := range [][]string{
		{"hidden.py"}, {"python", "hidden.py"}, {"-m", "hidden"}, {"inline.py"}, {"python3.11", "report.py"},
		{"--", "-m", "report"}, {"--locked", "--frozen", "report.py"},
	} {
		if _, diag, code := resolve(args...); code != 64 || !(strings.Contains(diag, "uv run") || strings.Contains(diag, "missing from frozen source")) {
			t.Fatalf("unsafe uv run %v: %d %s", args, code, diag)
		}
	}
	if err := os.WriteFile("pyproject.toml", []byte(project+"dependencies=['stale']\n"), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	for _, args := range [][]string{{"report.py"}, {"--locked", "python", "report.py"}} {
		if _, diag, code := resolve(args...); code != 64 || !strings.Contains(diag, "uv lock") {
			t.Fatalf("accepted stale lock %v: %d %s", args, code, diag)
		}
	}
	check([]string{"--frozen", "report.py"}, []string{"python", "report.py"})
	if err := os.WriteFile("uv.lock", []byte(lock+"[[package]]\nname='other'\nsource={directory='../other'}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	if _, diag, code := resolve("report.py"); code != 64 || !strings.Contains(diag, "local filesystem paths") {
		t.Fatalf("sent a local source to the uv checker: %d %s", code, diag)
	}
	if err := os.WriteFile("pyproject.toml", []byte(project), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("uv.lock", []byte(lock+"[package.dev-dependencies]\ndev=[{name='pytest'}]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	// Only uv installs development groups and the project itself, so it
	// runs in the job with a tool lock covering every kind of worker.
	native := func(want []string, args ...string) {
		t.Helper()
		out, diag, code := runCLI(t, url, "", append([]string{"run", "--resolve", "--"}, args...)...)
		f.mu.Lock()
		defer f.mu.Unlock()
		var req adviceRequest
		if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/resolve"]), &req) != nil || req.Spec == nil ||
			!slices.Equal(program(req.Spec), want) || req.Spec.Environment.LockFile != "pixi.lock" || len(req.Spec.Needs.Tools) != 0 ||
			!strings.Contains(string(req.Spec.Environment.Files["pixi.toml"]), "linux-aarch64") {
			t.Fatalf("native uv %v: %d %s %s, spec %+v", args, code, diag, out, req.Spec)
		}
	}
	standInPixi(t)
	native([]string{"uv", "run", "python", "report.py"}, "uv", "run", "python", "report.py")
	native([]string{"uv", "run", "--frozen", "--", "pytest", "-q"}, "pytest", "-q")
	check([]string{"--locked", "--no-dev", "--", "python", "report.py"}, []string{"python", "report.py"})
	if _, diag, code := runCLI(t, url, "", "run", "--resolve", "--input", "uv.toml=report.py", "--", "uv", "run", "--no-dev", "report.py"); code != 64 || !strings.Contains(diag, "uv.toml") {
		t.Fatalf("ignored staged uv settings: %d %s", code, diag)
	}
	if err := os.WriteFile("uv.lock", []byte(strings.Replace(lock, "virtual", "editable", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	native([]string{"uv", "run", "report.py"}, "uv", "run", "report.py")
	if err := os.WriteFile("uv.lock", []byte(lock), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("uv.toml", []byte("required-version='>1000'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	for _, args := range [][]string{{"report.py"}, {"--frozen", "report.py"}} {
		if _, diag, code := resolve(args...); code != 64 || !strings.Contains(diag, "uv.toml") {
			t.Fatalf("ignored standalone settings %v: %d %s", args, code, diag)
		}
	}
}

func TestLockedEntrySmokeMatchesSubmission(t *testing.T) {
	smoketest.Require(t)
	f, url := newFake(t)
	f.resolveEligible = true
	dir := t.TempDir()
	t.Chdir(dir)
	files := map[string]string{
		"uv.lock": `version = 1
revision = 3
requires-python = ">=3.12"

[[package]]
name = "report"
version = "0.1.0"
source = { virtual = "." }
`,
		"pyproject.toml": "[project]\nname = \"report\"\nversion = \"0.1.0\"\nrequires-python = \">=3.12\"\n",
	}
	for name, data := range files {
		if err := os.WriteFile(name, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Capture the files given to uv without needing a particular Python installed.
	bin, cache := t.TempDir(), t.TempDir()
	const uv = `#!/bin/sh
set -eu
test "$1" = sync
test "$UV_PYTHON_INSTALL_DIR" = "${UV_CACHE_DIR%/uv}/python"
mkdir -p "$UV_CACHE_DIR"
cp uv.lock pyproject.toml "$UV_CACHE_DIR"
`
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte(uv), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	run := func(args ...string) {
		t.Helper()
		if _, stderr, code := runCLI(t, url, "", args...); code != 0 {
			t.Fatalf("myce %v exited %d: %s", args, code, stderr)
		}
	}
	run("init", "--entry", "report", "--", "python", "-c", "print(42)")
	commitProject(t, dir)
	run("spec", "check", "--resolve", "--entry", "report")
	run("spec", "check", "--smoke", "--entry", "report", "--package-cache", cache, ".mycelium/adapter.yaml", "--", "true")
	run("run", "--entry", "report")

	f.mu.Lock()
	request, submitted := f.bodies["POST /api/resolve"], f.jobs[jobID]
	f.mu.Unlock()
	var resolved adviceRequest
	if err := json.Unmarshal([]byte(request), &resolved); err != nil || resolved.Spec == nil {
		t.Fatalf("resolve request missing spec: %v", err)
	}
	if submitted == nil {
		t.Fatal("run did not submit the entry")
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(cache, "uv", name))
		if err != nil || string(got) != want {
			t.Fatalf("smoke staged %s = %q, want %q: %v", name, got, want, err)
		}
		if !bytes.Equal(resolved.Spec.Environment.Files[name], got) || !bytes.Equal(submitted.Spec.Environment.Files[name], got) {
			t.Errorf("resolve or submission differs from smoke for %s", name)
		}
	}
}

func TestEntryRunIDOnlyWritesReceiptWithoutInheritedReceiver(t *testing.T) {
	f, url := newFake(t)
	t.Chdir(project(t))
	t.Setenv(contract.EnvQueue, url)
	t.Setenv(contract.EnvToken, token)
	t.Setenv("MYCE_NOTIFY", "receiver")
	var out, stderr bytes.Buffer
	code := Main([]string{"run", "--id-only", "--entry", "report", "--priority", "urgent"}, strings.NewReader(""), &out, &stderr)
	if code != 0 || out.String() != jobID+"\n" || stderr.Len() != 0 {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), stderr.String())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.requests, "POST /api/jobs") || slices.Contains(f.requests, "POST /api/jobs/notify") {
		t.Fatalf("unexpected submit request: %v", f.requests)
	}
	path := onlyReceipt(t)
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || entries[0].Name() != "receipt.json" {
		t.Fatalf("receipt contents %v: %v", entries, err)
	}
	var got struct {
		JobID  string            `json:"job_id"`
		Status contract.JobState `json:"status"`
		Spec   contract.Spec     `json:"spec"`
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &got); err != nil || got.JobID != jobID || got.Status != contract.StateQueued ||
		f.jobs[jobID].Spec.JobPriority != "urgent" || len(got.Spec.Files[SourceBundle].SHA256) != 64 {
		t.Fatalf("receipt %s: %v", data, err)
	}
}

func TestPortableSourceEditKeepsAcknowledgedReceipt(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	original, err := os.ReadFile("job.yaml")
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"run", "--id-only", "--lock", "none", "--key", "fixed-source", "--", "cat", "job.yaml"}
	first, diagnostic, code := runCLI(t, url, "", args...)
	if code != 0 || strings.TrimSpace(first) != jobID {
		t.Fatalf("original exit %d: %s %s", code, first, diagnostic)
	}
	path := onlyReceipt(t)
	for _, commit := range []bool{false, true} {
		accepted, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile("job.yaml", []byte("changed source\n"), 0644); err != nil {
			t.Fatal(err)
		}
		if commit {
			commitProject(t, ".")
		}
		requests := len(f.requests)
		out, diagnostic, code := runCLI(t, url, "", args...)
		if code != 65 || out != "" || !strings.Contains(diagnostic, "submission_key_conflict") ||
			!strings.Contains(diagnostic, "myce wait "+jobID) || slices.Contains(f.requests[requests:], "POST /api/jobs") {
			t.Errorf("source changed (committed=%t): exit %d, %s %s, %d new requests", commit, code, out, diagnostic, len(f.requests)-requests)
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, accepted) {
			t.Errorf("source changed (committed=%t): acknowledged receipt was replaced (%v)", commit, err)
		}
		if commit {
			if out, err := exec.Command("git", "checkout", "-q", "--detach", "HEAD^").CombinedOutput(); err != nil {
				t.Fatalf("restore original commit: %v %s", err, out)
			}
		} else if err := os.WriteFile("job.yaml", original, 0644); err != nil {
			t.Fatal(err)
		}
		out, diagnostic, code = runCLI(t, url, "", args...)
		if code != 0 || out != first || len(f.jobs) != 1 {
			t.Fatalf("original source restored: exit %d, %s %s, jobs %d", code, out, diagnostic, len(f.jobs))
		}
	}
}

func TestEntryRunInterruptedUploadRetainsSource(t *testing.T) {
	f, url := newFake(t)
	t.Chdir(project(t))
	f.mu.Lock()
	f.interruptUpload = true
	f.mu.Unlock()
	args := []string{"run", "--entry", "report", "--key", "retry"}
	if _, stderr, code := runCLI(t, url, "", args...); code == 0 || !strings.Contains(stderr, "file_upload_interrupted") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	path := onlyReceipt(t)
	source := filepath.Join(filepath.Dir(path), "source.tar")
	before, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(before, []byte(`"status": "intent"`)) {
		t.Fatalf("pending receipt %s: %v", before, err)
	}
	if data, err := os.ReadFile(source); err != nil || len(data) == 0 {
		t.Fatalf("pending source has %d bytes: %v", len(data), err)
	}
	if _, stderr, code := runCLI(t, url, "", "version"); code != 0 || stderr != "" {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("cleanup removed unconfirmed source: %v", err)
	}
	f.mu.Lock()
	f.interruptUpload = false
	f.mu.Unlock()
	if _, stderr, code := runCLI(t, url, "", args...); code != 0 {
		t.Fatalf("retry exit %d: %s", code, stderr)
	}
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		t.Fatalf("staged source after acknowledgement: %v", err)
	}
}

func TestLostEntryReplyWithBlockedSource(t *testing.T) {
	t.Chdir(project(t))
	o := contract.Overrides{Key: "lost", Preemptible: true}
	sub, release, err := author.LockEntry(t.Context(), "", "report", o)
	if err != nil {
		t.Fatal(err)
	}
	release()
	// Simulate an older client that staged a credential before the check.
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "id_rsa", Mode: 0600, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sub.Source, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	var saved map[string]json.RawMessage
	data, err := os.ReadFile(sub.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	original := sub.Spec
	original.Preemptible = true
	if string(saved["fingerprint"]) != fmt.Sprintf("%q", contract.SubmissionFingerprint(original)) {
		t.Error("missing original fingerprint before upload")
	}
	sub.Spec.Files[SourceBundle] = contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(buf.Bytes())), SizeBytes: int64(buf.Len())}
	sub.Spec.Preemptible = true
	saved["spec"], _ = json.Marshal(sub.Spec)
	delete(saved, "fingerprint")
	if err := writeJSON(sub.Receipt, saved); err != nil {
		t.Fatal(err)
	}
	// Accept the submission, discarding the reply before it reaches the receipt.
	f, _ := newFake(t)
	req := httptest.NewRequest("POST", "/api/jobs", bytes.NewReader(saved["spec"]))
	req.Header.Set("Authorization", "Bearer "+token)
	f.ServeHTTP(httptest.NewRecorder(), req)
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/submissions" {
			t.Errorf("unexpected retry request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		switch mode.Load() {
		case 0:
			refuse(w, 403, "unavailable")
		case 1:
			refuse(w, 404, contract.CodeJobUnknown)
		case 2:
			refuse(w, 404, "route_unknown")
		case 3:
			t.Error("sent a lookup for an unknown legacy field")
			refuse(w, 409, contract.CodeSubmissionConflict)
		default:
			var lookup contract.SubmissionLookup
			if err := json.NewDecoder(r.Body).Decode(&lookup); err != nil || lookup.Fingerprint != contract.SubmissionFingerprint(sub.Spec) {
				refuse(w, 409, contract.CodeSubmissionConflict)
				return
			}
			send(w, f.jobs[jobID])
		}
	}))
	defer srv.Close()
	for i, want := range []string{"same key", "id_rsa", "update the queue", "newer myce", jobID} {
		mode.Store(int32(i))
		if i >= 3 {
			// A reader that does not recognize a newer spec field drops it.
			saved["spec"] = bytes.ReplaceAll(saved["spec"], []byte(`"preemptible"`), []byte(`"future_field"`))
			if i == 4 {
				saved["fingerprint"], _ = json.Marshal(contract.SubmissionFingerprint(sub.Spec))
			}
			if err := writeJSON(sub.Receipt, saved); err != nil {
				t.Fatal(err)
			}
		}
		out, diag, code := runCLI(t, srv.URL, "", "run", "--entry", "report", "--id-only", "--key", "lost")
		if (code == 0) != (i == 4) || !strings.Contains(out+diag, want) || i == 2 && !strings.Contains(diag, "same key") || strings.Contains(diag, "new --key") {
			t.Errorf("phase %d exit %d: %s %s", i, code, out, diag)
		}
	}
	if _, err := os.Stat(sub.Source); !os.IsNotExist(err) {
		t.Errorf("accepted source not released: %v", err)
	}
}

func TestEntryUploadsReuseQueueBytesAcrossCheckouts(t *testing.T) {
	f, url := newFake(t)
	args := []string{"run", "--entry", "report", "--input", "payload=job.yaml"}
	run := func(key string) []string {
		t.Helper()
		t.Chdir(project(t))
		f.mu.Lock()
		f.requests = nil
		f.mu.Unlock()
		if _, stderr, code := runCLI(t, url, "", append(slices.Clone(args), "--key", key)...); code != 0 {
			t.Fatalf("exit %d: %s", code, stderr)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		return slices.Clone(f.requests)
	}
	first := run("first")
	reused := run("second")
	count := func(requests []string, prefix string) int {
		n := 0
		for _, req := range requests {
			if strings.HasPrefix(req, prefix) {
				n++
			}
		}
		return n
	}
	if count(first, "PATCH /api/files/uploads/") != 2 ||
		count(reused, "POST /api/files/uploads/") != 0 ||
		count(reused, "PATCH /api/files/uploads/") != 0 ||
		count(reused, "HEAD /api/files/blobs/") != 2 {
		t.Fatalf("initial requests %v; second checkout requests %v", first, reused)
	}
}

func TestStartupCleansAcknowledgedReceipts(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tc := range []struct {
		name, body string
		remove     bool
	}{
		{"legacy", `{"job_id":"accepted","status":"queued","spec":{"legacy_field":true}}`, true},
		{"crash-after-recording", `{"job_id":"accepted","status":"running","uploads":{"files/input":"input-frozen"}}`, true},
		{"pending", `{"status":"intent"}`, false},
		{"unconfirmed", `{"submission_unconfirmed":"reply lost"}`, false},
		{"malformed", `{"job_id":"partial"`, false},
	} {
		dir := filepath.Join(".mycelium", "receipts", fmt.Sprintf("%x", sha256.Sum256([]byte(tc.name))))
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "receipt.json")
		if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"source.tar", "extension.json", "input-frozen"} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("staged"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if _, stderr, code := runCLI(t, "", "", "version"); code != 0 || stderr != "" {
			t.Fatalf("exit %d: %s", code, stderr)
		}
		for _, name := range []string{"source.tar", "extension.json", "input-frozen"} {
			removed := tc.remove && (name != "input-frozen" || tc.name == "crash-after-recording")
			_, err := os.Stat(filepath.Join(dir, name))
			if removed && !os.IsNotExist(err) || !removed && err != nil {
				t.Errorf("%s %s, want removed=%v: %v", tc.name, name, removed, err)
			}
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != tc.body {
			t.Errorf("%s receipt changed to %q: %v", tc.name, data, err)
		}
	}
}

func TestProjectPortability(t *testing.T) {
	root := project(t)
	t.Chdir(root)
	if err := os.WriteFile("requirements.txt", []byte("idna==3.10\n"), 0644); err != nil {
		t.Fatal(err)
	}
	commitProject(t, root)
	adapter := `project: example
entries:
  report:
    run: {command: [sh, -c, echo report]}
  train:
    run: {command: ["true"]}
    needs: {platform: cuda}
    environment: {lock_file: requirements.txt, python: "3.12"}
  verify:
    run: {command: [sh, -c, echo verify]}
`
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(adapter), 0644); err != nil {
		t.Fatal(err)
	}
	m := contract.MachineView{ID: "private-host", Fresh: true, Off: "maintenance", Inventory: contract.Inventory{
		Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}},
		LogicalCPUs: 4, Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}},
	}}
	live := m
	live.ID, live.Off = "online-host", ""
	live.Inventory.ToolsAsked = []string{"zip"}
	live.Inventory.StorageRole = contract.NoRetainedData
	var rejectTrain atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/portability" {
			t.Errorf("unexpected route %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var req adviceRequest
		if err := json.Unmarshal(body, &req); err != nil || req.Spec == nil {
			t.Errorf("bad request: %v", err)
			return
		}
		if rejectTrain.Load() && req.Spec.Name == "train" {
			w.WriteHeader(http.StatusBadRequest)
			send(w, contract.APIError{Code: "job_placement_invalid", Message: "invalid placement"})
			return
		}
		report, err := env.Portability(r.Context(), body, contract.View{Machines: []contract.MachineView{m, live, live}})
		if err != nil {
			t.Error(err)
		}
		send(w, report)
	}))
	defer server.Close()
	out, stderr, code := runCLI(t, server.URL, "", "portability", "--all", "--summary")
	if code != 0 || !strings.HasPrefix(out, "report, verify  linux/amd64/cpu") || !strings.Contains(out, "train  linux/amd64/cuda") ||
		!strings.Contains(out, "prepares each attempt") || strings.Count(out, "uncovered") != 2 || strings.Count(out, "offline") != 2 || strings.Contains(out, m.ID) {
		t.Fatalf("exit %d: %s %s", code, out, stderr)
	}
	out, stderr, code = runCLI(t, server.URL, "", "portability", "--all", "--json")
	var reports map[string]env.PortabilityReport
	if code != 0 || json.Unmarshal([]byte(out), &reports) != nil || len(reports["report"].FleetTargets) != 2 ||
		len(reports["verify"].FleetTargets) != 2 || len(reports["train"].Targets) != 1 {
		t.Fatalf("exit %d: %s %s", code, out, stderr)
	}
	rejectTrain.Store(true)
	for _, format := range []string{"--summary", "--json"} {
		out, stderr, code = runCLI(t, server.URL, "", "portability", "--all", format)
		if code == 0 || !strings.Contains(stderr, "train") || !strings.Contains(out, "verify") || strings.Contains(out, "train") {
			t.Fatalf("entry refusal %s: exit %d: %s %s", format, code, out, stderr)
		}
	}
	rejectTrain.Store(false)
	adapter += `  archive:
    run: {command: [zip, -h]}
    needs: {tools: [zip]}
  analyze:
    run: {command: [python, analyze.py]}
    environment: {lock_file: tools/uv.lock, python: "3.12"}
  inspect:
    run: {command: [python, inspect.py]}
    environment: {lock_file: tools/uv.lock, python: "3.12"}
`
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(adapter), 0644); err != nil {
		t.Fatal(err)
	}
	out, stderr, code = runCLI(t, server.URL, "", "portability", "--all", "--summary")
	if code != 64 || !strings.Contains(stderr, "analyze, inspect") || strings.Count(stderr, filepath.Join("tools", "uv.lock")) != 1 ||
		!strings.Contains(out, "zip missing") || strings.Count(out, "bundle the tool") != 1 ||
		!strings.Contains(stderr, "uv lock") || strings.Contains(stderr, root) || strings.Count(out, "offline") != 3 {
		t.Fatalf("missing lock should leave the other reports visible, exit %d: %s %s", code, out, stderr)
	}
}

func TestExtensionPortabilityParity(t *testing.T) {
	var reads atomic.Int32
	var snapshot atomic.Bool
	linux := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	mac := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/portability":
			if snapshot.Load() {
				send(w, env.PortabilityReport{ParityChecked: true, FleetTargets: []contract.ExecutionTarget{linux},
					Targets: []env.PortabilityTarget{{Hosts: []env.PortabilityHost{{Target: &linux, Admission: "eligible", Parity: "recorded"}}}}})
				return
			}
			send(w, env.PortabilityReport{FleetTargets: []contract.ExecutionTarget{linux, mac},
				Targets: []env.PortabilityTarget{{Parity: "generic reminder", Hosts: []env.PortabilityHost{
					{Target: &linux, Admission: "eligible", Qualification: "qualified", Freshness: "fresh"},
					{Target: &mac, Admission: "refused: machine is off: maintenance"},
				}}}})
		case "/api/parity":
			reads.Add(1)
			if r.URL.Query().Get("project") != "demo" {
				t.Errorf("unexpected project: %s", r.URL)
			}
			send(w, []contract.ParityApproval{
				{Project: "demo", Work: "extension:test", Kind: "mac,arm", Evidence: "proof"},
				{Project: "demo", Work: "extension:other", Kind: "cpu", Evidence: "other"},
				{Project: "other", Work: "extension:test", Kind: "linux/amd64/cpu", Evidence: "other"},
			})
		default:
			t.Errorf("unexpected route %s", r.URL)
		}
	}))
	defer server.Close()
	out, diagnostic, code := runCLI(t, server.URL, "", "portability", "--extension", "test@1", "--project", "demo", "--summary")
	if code != 0 || diagnostic != "" || !strings.Contains(out, "linux/amd64/cpu eligible, qualified, parity missing") ||
		!strings.Contains(out, "darwin/arm64/cpu offline, parity recorded") || strings.Contains(out, "generic reminder") ||
		!strings.Contains(out, "myce parity add --project demo --work extension:test --evidence JOB_ID") {
		t.Fatalf("exit %d: %s %s", code, out, diagnostic)
	}
	t.Chdir(t.TempDir())
	const variant = `  test:
    source: {directory: src}
    variants:
      - target: {os: linux, arch: amd64, platform: cpu}
        execution: {main: {command: ["true"]}}
        checks: {qualification: ["true"]}
        baselines: {'extension:test': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`
	if err := os.Mkdir("src", 0700); err != nil {
		t.Fatal(err)
	}
	adapter := "project: demo\nentries:\n" + variant + strings.ReplaceAll(variant, "test", "second")
	for name, content := range map[string]string{"adapter.yaml": adapter, "src/in.txt": "1", "src/out.txt": "1"} {
		if err := os.WriteFile(name, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	reads.Store(0)
	out, diagnostic, code = runCLI(t, server.URL, "", "portability", "--adapter", "adapter.yaml", "--all", "--json")
	var reports map[string]env.PortabilityReport
	if code != 0 || json.Unmarshal([]byte(out), &reports) != nil || reads.Load() != 1 ||
		reports["test"].Targets[0].Hosts[1].Parity != "recorded" || reports["second"].Targets[0].Hosts[1].Parity != "missing" {
		t.Fatalf("exit %d, %d parity reads: %s %s", code, reads.Load(), out, diagnostic)
	}
	snapshot.Store(true)
	reads.Store(0)
	out, diagnostic, code = runCLI(t, server.URL, "", "portability", "--extension", "test@1", "--project", "demo", "--summary")
	if code != 0 || reads.Load() != 0 || !strings.Contains(out, "parity recorded") || strings.Contains(out, "parity missing") {
		t.Fatalf("replaced queue snapshot: %d reads, %s %s", reads.Load(), out, diagnostic)
	}
}

// An input can be one of the extension's assets that the queue has since
// removed. Running the entry again uploads it, so it has to come first.
func TestRunUploadsBeforeItRegisters(t *testing.T) {
	queue, _ := newFake(t)
	data := "weights"
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queue.mu.Lock()
		_, stored := queue.blobs[sum]
		queue.mu.Unlock()
		if r.URL.Path == "/api/extensions" && !stored {
			refuse(w, http.StatusServiceUnavailable, contract.CodeFileStoreBusy)
			return
		}
		queue.ServeHTTP(w, r)
	}))
	defer srv.Close()
	t.Chdir(t.TempDir())
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Mkdir("src", 0o700))
	for name, content := range map[string]string{"src/in.txt": "1", "src/out.txt": "1", "weights.bin": data, "adapter.yaml": fmt.Sprintf(`project: demo
entries:
  test:
    source: {directory: src}
    assets: {weights.bin: {sha256: %s, size_bytes: %d}}
    variants:
      - target: {os: linux, arch: amd64, platform: cpu}
        execution: {main: {command: ["true"]}}
        checks: {qualification: ["true"]}
        baselines: {'extension:test': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`, sum, len(data))} {
		must(os.WriteFile(name, []byte(content), 0o600))
	}
	if out, diagnostic, code := runCLI(t, srv.URL, "", "run", "--id-only", "--adapter", "adapter.yaml", "--entry", "test", "--input", "weights.bin=weights.bin"); code != 0 {
		t.Fatalf("exit %d: %s %s", code, out, diagnostic)
	}
}

func TestEntryAdviceLeavesNoStagedReceipt(t *testing.T) {
	f, url := newFake(t)
	t.Chdir(project(t))
	adapter := filepath.Join(".mycelium", "adapter.yaml")
	if _, stderr, code := runCLI(t, url, "", "spec", "check", "--resolve", "--entry", "report", adapter); code != 1 || !strings.Contains(stderr, "no eligible target") {
		t.Fatalf("resolve exit %d: %s", code, stderr)
	}
	if _, stderr, code := runCLI(t, url, "", "portability", "--adapter", adapter, "--entry", "report"); code != 0 {
		t.Fatalf("portability exit %d: %s", code, stderr)
	}
	local := filepath.Join(t.TempDir(), "private.txt")
	if err := os.WriteFile(local, []byte("only the digest may travel"), 0600); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.requests = nil
	f.resolveEligible = true
	f.mu.Unlock()
	// Entry-specific flags must not forward the caller's own authority.
	other := project(t)
	private := filepath.Join(other, ".config", "myce")
	if err := os.MkdirAll(private, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(private, "caller.token"), []byte("test-caller-only"), 0600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, other)
	if alias := filepath.Join(t.TempDir(), "local"); os.Symlink(private, alias) == nil {
		private = alias
	}
	for _, mode := range []string{"--resolve", "--id-only"} {
		for _, extra := range [][]string{
			{"--input", "data=" + filepath.Join(private, "caller.token")},
			{"--", "key=" + token},
			{"--", "--api-key=test-caller-only"},
		} {
			out, diag, code := runCLI(t, url, "", append([]string{"run", mode, "--entry", "report"}, extra...)...)
			if code != 64 || out != "" || !strings.Contains(diag, "credential") ||
				strings.Contains(diag, private) || strings.Contains(diag, token) || strings.Contains(diag, "test-caller-only") {
				t.Errorf("%s accepted or disclosed a credential override (exit %d)", mode, code)
			}
		}
	}
	t.Run("source", func(t *testing.T) {
		t.Chdir(other)
		if _, diag, code := runCLI(t, url, "", "run", "--resolve", "--entry", "report"); code != 64 || !strings.Contains(diag, "credential") {
			t.Fatalf("entry accepted reserved credentials from the archive (exit %d)", code)
		}
		directory := filepath.Join(t.TempDir(), "entry.yaml")
		if err := os.WriteFile(directory, []byte("project: sample\nentries:\n  report:\n    source: {directory: .}\n    run: {command: [echo]}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, diag, code := runCLI(t, url, "", "run", "--resolve", "--adapter", directory, "--entry", "report"); code != 64 || !strings.Contains(diag, "credential") || strings.Contains(diag, "allow_dirty") {
			t.Fatalf("wrong credential advice for a directory: %d %s", code, diag)
		}
	})
	t.Run("resolved authority", func(t *testing.T) {
		t.Setenv(contract.EnvToken, "")
		t.Setenv(contract.EnvQueue, "")
		t.Setenv(contract.EnvJoin, "")
		t.Setenv(contract.EnvDevSessionRoot, "")
		write := func(data string) string {
			p := filepath.Join(t.TempDir(), "fixture")
			if err := os.WriteFile(p, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			return p
		}
		cred := write(fmt.Sprintf("MYCE_TOKEN=%q\n", token))
		config := write(fmt.Sprintf(`{"queue":%q,"credentials":%q}`, url, cred))
		join := write(fmt.Sprintf(`{"version":1,"token":%q,"fingerprint":%q,"address":%q}`, token, strings.Repeat("0", 64), "https://127.0.0.1:1"))
		for _, auth := range [][]string{{"--queue", url, "--token", token}, {"--config", config}, {"--joining-file", join}} {
			for _, mode := range []string{"--resolve", "--id-only"} {
				var out, diag bytes.Buffer
				args := append([]string{"run", mode, "--entry", "report"}, auth...)
				code := Main(append(args, "--", "key="+token), strings.NewReader(""), &out, &diag)
				if code != 64 || out.Len() != 0 || !strings.Contains(diag.String(), "credential") || strings.Contains(diag.String(), token) {
					t.Fatalf("%s via %s accepted or disclosed resolved authority (exit %d)", mode, auth[0], code)
				}
			}
		}
	})
	args := []string{"run", "--resolve", "--summary", "--entry", "report", "--input", "payload=" + local,
		"--priority", "low", "--preemptible", "--", "one argument"}
	t.Setenv("MYCE_NOTIFY", "inherited")
	var out, diag bytes.Buffer
	if code := Main(args, strings.NewReader(""), &out, &diag); code != 0 || diag.Len() != 0 || !strings.Contains(out.String(), `"machines":["m1"]`) {
		t.Fatalf("entry preview: %d %s %s", code, &out, &diag)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var req adviceRequest
	raw := f.bodies["POST /api/resolve"]
	if !slices.Equal(f.requests, []string{"POST /api/resolve"}) || json.Unmarshal([]byte(raw), &req) != nil ||
		req.Spec == nil || req.Spec.Files["payload"].SHA256 == "" || req.Spec.Files[SourceBundle].SHA256 == "" ||
		!slices.Equal(req.Spec.Run.Command, []string{"sh", "-c", "echo report", "one argument"}) ||
		req.Spec.JobPriority != "low" || !req.Spec.Preemptible || strings.Contains(raw, local) || strings.Contains(raw, "only the digest") {
		t.Fatalf("preview changed the entry or sent local data: %v %s", f.requests, raw)
	}
	if _, err := os.Stat(filepath.Join(".mycelium", "receipts")); !os.IsNotExist(err) {
		t.Fatalf("advice created receipt storage: %v", err)
	}
}

func onlyReceipt(t *testing.T) string {
	t.Helper()
	receipts, err := filepath.Glob(filepath.Join(".mycelium", "receipts", "*", "receipt.json"))
	if err != nil || len(receipts) != 1 {
		t.Fatalf("receipts %v: %v", receipts, err)
	}
	return receipts[0]
}

func TestResolveBatchInputsBeforeUpload(t *testing.T) {
	work := t.TempDir()
	t.Chdir(work)
	f, url := newFake(t)
	f.resolveEligible = true
	root := t.TempDir()
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const job = "name: mapped\nproject: test\nrun: {command: [cat, data]}\n"
	resolve := []string{"spec", "check", "--resolve", "--files-from", root, "job.yaml"}
	submit := []string{"submit", "--files-from", root, "job.yaml"}
	reject := func(field, want string) {
		t.Helper()
		write("job.yaml", job+field)
		for _, args := range [][]string{resolve, submit} {
			if out, diagnostic, code := runCLI(t, url, "", args...); code == 0 || !strings.Contains(out+diagnostic, want) {
				t.Fatalf("%s accepted or misdiagnosed %s: %s %s", args[0], field, out, diagnostic)
			}
		}
	}
	reject("files: {data: {sha256: "+strings.Repeat("a", 64)+", size_bytes: 3}}", "files-from")
	reject("inputs: {data: absent}", "data")
	if err := os.Symlink(filepath.Join(work, "job.yaml"), filepath.Join(root, "outside")); err == nil {
		reject("inputs: {data: outside}", "escapes")
	}
	write(filepath.Join(root, "private-source"), "abc")
	const locked = "inputs: {data: private-source}\nenvironment: {python: '3.12', lock_file: requirements.txt}"
	write(filepath.Join(root, "requirements.txt"), "different input root")
	reject(locked, "missing requirements.txt")
	reject(strings.Replace(locked, "requirements.txt", "../requirements.txt", 1), "lock_file")
	if err := os.Symlink(root, "outside"); err == nil {
		reject(strings.Replace(locked, "requirements.txt", "outside/requirements.txt", 1), "lock_file")
	}
	if err := os.Mkdir("uv.lock", 0700); err != nil {
		t.Fatal(err)
	}
	reject(strings.Replace(locked, "requirements.txt", "uv.lock", 1), "regular file")
	write("package-lock.json", "{}")
	reject("environment: {backend: npm, lock_file: package-lock.json}", "missing package.json")
	write("requirements.txt", strings.Repeat("a", (1<<20)+1))
	reject(locked, "exceeds 1 MiB")
	for _, body := range []string{
		"inputs: {data: private-source}\npipeline: {}",
		"pipeline:\n  stages:\n  - name: infer\n    job:\n      inputs: {data: private-source}",
	} {
		write("job.yaml", "name: batch\nproject: test\n"+body)
		for _, args := range [][]string{resolve, submit} {
			out, diagnostic, code := runCLI(t, url, "", args...)
			if code == 0 || !strings.Contains(diagnostic, "inputs") || strings.Contains(out+diagnostic, "private-source") {
				t.Errorf("%s did not refuse pipeline-local inputs safely", args[0])
			}
		}
	}
	if len(f.requests) != 0 {
		t.Fatalf("invalid batch reached the queue: %v", f.requests)
	}
	const lock = "anyio==4.8.0\n"
	write("requirements.txt", lock)
	write("job.yaml", job+locked)
	if _, err, code := runCLI(t, url, "", resolve...); code != 0 || len(f.blobs) != 0 || len(f.jobs) != 0 || f.bodies[contract.RouteResolve] == "" || strings.Contains(f.bodies[contract.RouteResolve], "private-source") {
		t.Fatalf("read-only resolve: %s %v", err, f.requests)
	}
	if _, err, code := runCLI(t, url, "", submit...); code != 0 || f.jobs[jobID] == nil || f.jobs[jobID].Spec.Files["data"].SizeBytes != 3 {
		t.Fatalf("mapped submit: %s", err)
	}
	var resolved adviceRequest
	if err := json.Unmarshal([]byte(f.bodies[contract.RouteResolve]), &resolved); err != nil || resolved.Spec == nil {
		t.Fatalf("resolve request missing spec: %v", err)
	}
	for _, spec := range []*contract.Spec{resolved.Spec, &f.jobs[jobID].Spec} {
		if got := spec.Environment.Files; len(got) != 1 || string(got["requirements.txt"]) != lock {
			t.Fatalf("did not freeze the job's lock: %q", got)
		}
	}
}

func TestProjectStatusUsesQueueClockOnOlderQueues(t *testing.T) {
	now := time.Date(2027, time.January, 1, 0, 30, 0, 0, time.UTC)
	cutoff := now.Add(-time.Hour).Format(time.RFC3339Nano)
	for _, old := range []bool{false, true} {
		t.Run(fmt.Sprintf("older queue=%t", old), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch query := r.URL.Query(); {
				case old && query.Get("since") == "1h0m0s":
					w.WriteHeader(http.StatusBadRequest)
					json.NewEncoder(w).Encode(contract.APIError{Code: "status_query_invalid"})
				case old && query.Get("sections") == "work":
					json.NewEncoder(w).Encode(contract.CompactStatus{Now: now})
				case !old && query.Get("since") == "1h0m0s", old && query.Get("since") == cutoff:
					json.NewEncoder(w).Encode(contract.CompactStatus{Jobs: []contract.CompactJob{{ID: "in", State: contract.StateSucceeded}}})
				default:
					t.Errorf("unexpected status query %s", query.Encode())
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			out, diagnostic, code := runCLI(t, server.URL, "", "status", "--project", "sample", "--since", "1h")
			if code != 0 || diagnostic != "" || out != "sample: 1 succeeded, 0 failed\n" {
				t.Fatalf("exit %d, output %q, diagnostic %q", code, out, diagnostic)
			}
		})
	}
}

func TestHostOffWaitUsesMaintenanceAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, action, post, read, want, diagnostic string
		exit, writes, reads                        int
	}{
		{"legacy reply", "off", `{"machine":"requested","quiescent":false}`,
			`{"machine":"requested","quiescent":true}`, `{"machine":"requested","quiescent":true}`, "", 0, 1, 1},
		{"different reply name", "off", `{"machine":"requested","off":"maintenance","quiescent":false}`,
			`{"machine":"reported","quiescent":true}`, `{"machine":"reported","quiescent":true}`,
			"myce host off requested --wait", 1, 1, 1},
		{"status of host never drained", "status", "",
			`{"machine":"requested","quiescent":true}`, `{"machine":"requested","quiescent":true}`, "", 0, 0, 1},
		{"already off", "off", `{"machine":"requested","off":"maintenance","quiescent":true}`,
			"", `{"machine":"requested","off":"maintenance","quiescent":true}`, "", 0, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes, reads atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/hosts/requested/maintenance" {
					http.NotFound(w, r)
					return
				}
				if r.Method == http.MethodPost {
					writes.Add(1)
					fmt.Fprint(w, tc.post)
					return
				}
				reads.Add(1)
				fmt.Fprint(w, tc.read)
			}))
			defer srv.Close()
			out, diagnostic, exit := runCLI(t, srv.URL, "", "host", tc.action, "requested", "--wait", "--timeout", "5s")
			if out != tc.want+"\n" || exit != tc.exit || !strings.Contains(diagnostic, tc.diagnostic) ||
				(tc.diagnostic == "" && diagnostic != "") || int(writes.Load()) != tc.writes || int(reads.Load()) != tc.reads {
				t.Fatalf("exit %d, %d writes, %d reads, stdout %q, stderr %q", exit, writes.Load(), reads.Load(), out, diagnostic)
			}
		})
	}
}

func TestHostHoldLocalTime(t *testing.T) {
	const zone = "America/New_York"
	if os.Getenv(hostHoldTZ) == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHostHoldLocalTime$")
		cmd.Env = append(os.Environ(), hostHoldTZ+"="+zone)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("local time check: %v\n%s", err, out)
		}
		return
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	end := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC)
	if _, err := holdUntil("01:30", end.In(loc)); err == nil || !strings.Contains(err.Error(), "offset") {
		t.Errorf("ambiguous local time accepted: %v", err)
	}
	if got, err := holdUntil("2026-11-01T01:30:00-05:00", end.In(loc)); err != nil || !got.Equal(end) {
		t.Errorf("explicit offset: %v %v", got, err)
	}
	h := contract.Hold{Code: contract.ReasonMachineOff, Deadline: &end}
	if got := h.SummaryAt(end.Add(-time.Hour)); !strings.Contains(got, end.In(loc).Format("15:04:05 MST -07:00")) {
		t.Errorf("missing local zone: %s", got)
	}
}

func TestLooseCommandAdvice(t *testing.T) {
	t.Chdir(t.TempDir())
	for name, body := range map[string]string{"here.py": "pass", "d.txt": "ok", ".gitignore": "ignored\n", "ignored": "private", ".env": "private"} {
		if err := os.WriteFile(name, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		argv []string
		want string
	}{
		{[]string{"run", "nofile.py"}, "nofile.py isn't in this folder."},
		{[]string{"run", "her.py"}, "Did you mean here.py?"},
		{[]string{"run", "--", "cat", ".env"}, "hidden files stay here because they often hold passwords"},
	} {
		_, msg, code := runCLI(t, "", "", tc.argv...)
		if code != 64 || !strings.Contains(msg, tc.want) {
			t.Fatalf("%v %d %s", tc.argv, code, msg)
		}
	}
	for _, log := range []string{"FileNotFoundError: [Errno 2] No such file or directory: 'd.txt'", "Error: ENOENT: no such file or directory, open 'd.txt'", "cat: d.txt: No such file or directory"} {
		if name := missingInput(log); name != "d.txt" || !author.RetryInput(t.Context(), name) {
			t.Fatal(log)
		}
	}
	for _, file := range []string{".env", "ignored", "../other", "missing"} {
		if author.RetryInput(t.Context(), file) {
			t.Fatal(file)
		}
	}
}

func TestProjectPolicyDoesNotTreatSimilarNamesAsTheSame(t *testing.T) {
	var doc strings.Builder
	doc.WriteString("version: 1\nprojects:\n")
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&doc, "  harmless-%d: {weight: 1}\n", i)
	}
	doc.WriteString(`  example: {allowed_machines: [a,b], stored_on: [a]}
  Example: {allowed_machines: [b]}
  loose: {}
  same: {allowed_machines: [b,a], stored_on: [a]}
  strict: {allowed_machines: [a], stored_on: []}
  different: {allowed_machines: [a,c], stored_on: [a]}
  storage: {allowed_machines: [a], stored_on: [b]}
  classed: {classes: {experiment: {allowed_machines: [a]}}}
`)
	for _, tc := range []struct {
		owner, selected string
		allow           bool
	}{
		{"example", "example", true}, {"Example", "Example", true}, {"example", "Example", false},
		{"example", "loose", false}, {"example", "same", true}, {"example", "strict", true},
		{"example", "different", false}, {"example", "storage", false}, {"classed", "loose", false},
		{"classed", "strict", true}, {"EXAMPLE", "loose", false}, {"harmless-1", "loose", true},
	} {
		err := checkProject(tc.selected, []author.FileOwner{{Project: tc.owner, Hints: []string{tc.owner}}}, doc.String(), "experiment", func(author.FileOwner, bool) string { return "" })
		if (err == nil) != tc.allow {
			t.Errorf("%s to %s: %v", tc.owner, tc.selected, err)
		}
	}
}

func TestProjectRulesCheckedBeforeUpload(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.MkdirAll(".mycelium", 0755); err != nil {
		t.Fatal(err)
	}
	for file, data := range map[string]string{".mycelium/adapter.yaml": "project: restricted", "run.py": "pass", "nested/.git": "gitdir: other", "nested/run.py": "pass"} {
		if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/api/policy" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 400)
			return
		}
		send(w, contract.PolicyDocument{YAML: "version: 1\nprojects:\n  restricted:\n    stored_on: []\n"})
	}))
	defer srv.Close()
	for script, msg := range map[string]string{"run.py": "data rules", "nested/run.py": "another project"} {
		_, diagnostic, code := runCLI(t, srv.URL, "", "run", "--project", "other", "--", "python3", script)
		if code != 64 || !strings.Contains(diagnostic, msg) {
			t.Fatalf("%s: %d %s", script, code, diagnostic)
		}
	}
}

func TestExternalProjectBeforeUpload(t *testing.T) {
	dir := t.TempDir()
	other := filepath.Join(dir, "owner")
	root := filepath.Join(dir, "caller")
	for _, folder := range []string{root, other} {
		if err := os.MkdirAll(filepath.Join(folder, ".mycelium"), 0755); err != nil {
			t.Fatal(err)
		}
		for file, data := range map[string]string{".mycelium/adapter.yaml": "project: " + filepath.Base(folder) + "\n", "task.py": "pass", ".gitignore": "inputs/\n"} {
			if err := os.WriteFile(filepath.Join(folder, file), []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
		}
		commitProject(t, folder)
	}
	linked := filepath.Join(dir, "linked")
	for _, args := range [][]string{{"-C", other, "worktree", "add", "--detach", linked}, {"clone", other, filepath.Join(root, "nested")}} {
		if out, err := exec.Command("git", args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %v", out, err)
		}
	}
	t.Chdir(root)
	if err := os.Mkdir("inputs", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(other, "task.py"), "inputs/helper.py"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("inputs/run.py", []byte("import helper"), 0600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/api/policy" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 400)
			return
		}
		send(w, contract.PolicyDocument{YAML: "version: 1\nprojects:\n  owner: {allowed_machines: [a]}\n  caller: {}\n"})
	}))
	defer srv.Close()
	for _, args := range [][]string{
		{"--", "python3", filepath.Join(other, "task.py")},
		{"--input", "copy=" + filepath.Join(linked, "task.py"), "--", "cat", "copy"},
		{"--input", "inputs/helper.py", "--", "cat", "inputs/helper.py"},
		{"--", "python3", "nested/task.py"},
		{"--", "python3", "inputs/run.py"},
	} {
		_, msg, code := runCLI(t, srv.URL, "", append([]string{"run"}, args...)...)
		if code != 64 || !strings.Contains(msg, "&& myce run --project owner") {
			t.Errorf("%v got %d %s", args, code, msg)
		}
	}
}

func TestProductionProjectStorage(t *testing.T) {
	const doc = "version: 1\nprojects:\n  owner: {}\n  extra: {stored_on: [a]}\n  queue: {stored_on: []}\n"
	for _, tc := range []struct {
		class, from, to string
		allow           bool
	}{
		{"production", "owner", "extra", false},
		{"production", "undeclared", "extra", false},
		{"experiment", "owner", "extra", true},
		{"production", "owner", "queue", true},
		{"production", "extra", "owner", true},
		{"experiment", "queue", "owner", false},
	} {
		err := checkProject(tc.to, []author.FileOwner{{Project: tc.from}}, doc, tc.class, func(author.FileOwner, bool) string { return "" })
		if (err == nil) != tc.allow {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestProjectRetryKeepsRunFlags(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll(".mycelium", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte("project: owner\n"), 0644); err != nil {
		t.Fatal(err)
	}
	commitProject(t, dir)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A query-bearing base URL leaves the API path in the query.
		policy := r.URL.Path == "/api/policy" || r.URL.Path == "/" && r.URL.Query().Get("access_token") == "fixture-access/api/policy"
		if !policy || r.Method != "GET" {
			t.Errorf("unexpected %s", r.URL.Path)
		}
		send(w, contract.PolicyDocument{YAML: "version: 1\nprojects:\n  owner: {stored_on: []}\n  other: {}\n"})
	}))
	defer srv.Close()
	args := []string{"run", "--lock", "none", "--project=other", "--output", "a", "--output=b", "--needs", "{host_memory_gb: 8}", "--preemptible", "--cpu", "2", "--name", "two words", "--", "echo", "--project", "literal", ":::", "first", "second"}
	_, msg, code := runCLI(t, srv.URL, "", args...)
	want := "myce run --project owner --lock none --output a '--output=b' --needs '{host_memory_gb: 8}' --preemptible --cpu 2 --name 'two words' -- echo --project literal ':::' first second"
	if code != 64 || !strings.Contains(msg, want) {
		t.Fatalf("exit %d, got %s", code, msg)
	}
	private := strings.Replace(srv.URL, "://", "://tester:fixture-password@", 1)
	privateQuery := srv.URL + "?access_token=fixture-access"
	for _, tc := range []struct {
		flags      []string
		wantRepair bool
	}{
		{[]string{"--queue", private, "--queue", srv.URL}, true},
		{[]string{"--queue=" + private}, false},
		{[]string{"--queue", privateQuery, "--queue", srv.URL}, true},
		{[]string{"--queue=" + privateQuery}, false},
	} {
		safe := append([]string{"run"}, tc.flags...)
		_, diagnostic, code := runCLI(t, srv.URL, "", append(safe, args[1:]...)...)
		if code != 64 || !strings.Contains(diagnostic, "would miss owner data rules") ||
			strings.Contains(diagnostic, "fixture-password") || strings.Contains(diagnostic, "fixture-access") {
			t.Fatalf("credential in project retry (exit %d): %s", code, diagnostic)
		}
		if got := strings.Contains(diagnostic, "Try myce run --project owner --queue "+shellWord(srv.URL)+" "); got != tc.wantRepair {
			t.Fatalf("unexpected project retry: %s", diagnostic)
		}
	}
}

func TestUnknownProjectRules(t *testing.T) {
	const doc = `version: 1
projects:
  known: {weight: 1, default_call_priority: normal, max_concurrent: 3, max_memory_share: 1, max_concurrent_experiments: 2}
  future: {new_data_rule: [a]}
  nested: {classes: {production: {new_rule: true}}}
`
	for _, tc := range []struct {
		from, to string
		block    bool
	}{
		{"future", "future", false},
		{"known", "other", false},
		{"future", "known", true},
		{"known", "future", true},
		{"nested", "known", true},
	} {
		err := checkProject(tc.to, []author.FileOwner{{Project: tc.to}, {Project: tc.from}}, doc, "experiment", nil)
		if tc.block && (err == nil || !strings.Contains(err.Error(), "older than the queue's rules") || !strings.Contains(err.Error(), "myce upgrade")) || !tc.block && err != nil {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestProjectRetryMovesLocalPaths(t *testing.T) {
	t.Chdir(t.TempDir())
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	owner := filepath.Join(root, "owner")
	if err := os.Mkdir(owner, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"make", "none", "--silent", "task.py", "data", "owner/requirements.txt"} {
		if err := os.WriteFile(name, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	retry := func(args ...string) string {
		t.Helper()
		f, _ := newFlags(stdio{}, "run")
		for _, key := range []string{"input", "reference", "lock", "out", "output"} {
			f.String(key, "", "")
		}
		if err := f.Parse(args); err != nil {
			t.Fatal(err)
		}
		return projectRetry(nil, f, args, root, author.FileOwner{Project: "owner", Root: owner}, true)
	}
	line := retry("--out", "new/results", "--lock=owner/requirements.txt", "--output", "data", "--input", "copy=data", "--reference", "answer=data", "--", "make", "--silent", "--file=data", "literal")
	for _, want := range []string{"cd " + owner, "--out " + root + "/new/results", "--lock=requirements.txt", "--output data", "copy=" + root + "/data", "answer=" + root + "/data", "-- make --silent '--file=" + root + "/data' literal"} {
		if !strings.Contains(line, want) {
			t.Errorf("missing %q in %s", want, line)
		}
	}
	if line := retry("--lock", "none", "--", "task.py"); !strings.Contains(line, "--lock none -- "+root+"/task.py") {
		t.Error(line)
	}
	if line := retry("--lock", "original.lock", "--", "make"); strings.Contains(line, "cd ") || !strings.Contains(line, "--project owner --lock original.lock -- make") {
		t.Error(line)
	}
	if line := retry("--", "./make"); !strings.Contains(line, "-- "+root+"/make") {
		t.Error(line)
	}
}

func TestRunNamesUnstagedChildrenOfTrackedOnlyFolders(t *testing.T) {
	t.Chdir(project(t))
	if err := os.MkdirAll("tests/unit", 0755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		".mycelium/adapter.yaml": "project: example\ntracked_only: true\n",
		"tests/.gitignore":       "ignored.py\n",
		"tests/unit/staged.py":   "staged",
	} {
		if err := os.WriteFile(name, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command("git", "add", "tests").CombinedOutput(); err != nil {
		t.Fatalf("git add: %s (%v)", out, err)
	}
	f, url := newFake(t)
	submit := func() (contract.Spec, string) {
		t.Helper()
		_, diagnostic, code := runCLI(t, url, "", "run", "--id-only", "--lock", "none", "--input", "tests/unit/supplied.py", "--", "echo", "tests", "tests/unit", "tests")
		var spec contract.Spec
		if code != 0 || json.Unmarshal([]byte(f.bodies["POST /api/jobs"]), &spec) != nil {
			t.Fatalf("submit exited %d: %s", code, diagnostic)
		}
		return spec, diagnostic
	}
	if err := os.WriteFile("tests/unit/supplied.py", []byte("explicit"), 0644); err != nil {
		t.Fatal(err)
	}
	before, _ := submit()
	for _, name := range []string{"tests/unit/new_test.py", "tests/unit/ignored.py", "elsewhere.py"} {
		if err := os.WriteFile(name, []byte("local"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	after, diagnostic := submit()
	if strings.Count(diagnostic, "tests/unit/new_test.py") != 1 || !strings.Contains(diagnostic, "git add") {
		t.Errorf("wanted one path-specific warning with git add advice, got %q", diagnostic)
	}
	_, warning, _ := strings.Cut(diagnostic, "note: tracked_only left out")
	warning, _, _ = strings.Cut(warning, "\n")
	for _, name := range []string{"tests/unit/staged.py", "tests/unit/supplied.py", "tests/unit/ignored.py", "elsewhere.py"} {
		if strings.Contains(warning, name) {
			t.Errorf("unexpected warning about %s: %q", name, diagnostic)
		}
	}
	if before.SubmissionKey != after.SubmissionKey || contract.SubmissionFingerprint(before) != contract.SubmissionFingerprint(after) {
		t.Fatal("omitted files changed the submission key or fingerprint")
	}
}
