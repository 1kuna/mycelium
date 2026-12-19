//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// A new variant entry must be checkable before its first submission. Advice
// should neither register the extension nor leave behind a submission receipt.
func TestDevVariantEntryAdvice(t *testing.T) {
	extensionFixture(t, "exit 1")
	if err := os.Mkdir(".mycelium", 0o700); err != nil {
		t.Fatal(err)
	}
	adapter := `project: p
entries:
  fixture:
    source: {directory: fixture}
    variants:
      - target: {os: ` + runtime.GOOS + `, arch: ` + runtime.GOARCH + `, platform: fake}
        environments: {tools: {build: [sh, -c, 'mkdir -p {root}/bin']}}
        execution: {main: {command: [sh, '{extension}/run.sh'], environment: tools}}
        checks: {qualification: [sh, '{extension}/check.sh']}
        baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(adapter), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	script := `set -e
myce portability --entry fixture
myce portability --all --summary
myce spec check --resolve --entry fixture
mv .mycelium/adapter.yaml custom.yaml
myce spec check --resolve custom.yaml
myce extension list > registry.json`
	if code := Session(t.Context(), []string{"--", "sh", "-c", script}, strings.NewReader(""), &out, &errOut); code != 0 ||
		!strings.Contains(out.String(), "fake:0 unchecked") || !strings.Contains(out.String(), "synthetic inputs") || !strings.Contains(out.String(), "checks on first use") || !strings.Contains(out.String(), `"eligible": true`) {
		t.Fatalf("advice exit %d, stdout %s, stderr %s", code, out.String(), errOut.String())
	}
	if b, err := os.ReadFile("registry.json"); err != nil || strings.Contains(string(b), "fixture") {
		t.Fatalf("registry after advice: %s, %v", b, err)
	}
	if _, err := os.Stat(".mycelium/receipts"); !os.IsNotExist(err) {
		t.Fatalf("advice created receipt storage: %v", err)
	}
}

// r6.77's extension surface on the real queue, API and workers: a folder is
// added, a job naming the exact digest submits and runs (the cutover
// regression: imported digests were not found), and `myce extension check`
// runs its check as a queue job pinned to one host and device and passes.
//
// The check refuses to start without its job identity, as customer
// extensions do (#2909): the first job's own pre-job check and the explicit
// check each run it with MYCE_JOB_ID and MYCE_ATTEMPT and without MYCE_TOKEN.
func TestDevExtensionAddCheckAndSubmitByDigest(t *testing.T) {
	dir := extensionFixture(t, `[ -n "${MYCE_JOB_ID:-}" ] && [ -n "${MYCE_ATTEMPT:-}" ] && [ -z "${MYCE_TOKEN:-}" ] || { echo native_stage_identity_invalid >&2; exit 1; }
[ "$MYCE_CHECK_WORK" = extension:fixture ] && [ "$MYCE_WORK" = extension:fixture ] && [ "$MYCE_EXTENSION_NAME" = fixture ] || { echo check_environment_invalid >&2; exit 1; }
cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
	script := `set -e
myce extension check --static fixture
d=$(myce extension add fixture | cut -d' ' -f3)
myce extension list | grep -Fq "$d"
printf 'name: by-digest\nproject: p\nextension: fixture@1\nextension_digest: %s\nneeds: {platform: fake}\n' "$d" > job.yaml
id=$(myce submit job.yaml)
myce wait "$id" >/dev/null && echo submitted-by-digest-ok && echo "$id" > job.id
myce host off fake-1 fake:0 --reason qualification
printf 'version: 1\nextension_device_holds:\n  - {machine: fake-1, identity: fake-0, digest: %s, qualification_only: true}\n' "$d" > policy.yaml
myce policy set policy.yaml --if-revision 0
myce host on fake-1 fake:0
if myce extension check --gpu fake --device 0 --host fake-1 --digest "$d" fixture@1; then exit 1; fi
reserved() { myce extension check --reserve --key new-window --gpu fake --device 0 --host fake-1 --digest "$d" fixture@1; }
reserved
if reserved; then exit 1; fi`
	var out, errOut bytes.Buffer
	// Before #2909 the first job's check refused to start and the job never
	// ended: bound the session so that is a failure, not a hang.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	code := Session(ctx, []string{"--", "sh", "-c", script}, strings.NewReader(""), &out, &errOut)
	for _, want := range []string{"PASS static fixture@1", "fixture@1 fake extension:fixture: qualified \ncheck ID ", "PASS check fixture@1\n", "submitted-by-digest-ok\n"} {
		if code != 0 || !strings.Contains(out.String(), want) {
			t.Fatalf("exit %d, missing %q\nstdout %s\nstderr %s", code, want, out.String(), errOut.String())
		}
	}
	log, _ := os.ReadFile(filepath.Join(dir, "checks.log"))
	job, _ := os.ReadFile(filepath.Join(dir, "job.id"))
	ran := strings.Fields(string(log))
	if len(ran) != 2 || ran[0] != strings.TrimSpace(string(job)) || ran[1] == ran[0] {
		t.Fatalf("checks ran for jobs %q, want the first job's pre-job check (%s) and then the check job's", ran, job)
	}
}

// A check that genuinely fails (a wrong baseline, a broken driver) is
// decided once per route (#2913): each machine runs it once, the route is
// unqualified, and the job waits naming the failed check instead of being
// regranted at once without end (1,543 attempts in 60 s before the fix). An
// explicit `myce extension check` still runs it again.
func TestDevExtensionFailedCheckDecidedOncePerRoute(t *testing.T) {
	dir := extensionFixture(t, "exit 1")
	// Exercise both attempt-only storage and a retaining peer.
	script := `set -e
myce host off fake-1 --reason fixture
myce host profile fake-1 --shared=true --interactive-reserve-gb 1
myce host on fake-1
d=$(myce extension add fixture | cut -d' ' -f3)
printf 'name: by-digest\nproject: p\nextension: fixture@1\nextension_digest: %s\nneeds: {platform: fake}\n' "$d" > job.yaml
id=$(myce submit job.yaml)
until myce status "$id" > status.log && grep -q 'cant_run_anywhere' status.log; do
  if [ -f checks.log ] && [ "$(wc -l < checks.log)" -gt 2 ]; then echo repeated-qualification; exit 1; fi
  sleep 0.25
done
cat status.log
wc -l < checks.log > held.count
myce extension check --gpu fake --device 0 --host fake-1 --digest "$d" fixture@1 || true`
	var out, errOut bytes.Buffer
	// Let the session deadline bound the wait across both workers and the
	// explicit recheck. Each worker must report its check through the queue.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	code := Session(ctx, []string{"--", "sh", "-c", script}, strings.NewReader(""), &out, &errOut)
	want := "the qualification check of extension fixture@1 failed on " + runtime.GOOS + "/" + runtime.GOARCH + "/fake/1"
	if code != 0 || !strings.Contains(out.String(), want) {
		status, _ := os.ReadFile(filepath.Join(dir, "status.log"))
		t.Fatalf("exit %d, missing %q\nstdout %s\nstderr %s\nlatest status %s", code, want, out.String(), errOut.String(), status)
	}
	held, _ := os.ReadFile(filepath.Join(dir, "held.count"))
	all, _ := os.ReadFile(filepath.Join(dir, "checks.log"))
	if strings.TrimSpace(string(held)) != "2" || len(strings.Fields(string(all))) != 3 {
		t.Fatalf("checks ran %s times before the hold and %d in all, want once per fake worker and once more for the explicit check",
			strings.TrimSpace(string(held)), len(strings.Fields(string(all))))
	}
}

// extensionFixture puts myce on PATH as this dev binary and writes the
// fixture extension, whose check runs check after logging $MYCE_JOB_ID to
// checks.log. It returns the test's working folder.
func extensionFixture(t *testing.T, check string) string {
	exe, _ := os.Executable()
	bin := t.TempDir()
	os.Symlink(exe, filepath.Join(bin, "myce"))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("V7DEV_AS_MYCE", "1")
	dir := t.TempDir()
	t.Chdir(dir)
	os.Mkdir("fixture", 0o700)
	files := map[string]string{
		"extension.yaml": "name: fixture\nversion: \"1\"\npurpose: test\nvariants:\n  - target: {os: " + runtime.GOOS + ", arch: " + runtime.GOARCH + ", platform: fake}\n" +
			"    environments: {tools: {build: [sh, -c, 'mkdir -p {root}/bin']}}\n    needs: {memory_gb: 0}\n" +
			"    execution: {main: {command: [sh, '{extension}/run.sh'], environment: tools}}\n    check: [sh, '{extension}/check.sh']\n" +
			"    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}\n",
		"check.sh": `echo "${MYCE_JOB_ID:-none}" >> "` + filepath.Join(dir, "checks.log") + `"
` + check + "\n", "run.sh": "true\n", "in.txt": "same\n", "out.txt": "same\n",
	}
	for n, b := range files {
		os.WriteFile(filepath.Join("fixture", n), []byte(b), 0o600)
	}
	return dir
}
