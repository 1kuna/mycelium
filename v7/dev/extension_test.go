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

// r6.77's extension surface on the real queue, API and workers: a folder is
// added, a job naming the exact digest submits and runs (the cutover
// regression: imported digests were not found), and `myce extension check`
// runs its check as a queue job pinned to one host and device and passes.
//
// The check refuses to start without its job identity, as customer
// extensions do (#2909): the first job's own pre-job check and the explicit
// check each run it with MYCE_JOB_ID and MYCE_ATTEMPT and without MYCE_TOKEN.
func TestDevExtensionAddCheckAndSubmitByDigest(t *testing.T) {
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
		"check.sh": `[ -n "${MYCE_JOB_ID:-}" ] && [ -n "${MYCE_ATTEMPT:-}" ] && [ -z "${MYCE_TOKEN:-}" ] || { echo native_stage_identity_invalid >&2; exit 1; }
[ "$MYCE_CHECK_WORK" = extension:fixture ] && [ "$MYCE_WORK" = extension:fixture ] && [ "$MYCE_EXTENSION_NAME" = fixture ] || { echo check_environment_invalid >&2; exit 1; }
echo "$MYCE_JOB_ID" >> "` + filepath.Join(dir, "checks.log") + `"
cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"` + "\n", "run.sh": "true\n", "in.txt": "same\n", "out.txt": "same\n",
	}
	for n, b := range files {
		os.WriteFile(filepath.Join("fixture", n), []byte(b), 0o600)
	}
	script := `set -e
d=$(myce extension add fixture | cut -d' ' -f3)
printf 'name: by-digest\nproject: p\nextension: fixture@1\nextension_digest: %s\nneeds: {platform: fake}\n' "$d" > job.yaml
id=$(myce submit job.yaml)
myce wait "$id" >/dev/null && echo submitted-by-digest-ok && echo "$id" > job.id
myce extension check --gpu fake --device 0 --host fake-1 --digest "$d" fixture@1`
	var out, errOut bytes.Buffer
	// Before #2909 the first job's check refused to start and the job never
	// ended: bound the session so that is a failure, not a hang.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	code := Session(ctx, []string{"--", "sh", "-c", script}, strings.NewReader(""), &out, &errOut)
	for _, want := range []string{"fixture@1 fake extension:fixture: qualified \ncheck ID ", "PASS check fixture@1\n", "submitted-by-digest-ok\n"} {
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
