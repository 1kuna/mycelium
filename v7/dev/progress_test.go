//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/contract/pinned"
)

// A running job's own progress file (MYCE_PROGRESS_FILE) reaches its job
// reply as r6.77's application_progress, on the real queue, API, worker and
// runner, and the reply still satisfies the published job reply schema.
func TestDevJobReplyCarriesApplicationProgress(t *testing.T) {
	exe, _ := os.Executable()
	bin := t.TempDir()
	os.Symlink(exe, filepath.Join(bin, "myce"))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("V7DEV_AS_MYCE", "1")
	dir := t.TempDir()
	t.Chdir(dir)
	job := `printf '{"completed": 3, "total": 4, "unit": "records", "stage_index": 1, "stage_count": 2}' > "$MYCE_PROGRESS_FILE.tmp"
mv "$MYCE_PROGRESS_FILE.tmp" "$MYCE_PROGRESS_FILE"
sleep 60`
	os.WriteFile("job.sh", []byte(job), 0o600)
	script := `set -e
id=$(myce run --detach --project example -- sh -c "$(cat job.sh)")
for i in $(seq 1 150); do
	curl -sf -H "Authorization: Bearer $MYCE_TOKEN" "$MYCE_QUEUE/api/jobs/$id" > reply.json
	grep -q application_progress reply.json && break
	sleep 0.2
done
myce cancel --wait "$id" --project example >/dev/null`
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var out, errOut bytes.Buffer
	if code := Session(ctx, []string{"--", "sh", "-c", script}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, out.String(), errOut.String())
	}
	body, _ := os.ReadFile(filepath.Join(dir, "reply.json"))
	if err := pinned.Check(pinned.Job, body); err != nil {
		t.Errorf("reply does not satisfy the published job reply schema: %v", err)
	}
	var j contract.Job
	if err := json.Unmarshal(body, &j); err != nil {
		t.Fatal(err)
	}
	p := j.ApplicationProgress
	if p == nil {
		t.Fatalf("no application_progress in %s", body)
	}
	if p.Completed != 3 || p.Total != 4 || p.Unit != "records" || p.StageIndex == nil || *p.StageIndex != 1 || p.StageCount == nil || *p.StageCount != 2 ||
		p.Attempt != j.Attempt || p.Machine != j.Machine || p.Session != j.Session || p.UpdatedAt.IsZero() || p.ReceivedAt.IsZero() {
		t.Fatalf("application_progress %+v, want 3 of 4 records in stage 1 of 2 for attempt %d on %s", p, j.Attempt, j.Machine)
	}
}
