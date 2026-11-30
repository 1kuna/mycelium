package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestCheckpointReportAccountsForJobProjectAndStrayWrites(t *testing.T) {
	now := time.Unix(200000, 0).UTC()
	uid := uint32(1002)
	owners := myce.CheckpointOwners{AsOf: now, GraceSeconds: 259200, Jobs: map[string]myce.CheckpointOwner{
		"ab/abc": {JobID: "abc", Project: "sample", Retention: "protected_until_settled"},
		"def":    {JobID: "def", Project: "other", Retention: "settled_grace"},
	}}
	areas := []checkpointArea{{Project: "sample", Retention: "24h", StorageUID: &uid}}
	inventory := strings.Join([]string{
		"f\x00ab/abc/local-first/1/abc/1/generation.json\x0010\x00100000.1\x001001\x00",
		"f\x00def/attempt-1/progress.json\x0020\x00100000.0\x001001\x00",
		"f\x00projects/sample/past\x0030\x00100000.0\x001002\x00",
		"f\x00projects/sample/current\x0040\x00199999.0\x001002\x00",
		"f\x00projects/sample-other/media\x0050\x00199999.0\x001002\x00",
		"f\x00ab/unknown/deep/file\x0060\x00199999.0\x001003\x00",
		"f\x00.myce-checkpoint-shards-v1\x003\x00199999.0\x001001\x00",
		"l\x00new link\nwith newline\x007\x00199999.0\x001002\x00",
		"f\x00.myce-expired-checkpoints/no-record/file\x001\x00199999.0\x001001\x00",
		"end\x00",
	}, "")
	report, err := buildCheckpointReport(strings.NewReader(inventory), owners, areas, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.JobBytes != 30 || report.ProjectBytes != 70 || report.ControlBytes != 3 || report.UnownedBytes != 118 || report.TotalBytes != 221 {
		t.Fatalf("checkpoint accounting = %+v", report)
	}
	if a := report.Areas["projects/sample"]; a == nil || a.Bytes != 70 || a.PastRetentionBytes != 30 {
		t.Fatalf("project retention = %+v", a)
	}
	if j := report.Jobs["ab/abc"]; j.Project != "sample" || j.JobID != "abc" || j.Bytes != 10 {
		t.Fatalf("mirror ownership = %+v", j)
	}
	if len(report.Unowned) != 4 {
		t.Fatalf("stray writes = %+v", report.Unowned)
	}
	if stray := report.Unowned[0]; stray.Path != "projects/sample-other/media" || stray.StorageUID != uid || stray.UIDProject != "sample" {
		t.Fatalf("new out-of-area write attribution = %+v", stray)
	}
	if stray := report.Unowned[1]; stray.Path != "ab/unknown/deep/file" || stray.StorageUID != 1003 || stray.UIDProject != "" {
		t.Fatalf("unmapped principal = %+v", stray)
	}
	if stray := report.Unowned[2]; stray.Path != "new link\nwith newline" || stray.Bytes != 7 {
		t.Fatalf("symlink inventory entry = %+v", stray)
	}
}

func TestCheckpointReportRejectsIncompleteInventoryAndAmbiguousAreas(t *testing.T) {
	now := time.Unix(200000, 0).UTC()
	owners := myce.CheckpointOwners{AsOf: now, GraceSeconds: 259200, Jobs: map[string]myce.CheckpointOwner{}}
	valid := []checkpointArea{{Project: "sample", Retention: "24h"}}
	for _, input := range []string{
		"",
		"f\x00file\x001\x001\x001\x00",
		"end\x00trailing",
		"f\x00../outside\x001\x001\x001\x00end\x00",
	} {
		if _, err := buildCheckpointReport(strings.NewReader(input), owners, valid, now); err == nil {
			t.Errorf("accepted invalid inventory %q", input)
		}
	}
	uid := uint32(1002)
	for _, areas := range [][]checkpointArea{
		nil,
		{{Project: "../somewhere", Retention: "24h"}},
		{{Project: "sample", Retention: "0h"}},
		{{Project: "sample", Retention: "24h"}, {Project: "SAMPLE", Retention: "48h"}},
		{{Project: "sample", Retention: "24h", StorageUID: &uid}, {Project: "other", Retention: "48h", StorageUID: &uid}},
	} {
		if _, err := buildCheckpointReport(strings.NewReader("end\x00"), owners, areas, now); err == nil {
			t.Errorf("accepted invalid areas %+v", areas)
		}
	}
}

func TestCheckpointReportCommandReadsOnlyAccountingArtifacts(t *testing.T) {
	dir := t.TempDir()
	owners := myce.CheckpointOwners{AsOf: time.Unix(200000, 0).UTC(), GraceSeconds: 259200, Jobs: map[string]myce.CheckpointOwner{}}
	data, err := json.Marshal(owners)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	var stdout bytes.Buffer
	err = checkpointReportCommand([]string{
		"--owners", write("owners.json", data),
		"--areas", write("areas.json", []byte("[]")),
		"--inventory", write("inventory", []byte("f\x00stray/amiss\x005\x001\x001002\x00end\x00")),
	}, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	var report checkpointReport
	if err = json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.TotalBytes != 5 || report.UnownedBytes != 5 || len(report.Unowned) != 1 {
		t.Fatalf("command output = %s", stdout.String())
	}
}
