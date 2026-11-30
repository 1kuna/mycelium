package myce

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCheckpointOwnersUseCommittedJobCustody(t *testing.T) {
	q, clock := fixture(t)
	newJob := func() *Job {
		s := spec("experiment")
		s.Project = "sample"
		return submit(t, q, s)
	}
	legacy, mirroring, purged, fileOnly, unstarted := newJob(), newJob(), newJob(), newJob(), newJob()
	ended := clock.Now().Add(-DefaultCheckpointExpiryGrace - time.Minute)
	settledAt := clock.Now().Add(-time.Hour)
	legacyFolder := legacy.ID
	mirrorFolder := checkpointShard(mirroring.ID) + "/" + mirroring.ID
	settle := func(id, folder string, end *time.Time) *Job {
		j := q.touchJob(id)
		j.Checkpoint = filepath.Join(q.root, folder)
		j.State, j.Attempt, j.ReleaseConfirmed, j.FinishedAt = "succeeded", 1, true, end
		return j
	}
	if err := q.update(func() error {
		settle(legacy.ID, legacyFolder, &settledAt)
		m := settle(mirroring.ID, mirrorFolder, &ended)
		m.FileTransport, m.Spec.CheckpointPolicy = true, "local_files"
		m.CheckpointMirrors = map[string]*CheckpointMirror{"1-1": {
			Prefix: mirrorFolder + "/local-first/1", Delivery: &OutputDelivery{State: "pending"},
		}}
		j := settle(purged.ID, purged.ID, &ended)
		at := clock.Now()
		j.CheckpointExpired = &at
		settle(fileOnly.ID, fileOnly.ID, &ended).FileTransport = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	const route = "/api/files/checkpoint-owners"
	handler := API{Queue: q, Token: "fixture-only"}.Handler()
	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, route, nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated owners status = %d", unauthorized.Code)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := Client{URL: server.URL, Token: "fixture-only"}
	var owners CheckpointOwners
	if err := c.Call(context.Background(), http.MethodGet, route, nil, &owners); err != nil {
		t.Fatal(err)
	}
	j := owners.Jobs[legacyFolder]
	if j.JobID != legacy.ID || j.Project != "sample" || j.Retention != "settled_grace" ||
		j.EligibleAt == nil || !j.EligibleAt.Equal(settledAt.Add(DefaultCheckpointExpiryGrace)) {
		t.Fatalf("legacy ownership = %+v", j)
	}
	m := owners.Jobs[mirrorFolder]
	if m.JobID != mirroring.ID || m.Retention != "protected_until_settled" || m.EligibleAt != nil {
		t.Fatalf("mirror ownership = %+v", m)
	}
	purge := owners.Jobs[checkpointPurgeDirectory+"/"+purged.ID]
	if purge.JobID != purged.ID || purge.Retention != "storage_ops_purge" {
		t.Fatalf("purge ownership = %+v", purge)
	}
	if len(owners.Jobs) != 3 || owners.Jobs[purged.ID].JobID != "" || owners.Jobs[fileOnly.ID].JobID != "" || owners.Jobs[unstarted.ID].JobID != "" {
		t.Fatalf("unexpected ownership claims: %+v", owners.Jobs)
	}
}

func TestCheckpointControlFileDoesNotHideStrayPayload(t *testing.T) {
	alias := deliveryAliases + "/" + strings.Repeat("a", 64)
	for _, entry := range []struct {
		name string
		size uint64
		want bool
	}{
		{checkpointShardMarker, 3, true},
		{checkpointShardMarker, 100, false},
		{alias, 0, true},
		{alias, 1, false},
		{deliveryAliases + "/payload", 0, false},
		{".myce-probe-fixture-worker", 1, true},
		{".myce-probe-fixture-worker", 1024, false},
		{".myce-probe-fixture-worker/data", 0, false},
		{".myce-install-probe-fixture-install.renamed", 0, true},
	} {
		if got := CheckpointControlFile(entry.name, entry.size); got != entry.want {
			t.Errorf("control file %q (%d bytes) = %t, want %t", entry.name, entry.size, got, entry.want)
		}
	}
}
