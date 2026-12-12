package shared

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestProvisionSealedMembers(t *testing.T) {
	clock := contract.NewFakeClock(time.Unix(1000, 0))
	source := filepath.Join(t.TempDir(), "source.db")
	start := func() (*store.DB, *store.Journal) {
		t.Helper()
		d, err := store.Open(source, clock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		j, err := d.StartJournal()
		if err != nil {
			t.Fatal(err)
		}
		return d, j
	}
	d, j := start()
	const inventory = "private inventory: generation one"
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	backup := func() memberfs.Paths {
		t.Helper()
		paths := logPaths(filepath.Join(t.TempDir(), "raft.db"))
		if _, err := j.BackupSeed(t.Context(), paths); err != nil {
			t.Fatal(err)
		}
		return paths
	}
	candidate := backup()
	reject := func(why string, cause, err error) {
		t.Helper()
		var hold *memberfs.BootstrapHold
		if !errors.Is(err, cause) || !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonCustodyUnconfirmed ||
			!strings.Contains(hold.Hold.Next, "fresh member ID") {
			t.Fatalf("%s: missing provisioning hold: %v", why, err)
		}
		if _, err := os.Lstat(candidate.Log); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: published a log: %v", why, err)
		}
		if _, err := store.SeedPin(candidate.Queue); err != nil {
			t.Fatalf("%s: consumed a seed: %v", why, err)
		}
	}
	provision := func(member uint64, group pb.ConfState, observed string) (store.ReplicaID, error) {
		return Provision(j, candidate, "group", member, group, strings.NewReader(observed))
	}
	_, err := provision(1, conf, inventory)
	reject("unsealed source", store.ErrManifest, err)
	if err := Seal(j, "group", conf, strings.NewReader(inventory)); err != nil {
		t.Fatal(err)
	}
	reject("replacement seal", store.ErrManifest, Seal(j, "group", conf, strings.NewReader("other")))
	_, err = provision(1, conf, "private inventory: generation two")
	reject("changed inventory", store.ErrManifest, err)
	_, err = provision(1, pb.ConfState{Voters: []uint64{1, 2, 4}}, inventory)
	reject("changed voters", store.ErrManifest, err)
	first, err := provision(1, conf, inventory)
	if err != nil {
		t.Fatal(err)
	}
	// The source ledger outlives the coordinator and its journal.
	// Replaying the seal cannot reissue an earlier member.
	if err := j.StopJournal(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, j = start()
	if err := Seal(j, "group", conf, strings.NewReader(inventory)); err != nil {
		t.Fatal(err)
	}
	candidate = backup()
	_, err = provision(1, conf, inventory)
	reject("spent member after restart", store.ErrMemberSpent, err)
	second, err := provision(2, conf, inventory)
	if err != nil {
		t.Fatalf("refusal spent the fresh pin: %v", err)
	}
	if first.Generation == "" || second.Generation == "" || first.Generation == second.Generation || first.Manifest != second.Manifest {
		t.Fatalf("invalid issued generations: %q %q", first.Generation, second.Generation)
	}
	if _, err := d.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, "changed", true) }); err != nil {
		t.Fatal(err)
	}
	rejectSeal := Seal(j, "group", conf, strings.NewReader(inventory))
	if !errors.Is(rejectSeal, store.ErrManifest) {
		t.Fatalf("resealed a changed source: %v", rejectSeal)
	}
}
