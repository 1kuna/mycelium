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
		action := "Verify the source seal"
		if cause == store.ErrMemberSpent {
			action = "Recover the original member"
		}
		if !errors.Is(err, cause) || !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonCustodyUnconfirmed ||
			!strings.Contains(hold.Hold.Next, action) {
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

func TestProvisionDestination(t *testing.T) {
	d, err := store.Open(filepath.Join(t.TempDir(), "source.db"), contract.NewFakeClock(time.Unix(1000, 0)))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	j, err := d.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	const inventory = "private inventory"
	if err := Seal(j, "group", conf, strings.NewReader(inventory)); err != nil {
		t.Fatal(err)
	}
	paths := logPaths(filepath.Join(t.TempDir(), "raft.db"))
	pin, err := j.BackupSeed(t.Context(), paths)
	if err != nil {
		t.Fatal(err)
	}
	provision := func(member uint64) (store.ReplicaID, error) {
		return Provision(j, paths, "group", member, conf, strings.NewReader(inventory))
	}
	reject := func(err, cause error, action string) {
		t.Helper()
		var hold *memberfs.BootstrapHold
		if (cause != nil && !errors.Is(err, cause)) || !errors.As(err, &hold) ||
			hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Next, action) {
			t.Fatalf("missing %q hold: %v", action, err)
		}
		if got, err := store.SeedPin(paths.Queue); err != nil || got != pin {
			t.Fatalf("refusal changed seed pin: %q %v", got, err)
		}
		if err := j.AdvanceSeed(pin, d.Seq()); err != nil {
			t.Fatalf("refusal spent source pin: %v", err)
		}
	}
	for _, member := range []uint64{0, 4} {
		_, err := provision(member)
		reject(err, ErrInvalidBootstrap, "sealed membership")
	}
	if err := os.WriteFile(paths.Log, []byte("prior log"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = provision(1)
	reject(err, os.ErrExist, "same member ID")
	if data, err := os.ReadFile(paths.Log); err != nil || string(data) != "prior log" {
		t.Fatalf("occupied log changed: %q %v", data, err)
	}
	if _, err := os.Lstat(paths.Log + ".witness"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged before checking occupied destination: %v", err)
	}
	if err := os.Rename(paths.Log, paths.Log+".quarantine"); err != nil {
		t.Fatal(err)
	}
	// A second owner may be staging this exact destination even while
	// the final name is absent.
	root, err := os.OpenRoot(filepath.Dir(paths.Log))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := withBootstrapLock(root, filepath.Base(paths.Log), (*os.File).Sync, func(logStage) error {
		_, err := provision(1)
		reject(err, nil, "active bootstrap")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	id, err := provision(1)
	if err != nil || id.Member != 1 {
		t.Fatalf("refusal spent sealed voter ID: %v", err)
	}
	_, err = provision(1)
	var hold *memberfs.BootstrapHold
	if !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonCustodyUnconfirmed ||
		!strings.Contains(hold.Hold.Detail, "already provisioned for member 1") ||
		!strings.Contains(hold.Hold.Next, "continue with the next member") {
		t.Fatalf("missing same-path recovery hold: %v", err)
	}
	paths.Queue = filepath.Join(t.TempDir(), "new.db")
	pin, err = j.BackupSeed(t.Context(), paths)
	if err != nil {
		t.Fatal(err)
	}
	_, err = provision(1)
	reject(err, store.ErrMemberSpent, "Recover the original member")
	if !errors.Is(err, os.ErrExist) || strings.Contains(err.Error(), "Retry the same member ID") {
		t.Fatalf("unsafe occupied-log recovery: %v", err)
	}
}

func TestProvisionRechecksAfterStaging(t *testing.T) {
	paths := logPaths(filepath.Join(t.TempDir(), "raft.db"))
	roots, err := paths.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer roots.Close()
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	bound := false
	err = withBootstrapLock(roots.Log, filepath.Base(paths.Log), (*os.File).Sync, func(stage logStage) error {
		return stage.publish(testReplicaID(1), conf, func(f *os.File) error {
			if err := f.Sync(); err != nil {
				return err
			}
			return roots.Log.WriteFile(stage.name, []byte("late log"), 0600)
		}, memberfs.MarkAttempt, func() error {
			bound = true
			return nil
		})
	})
	if !errors.Is(err, os.ErrExist) || bound {
		t.Fatalf("spent identity before final destination check: bound=%v err=%v", bound, err)
	}
}
