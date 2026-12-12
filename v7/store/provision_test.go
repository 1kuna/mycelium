package store

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/internal/memberfs"
)

func TestProvisionFailedPublication(t *testing.T) {
	j, path := replicaSeed(t)
	manifest := Manifest{Cluster: "group", Membership: []byte("membership"), Inventory: strings.NewReader("inventory")}
	if err := j.Seal(manifest); err != nil {
		t.Fatal(err)
	}
	manifest.Inventory = strings.NewReader("inventory")
	_, err := j.ProvisionReplica(seedPaths(path), 1, manifest, func(_ *os.Root, _ ReplicaID, bind func() error) error {
		if err := bind(); err != nil {
			return err
		}
		return os.ErrExist
	})
	var hold *memberfs.BootstrapHold
	if !errors.Is(err, ErrMemberSpent) || !errors.Is(err, os.ErrExist) || !errors.As(err, &hold) ||
		!strings.Contains(hold.Hold.Next, "Recover the original member") {
		t.Fatalf("missing post-commit recovery hold: %v", err)
	}
}

func TestSealConcurrentWrite(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	done := make(chan error, 1)
	go func() {
		done <- j.Seal(Manifest{Cluster: "group", Membership: []byte("membership"), Inventory: r})
	}()
	// The write finishes as soon as the seal starts reading inventory.
	// Leave the pipe open until a source transaction commits.
	if _, err := io.WriteString(w, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "key", 1) }); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if err := <-done; !errors.Is(err, ErrManifest) {
		t.Fatalf("sealed across a source write: %v", err)
	}
	if err := j.Seal(Manifest{Cluster: "group", Membership: []byte("membership"), Inventory: strings.NewReader("second")}); err != nil {
		t.Fatalf("interrupted read consumed a seal: %v", err)
	}
}

func TestProvisionQueueSeal(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "key", 1) }); err != nil {
		t.Fatal(err)
	}
	j := startJournal(t, d)
	manifest := func() Manifest {
		return Manifest{Cluster: "group", Membership: []byte("membership"), Inventory: strings.NewReader("inventory")}
	}
	if err := j.Seal(manifest()); err != nil {
		t.Fatal(err)
	}
	// A matching source and candidate at the right sequence are not
	// sufficient. Both can contain the same post-seal damage.
	if _, err := d.w.Exec("UPDATE settings SET data=x'32' WHERE id='key'"); err != nil {
		t.Fatal(err)
	}
	pin, path := backupSeed(t, j)
	if _, err := j.ProvisionReplica(seedPaths(path), 1, manifest(), bindOnly); !errors.Is(err, ErrManifest) {
		t.Fatalf("provisioned a different queue at the sealed sequence: %v", err)
	}
	if err := j.AdvanceSeed(pin, d.Seq()); err != nil {
		t.Fatalf("rejected candidate lost its pin: %v", err)
	}
}
