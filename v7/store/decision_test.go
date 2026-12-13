package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDecisionCodec(t *testing.T) {
	now := time.Unix(1000, 123)
	standalone := batchDB(t, filepath.Join(t.TempDir(), "ordinary.db"), now)
	journal, path := replicaSeed(t)
	if err := journal.BindReplica(path, replicaID()); err != nil {
		t.Fatal(err)
	}
	peer, _, err := OpenReplica(path, replicaID(), contract.NewFakeClock(now))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	blob := bytes.Repeat([]byte{0, 255, 83, 107, 0, 19, 55}, 1025)
	write := func(tx *Tx) error {
		if err := tx.Put(Settings, "bundle", map[string][]byte{"a": blob, "b": blob}); err != nil {
			return err
		}
		return tx.Put(Settings, "text", []string{"AB==", "ab=c", "hello", "null", "a\"b", "AA==", "Zg=="})
	}
	op := Operation{ID: "register"}
	prepare := func(tx *Tx) ([]byte, error) { return blob, write(tx) }
	data, _, err := peer.PrepareDecision(op, prepare, contract.MaxRequestBody)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, blob) != 1 || bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString(blob))) {
		t.Fatal("decision failed to share binary content with the receipt")
	}
	if _, _, err := peer.PrepareDecision(op, prepare, len(data)-1); !errors.Is(err, ErrDecisionTooLarge) {
		t.Fatalf("missing typed refusal one byte over budget: %v", err)
	}
	// A stale or missing digest must fail before any row or position changes,
	// even if the envelope checksum was recomputed over damaged bytes.
	bad := bytes.Clone(data)
	bad[bytes.Index(bad, blob)] ^= 1
	sum := sha256.Sum256(bad[sha256.Size:])
	copy(bad, sum[:])
	if _, err := peer.ApplyEntry(Position{2, 2}, bad); err == nil || peer.Seq() != 0 {
		t.Fatalf("accepted unresolved content digest: %v", err)
	}
	r, err := peer.ApplyEntry(Position{2, 2}, data)
	if err != nil || !bytes.Equal(r.Outcome, blob) {
		t.Fatalf("lost binary outcome: %v", err)
	}
	if _, err := standalone.Write(write); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{Settings, "changes", "meta"} {
		if !reflect.DeepEqual(tableRows(t, standalone, table), tableRows(t, peer, table)) {
			t.Fatalf("%s differed from standalone SQLite bytes", table)
		}
	}
}
