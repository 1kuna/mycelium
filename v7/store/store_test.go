package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLegacyFileNameClearsCheckpointEvidence(t *testing.T) {
	at := time.Unix(1000, 0).UTC()
	d, err := Open(filepath.Join(t.TempDir(), "q.db"), contract.NewFakeClock(at))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ref := contract.FileRef{SHA256: "save", SizeBytes: 1}
	owners := map[string]int{"project:p": 1}
	file := contract.OwnedFile{FileRef: ref, For: owners}
	write := func(fn func(*Tx) error) {
		t.Helper()
		if _, err := d.Write(fn); err != nil {
			t.Fatal(err)
		}
	}
	write(func(tx *Tx) error { return tx.SeeUpload(at, contract.OwnedFile{FileRef: ref}) })
	for range 2 {
		write(func(tx *Tx) error { return tx.SeeCheckpoint(at, "job", file) })
	}
	write(func(tx *Tx) error { return tx.ReplaceCheckpoint(at, "job", owners, []contract.FileRef{ref}) })
	read := func() File {
		t.Helper()
		var row File
		if err := d.Read(func(tx *Tx) error {
			ok, err := tx.Get(Files, ref.SHA256, &row)
			if err == nil && !ok {
				t.Fatal("file row disappeared")
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return row
	}
	retired := read()
	if retired.SaveReplaced != at.UnixNano() || retired.SaveReplacement == 0 {
		t.Fatalf("same-tick checkpoint names lost eligibility: %+v", retired)
	}
	write(func(tx *Tx) error { return tx.DropFiles(at, ref) })
	if row := read(); row.Drop || row.SaveReplaced != retired.SaveReplaced || row.SaveReplacement != retired.SaveReplacement {
		t.Fatalf("sender drop bypassed checkpoint protection: %+v", row)
	}

	// The old queue updates seen and patches data, preserving unknown JSON
	// fields. A name or re-upload can leave both values identical.
	write(func(tx *Tx) error {
		_, err := tx.affected("UPDATE files SET seen=seen, data=data WHERE id=?", ref.SHA256)
		return err
	})
	if row := read(); row.SaveJob != "" || row.SaveReplaced != 0 || row.SaveReplacement != 0 ||
		!row.Seen.Equal(at) || row.For["project:p"] != 1 || row.FileRef != ref {
		t.Fatalf("legacy name must clear only checkpoint evidence: %+v", row)
	}

	upload := contract.FileRef{SHA256: "unclaimed", SizeBytes: 1}
	write(func(tx *Tx) error { return tx.SeeUpload(at, contract.OwnedFile{FileRef: upload}) })
	write(func(tx *Tx) error { return tx.DropFiles(at, upload) })
	if err := d.Read(func(tx *Tx) error {
		var row File
		_, err := tx.Get(Files, upload.SHA256, &row)
		if err == nil && !row.Drop {
			t.Fatal("generic drop must still mark an unclaimed upload")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// Every committed write is one ordered change set with stable IDs and
// explicit deletes, published after commit.
func TestChangeLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	clock := contract.NewFakeClock(time.Unix(1000, 0))
	d, err := Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	var got []Commit
	d.Subscribe(func(c Commit) { got = append(got, c) })
	seq1, err := d.Write(func(tx *Tx) error {
		if err := tx.PutJob(&Job{ID: "j1", State: contract.StateQueued}); err != nil {
			return err
		}
		return tx.Put(Settings, "k", "v")
	})
	if err != nil || seq1 != 1 {
		t.Fatal(seq1, err)
	}
	seq2, _ := d.Write(func(tx *Tx) error { return tx.Delete(Settings, "k") })
	if same, _ := d.Write(func(tx *Tx) error { return nil }); same != seq2 {
		t.Fatal("an empty write took a sequence number")
	}
	if len(got) != 2 || got[1].Changes[0].Op != "delete" || got[1].Changes[0].ID != "k" {
		t.Fatalf("published %+v", got)
	}
	var rows []Commit
	err = d.VisitChanges(context.Background(), 0, seq2, func(row Commit) bool {
		rows = append(rows, row)
		return true
	})
	if err != nil || len(rows) != 3 || rows[0].Seq != seq1 || rows[1].Seq != seq1 || rows[2].Seq != seq2 {
		t.Fatalf("replayed %+v: %v", rows, err)
	}
	for _, row := range rows {
		if len(row.Changes) != 1 {
			t.Fatalf("expected one change per replayed row, got %+v", row)
		}
	}
	job, put, deleted := rows[0].Changes[0], rows[1].Changes[0], rows[2].Changes[0]
	if job.Table != Jobs || job.ID != "j1" || put.Table != Settings || put.ID != "k" || put.Op != "put" ||
		deleted.Table != Settings || deleted.ID != "k" || deleted.Op != "delete" {
		t.Fatalf("unexpected replay order: %+v", rows)
	}
	// The log says what changed without copying it: a parent job's row is
	// hundreds of kilobytes and changes with each of its pieces.
	if string(job.Data) != `{"id":"j1","revision":0,"state":"queued"}` || put.Data != nil {
		t.Fatalf("logged %s and %s", job.Data, put.Data)
	}
	if err := d.Read(func(tx *Tx) error { return tx.Put(Settings, "x", 1) }); err == nil {
		t.Fatal("write in a read transaction")
	}
	d.Close()
	d, err = Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.Seq() != 2 {
		t.Fatalf("sequence after reopen %d", d.Seq())
	}
	clock.Advance(time.Hour)
	if n, err := d.Prune(clock.Now(), 2); err != nil || n != 2 { // three changes in two commits
		t.Fatalf("pruned %d: %v", n, err)
	}
	if n, err := d.Prune(clock.Now(), 10); err != nil || n != 1 {
		t.Fatalf("pruned the rest %d: %v", n, err)
	}
	if seq, _ := d.Write(func(tx *Tx) error { return tx.Put(Settings, "k", "w") }); seq != 3 {
		t.Fatalf("sequence after prune %d", seq)
	}
}
