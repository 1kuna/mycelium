package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Nothing a private job says may be read from the file, and the queue reads
// back just what it wrote.
func TestPrivateWorkIsSealedInTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	now := time.Unix(1_800_000_000, 0).UTC()
	key, err := NewSeal(NewSealKey())
	if err != nil {
		t.Fatal(err)
	}
	key.Rule(func(project string) bool { return project == "private" })
	ctx := t.Context()

	job := func(project string) *Job {
		say := func(what string) string { return "said-by-" + project + "-" + what }
		class := ""
		if project == "sold" {
			class = "production" // which is private whoever's it is
		}
		return &Job{
			ID: "job-" + project, State: contract.StateQueued,
			Spec: contract.Spec{
				Class:   class,
				Project: project, Name: "kept", Args: []string{say("args")}, Reason: say("reason"),
				Run:            contract.RunSpec{Command: []string{say("command")}, Env: map[string]string{"A": say("env")}, Sidecars: []contract.Sidecar{{Name: say("sidecar")}}, MemoryGB: 2},
				ExtensionCheck: json.RawMessage(`{"a":"` + say("check") + `"}`),
				Pipeline: &contract.PipelineSpec{Stages: []contract.PipelineStage{
					{Name: "one", Job: contract.Spec{Run: contract.RunSpec{Command: []string{say("stage")}}}}, {Name: "two"},
				}},
			},
			Reason: say("ended") + `"sealed":"`, NeedsYou: say("needs"),
			Cause:          &contract.Cause{Class: "command_exit", Reason: say("cause")},
			LastHold:       &contract.Hold{Reason: say("hold"), Clears: "later", Detail: say("detail")},
			PieceHolds:     []contract.PieceHold{{Count: 1}, {Count: 2, Hold: contract.Hold{Detail: say("piece")}}},
			LaunchFailures: map[string]map[string]contract.LaunchFailure{"m": {"v": {Session: "s", Detail: say("launch")}}},
		}
	}
	projects := []string{"private", "public", "sold"}
	secrets := func(project string) (n int) {
		t.Helper()
		for _, suffix := range []string{"", "-wal"} {
			data, err := os.ReadFile(path + suffix)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			n += bytes.Count(data, []byte("said-by-"+project))
		}
		return n
	}
	open := func(with *Seal) *DB {
		t.Helper()
		d, err := openLocked(path, path, contract.SystemClock{}, nil, true) // on its way to another file
		if err != nil {
			t.Fatal(err)
		}
		d.SealWith(with)
		return d
	}
	write := func(d *DB, project string) {
		t.Helper()
		j := job(project)
		if _, err := d.Write(func(tx *Tx) error {
			return errors.Join(
				tx.PutJob(j),
				tx.PutAttempt(&Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, StaysWhy: "said-by-" + project}),
				tx.Ledger(j.ID, contract.LedgerEntry{At: now, Kind: "state", Reason: "said-by-" + project}),
				tx.Observe(contract.Observation{Job: j.ID, At: now, NoGuest: "said-by-" + project}),
				tx.Put(Receivers, project+"/r", contract.Receiver{URL: "http://said-by-" + project}),
				func() error {
					_, err := tx.Append(Logs, LogRow{Job: j.ID, Attempt: 1, At: now, Text: "said-by-" + project, Tail: true}, j.ID, now.UnixNano())
					return err
				}(),
			)
		}); err != nil {
			t.Fatal(err)
		}
	}
	reads := func(d *DB) {
		t.Helper()
		if err := d.Read(func(tx *Tx) error {
			for _, project := range projects {
				want := job(project)
				got, err := tx.Job(want.ID)
				if err != nil {
					return err
				}
				if !reflect.DeepEqual(got, want) {
					a, _ := json.Marshal(got)
					b, _ := json.Marshal(want)
					t.Errorf("read\n%s\nwant\n%s", a, b)
				}
				for _, table := range []string{Attempts, Logs, Ledger, Observations, Receivers} {
					found := 0
					if err := tx.Scan(table, "", nil, func(_ string, data []byte) error {
						found += strings.Count(string(data), "said-by-"+project)
						return nil
					}); err != nil {
						return err
					}
					if found != 1 {
						t.Errorf("%s: %s is there %d times", table, project, found)
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Written before anyone sealed, then sealed, compacted and written again.
	d := open(nil)
	for _, project := range projects {
		write(d, project)
	}
	if secrets("private") == 0 {
		t.Fatal("the test looks for the wrong text")
	}
	d.SealWith(key)
	if err := d.Reseal(ctx, false); err != nil {
		t.Fatal(err)
	}
	reads(d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if id, err := KeyID(path); id != key.ID() || err != nil {
		t.Fatalf("the database asks for the key %q, want %q: %v", id, key.ID(), err)
	}
	c, err := Take(path)
	if err != nil {
		t.Fatal(err)
	}
	compact, err := c.Rewrite(path, contract.SystemClock{}, func(*DB) error { return nil })
	if err == nil {
		err = c.Plain(compact)
	}
	if err := errors.Join(err, c.Close()); err != nil {
		t.Fatal(err)
	}
	if n, clear := secrets("private")+secrets("sold"), secrets("public"); n != 0 || clear == 0 {
		t.Fatalf("private text is in the file %d times, public text %d", n, clear)
	}

	// Another process with the same key.
	again, err := NewSeal(key.Key())
	if err != nil {
		t.Fatal(err)
	}
	again.Rule(func(project string) bool { return project == "private" })
	d = open(again)
	reads(d)
	write(d, "fresh")
	if data, _ := os.ReadFile(path + "-wal"); bytes.Contains(data, []byte("http://said-by-fresh")) {
		t.Fatal("a receiver's address is in the file")
	}
	if _, err := d.Write(func(tx *Tx) error { return errors.Join(tx.PutJob(job("private")), tx.PutJob(job("sold"))) }); err != nil {
		t.Fatal(err)
	}
	if n := secrets("private") + secrets("sold"); n != 0 {
		t.Fatalf("a rewritten job's text is in the file %d times", n)
	}
	// The owner names another project private, while the queue runs.
	again.Rule(func(string) bool { return true })
	if err := d.Reseal(ctx, false); err != nil {
		t.Fatal(err)
	}
	reads(d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if n := secrets("public"); n != 0 {
		t.Fatalf("text sealed later is in the file %d times", n)
	}

	// Without the key it says so. With it, everything can be made readable.
	var needs *NeedsKey
	if d, err := Open(path, contract.SystemClock{}); !errors.As(err, &needs) || needs.ID != key.ID() {
		if t.Errorf("opened without the key: %v", err); err == nil {
			d.Close()
		}
	}
	d = open(again)
	if err := d.Reseal(ctx, true); err != nil {
		t.Fatal(err)
	}
	d.SealWith(nil)
	reads(d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSealedLog(b *testing.B) {
	key, err := NewSeal(NewSealKey())
	if err != nil {
		b.Fatal(err)
	}
	row, _ := json.Marshal(LogRow{Job: "j", Text: strings.Repeat("x", 4<<10)})
	for b.Loop() {
		sealed, err := key.seal(Logs, row)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := key.unseal(Logs, sealed); err != nil {
			b.Fatal(err)
		}
	}
}
