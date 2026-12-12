package store

import (
	"bufio"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash"
	"io"
)

// Emit the format-1 object in source order. Effects come first so neither
// their count nor their receipt needs to be known when staging begins.
// The checksum is part -1. Older readers concatenate in part order.
type journalCapture struct {
	tx               *sql.Tx
	seq              uint64
	changed          bool
	changes          int64
	notify           *[]Change // only explicit whole-commit subscribers
	left, written    int64
	payload, effects hash.Hash
	out              *bufio.Writer
}

func beginCapture(tx *sql.Tx, seq uint64) (*journalCapture, error) {
	c := &journalCapture{tx: tx, seq: seq}
	if err := tx.QueryRow("SELECT max_bytes-retained FROM migration_budget WHERE id=1").Scan(&c.left); err != nil {
		return nil, err
	}
	var pinned bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM migration_pins WHERE id<>'' AND applied>=?)", max(int64(seq)-maxSeedLag, 0)).Scan(&pinned); err != nil {
		return nil, err
	}
	if !pinned {
		c.left = 0
	}
	c.left -= sha256.Size
	return c, nil
}

func (t *Tx) change(ch Change) error {
	if t.stream == nil {
		t.changes = append(t.changes, ch)
		return nil
	}
	c := t.stream
	if c.changes == 0 {
		if _, err := t.tx.Exec("CREATE TEMP TABLE pending_changes(n INTEGER PRIMARY KEY,tbl,id,op,data)"); err != nil {
			return err
		}
	}
	_, err := t.tx.Exec("INSERT INTO pending_changes VALUES(?,?,?,?,?)", c.changes, ch.Table, ch.ID, ch.Op, []byte(ch.Data))
	c.changes++
	return err
}

func (c *journalCapture) Write(p []byte) (int, error) {
	if int64(len(p)) > c.left {
		c.left = -1
		return len(p), nil
	}
	total := len(p)
	for len(p) != 0 {
		n := min(len(p), journalPartBytes)
		if _, err := c.tx.Exec("INSERT INTO migration_parts VALUES(?,?,?)", c.seq, c.written, p[:n]); err != nil {
			return total - len(p), err
		}
		c.written += int64(n)
		c.left -= int64(n)
		p = p[n:]
	}
	return total, nil
}

func (c *journalCapture) add(e effect) error {
	// The INSERT already returned this exact row. Reuse its owned bytes
	// for legacy subscribers without a second pass over the change log.
	if c.notify != nil && e.Table == "changes" && !e.Delete {
		v := e.Values
		*c.notify = append(*c.notify, Change{Table: string(v[3].Bytes), ID: string(v[4].Bytes), Op: string(v[5].Bytes), Data: v[6].Bytes})
	}
	first := !c.changed
	c.changed = true
	if c.left < 0 {
		return nil
	}
	if first {
		c.payload, c.effects = sha256.New(), sha256.New()
		c.out = bufio.NewWriterSize(io.MultiWriter(c.payload, c), journalPartBytes)
		c.out.WriteString("{\"Effects\":")
	}
	w := io.MultiWriter(c.effects, c.out)
	if first {
		io.WriteString(w, "[")
	} else {
		io.WriteString(w, ",")
	}
	// Column names and classes are from the fixed schema. Base64 encode
	// variable cells directly into the bounded part writer.
	fmt.Fprintf(w, "{\"Table\":%q,\"RowID\":%d", e.Table, e.RowID)
	if e.Delete {
		io.WriteString(w, ",\"Delete\":true")
	}
	if len(e.Values) > 0 {
		io.WriteString(w, ",\"Values\":[")
		for i, v := range e.Values {
			if i > 0 {
				io.WriteString(w, ",")
			}
			fmt.Fprintf(w, "{\"Class\":%q", v.Class)
			if v.Bits != 0 {
				fmt.Fprintf(w, ",\"Bits\":%d", v.Bits)
			}
			if len(v.Bytes) > 0 {
				io.WriteString(w, ",\"Bytes\":\"")
				enc := base64.NewEncoder(base64.StdEncoding, w)
				if _, err := enc.Write(v.Bytes); err != nil {
					return err
				}
				if err := enc.Close(); err != nil {
					return err
				}
				io.WriteString(w, "\"")
			}
			io.WriteString(w, "}")
		}
		io.WriteString(w, "]")
	}
	// bufio remembers errors from earlier writes.
	_, err := io.WriteString(w, "}")
	return err
}

func (c *journalCapture) finish(t *Tx, commit Commit) error {
	for i := int64(0); i < c.changes; i++ {
		if _, err := t.insert("changes", "INSERT INTO changes SELECT ?,n,?,tbl,id,op,data FROM pending_changes WHERE n=?", c.seq, commit.At.UnixNano(), i); err != nil {
			return err
		}
	}
	if c.changes > 0 {
		if _, err := c.tx.Exec("DROP TABLE pending_changes"); err != nil {
			return err
		}
	}
	if err := t.record(commit); err != nil {
		return err
	}
	if c.seq > maxSeedLag {
		if err := retireThrough(c.tx, c.seq-maxSeedLag); err != nil {
			return err
		}
	}
	if c.left >= 0 {
		if _, err := io.WriteString(io.MultiWriter(c.effects, c.out), "]"); err != nil {
			return err
		}
		counts, err := counters(c.tx)
		if err != nil {
			return err
		}
		op := Operation{ID: fmt.Sprintf("standalone/%d", c.seq), Digest: [32]byte(c.effects.Sum(nil))}
		footer, err := json.Marshal(struct {
			Format, Schema int
			Base           uint64
			At             int64
			Receipt        Receipt
			JournalOnly    bool
			Counters       map[string]int64
		}{batchFormat, batchSchema, c.seq - 1, commit.At.UnixNano(), Receipt{Operation: op, Seq: c.seq}, true, counts})
		if err != nil {
			return err
		}
		footer[0] = ','
		if _, err := c.out.Write(footer); err != nil {
			return err
		}
		if err := c.out.Flush(); err != nil {
			return err
		}
	}
	if c.left < 0 {
		// The coordinator reclaims parts through the retirement floor in
		// bounded steps. Charge the partial payload until then.
		if c.written > 0 {
			if _, err := c.tx.Exec("UPDATE migration_budget SET retained=retained+?", c.written); err != nil {
				return err
			}
		}
		return retireThrough(c.tx, c.seq)
	}
	if _, err := c.tx.Exec("INSERT INTO migration_parts VALUES(?,-1,?)", c.seq, c.payload.Sum(nil)); err != nil {
		return err
	}
	if _, err := c.tx.Exec("INSERT INTO migration_journal VALUES(?,zeroblob(0))", c.seq); err != nil {
		return err
	}
	_, err := c.tx.Exec("UPDATE migration_budget SET retained=retained+?", c.written+sha256.Size)
	return err
}

// SQLite buffers an entire RETURNING result before yielding its first row.
// Materialize just the selected keys on disk for retention deletes. Evaluate
// the predicate once, including any LIMIT, and replay exactly that set.
func (c *journalCapture) remove(table, where string, args ...any) (int64, error) {
	names := columns(table, true)
	if _, err := c.tx.Exec("CREATE TEMP TABLE pending_delete AS SELECT rowid AS rid"+prefixed(names)+" FROM "+table+" WHERE "+where, args...); err != nil {
		return 0, err
	}
	result, err := c.tx.Exec("DELETE FROM " + table + " WHERE rowid IN (SELECT rid FROM pending_delete)")
	if err != nil {
		return 0, err
	}
	rows, err := c.tx.Query("SELECT * FROM pending_delete ORDER BY rowid")
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		e, err := scanEffect(rows, table, true, len(names))
		if err != nil {
			return 0, err
		}
		if err := c.add(e); err != nil {
			return 0, err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if count, err := result.RowsAffected(); err != nil || count != n {
		return 0, errJournalRecord
	}
	_, err = c.tx.Exec("DROP TABLE pending_delete")
	return n, err
}
