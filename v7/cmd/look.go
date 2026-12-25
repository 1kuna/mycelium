package main

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/standby"
	"mycelium/v7/store"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// lookAtQueue answers a query of the queue's database on this computer, as
// sqlite3 would, or copies the database to a file for longer work.
func lookAtQueue(ctx context.Context, what string, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("queue "+what, flag.ContinueOnError)
	f.SetOutput(stderr)
	db := f.String("db", "", "the queue's database (default: the installed queue's)")
	key := f.String("key", "", "the key to a queue that several computers hold (default: "+contract.QueueKey+" beside the database)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce queue read [--db QUEUE_DB] [--key FILE] SQL, or myce queue copy [--db QUEUE_DB] [--key FILE] FILE")
	}
	if *db == "" {
		var err error
		if *db, err = install.QueueDB(); err != nil {
			return fmt.Errorf("%w. Name its database with --db", err)
		}
	}
	from := cmp.Or(*key, filepath.Join(filepath.Dir(*db), contract.QueueKey))
	if text, err := os.ReadFile(from); err == nil {
		_, err = store.NewSeal(string(text))
		if err != nil {
			return fmt.Errorf("%s: %w", from, err)
		}
	} else if *key != "" || !errors.Is(err, os.ErrNotExist) {
		return err
	}
	err := standby.Look(ctx, *db, func(d *sql.DB, running bool) error {
		if !running {
			fmt.Fprintln(stderr, "The queue is off. This is what its files hold. The last decisions may not have been confirmed.")
		}
		if what == "copy" {
			return copyQueue(ctx, d, f.Arg(0))
		}
		return printRows(ctx, d, f.Arg(0), stdout)
	})
	if errors.Is(err, store.ErrSealed) {
		err = fmt.Errorf("%w. The queue's home has it beside its database, and the NAS in the folder of the queue's files, as %s.ID. Name that file with --key", err, contract.QueueKey)
	}
	return err
}

func copyQueue(ctx context.Context, d *sql.DB, to string) error {
	var size uint64
	if err := d.QueryRowContext(ctx, "SELECT page_count*page_size FROM pragma_page_count, pragma_page_size").Scan(&size); err != nil {
		return err
	}
	if err := store.RoomFor(size, to); err != nil {
		return err
	}
	f, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err = f.Close(); err == nil {
		var file string
		if file, err = store.Readable(to); err == nil {
			_, err = d.ExecContext(ctx, "VACUUM INTO ?", file)
		}
	}
	if err != nil {
		err = errors.Join(err, os.Remove(to))
	}
	return err
}

// inlineEnvironments readies a stopped queue for the release before the one that
// stores each environment's files once.
func inlineEnvironments(ctx context.Context, path string, stdout io.Writer) (err error) {
	if path == "" {
		if path, err = install.QueueDB(); err != nil {
			return fmt.Errorf("%w. Name its database: myce queue inline-environments /PATH/TO/queue.db", err)
		}
	}
	if _, err := os.Stat(path); err != nil {
		return err // opening it would make one
	}
	d, err := store.Open(path, contract.SystemClock{})
	if err != nil {
		return err
	}
	jobs, err := store.InlineEnvironments(ctx, d)
	if err := errors.Join(err, d.Close()); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d job records hold their environment's files again. Install the earlier release now: starting this one moves them back.\n", jobs)
	return err
}

const maxLook = 64 << 20

// printRows prints only once it has let go of the database: the running queue
// can't reuse its write-ahead log while a slow reader of the output holds it.
// Till then the rows are in memory, which that queue needs too.
func printRows(ctx context.Context, d *sql.DB, query string, stdout io.Writer) error {
	c, err := d.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	// Opened for reading only, SQLite would still write to a database that the
	// query attaches.
	if _, err := sqlite.Limit(c, sqlite3.SQLITE_LIMIT_ATTACHED, 0); err != nil {
		return err
	}
	rows, err := c.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return err
	}
	var out bytes.Buffer
	values, into := make([]sql.RawBytes, len(names)), make([]any, len(names))
	for i := range values {
		into[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(into...); err != nil {
			return err
		}
		for i, v := range values {
			if i > 0 {
				out.WriteByte('|')
			}
			out.Write(v)
		}
		out.WriteByte('\n')
		if out.Len() > maxLook {
			return fmt.Errorf("the answer is over %d MiB. Make a copy with myce queue copy, and query that with any SQLite program", maxLook>>20)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close(), c.Close()); err != nil {
		return err
	}
	_, err = out.WriteTo(stdout)
	return err
}
