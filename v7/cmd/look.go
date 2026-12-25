package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"mycelium/v7/install"
	"mycelium/v7/standby"
)

// lookAtQueue answers a query of the queue's database on this computer, as
// sqlite3 would, or copies the database to a file for longer work.
func lookAtQueue(ctx context.Context, what string, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("queue "+what, flag.ContinueOnError)
	f.SetOutput(stderr)
	db := f.String("db", "", "the queue's database (default: the installed queue's)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce queue read [--db QUEUE_DB] SQL, or myce queue copy [--db QUEUE_DB] FILE")
	}
	if *db == "" {
		var err error
		if *db, err = install.QueueDB(); err != nil {
			return fmt.Errorf("%w. Name its database with --db", err)
		}
	}
	return standby.Look(ctx, *db, func(d *sql.DB, running bool) error {
		if !running {
			fmt.Fprintln(stderr, "The queue is off. This is what its files hold. The last decisions may not have been confirmed.")
		}
		if what == "copy" {
			return copyQueue(ctx, d, f.Arg(0))
		}
		return printRows(ctx, d, f.Arg(0), stdout)
	})
}

func copyQueue(ctx context.Context, d *sql.DB, to string) error {
	f, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err = f.Close(); err == nil {
		_, err = d.ExecContext(ctx, "VACUUM INTO ?", to)
	}
	if err != nil {
		err = errors.Join(err, os.Remove(to))
	}
	return err
}

func printRows(ctx context.Context, d *sql.DB, query string, stdout io.Writer) error {
	rows, err := d.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return err
	}
	out := bufio.NewWriter(stdout)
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
	}
	return errors.Join(rows.Err(), out.Flush())
}
