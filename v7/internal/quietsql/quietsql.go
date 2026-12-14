// Package quietsql opens SQLite so that no context cancellation reaches
// the driver.
//
// The driver interrupts the whole connection from another goroutine when
// a query's context ends. That interrupt can land on the transaction's
// ROLLBACK, or leave a stepped statement unfinalized, and the read
// transaction then stays open: no checkpoint can pass it. On 12-14 the
// queue's projection WAL grew to 3.6 GB and every read slowed with it.
// Here cancellation is checked before each call instead, so a request
// still ends at its next statement.
package quietsql

import (
	"context"
	"database/sql"
	"database/sql/driver"

	_ "modernc.org/sqlite"
)

// Conn is the driver connection surface the wrapper keeps.
type Conn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

// Driver is the registered SQLite driver, with the process's functions
// and hooks.
var Driver = func() driver.Driver {
	db, err := sql.Open("sqlite", "")
	if err != nil {
		panic(err)
	}
	defer db.Close()
	return db.Driver()
}()

// Open is sql.Open("sqlite", dsn) without cancellation reaching SQLite.
func Open(dsn string) *sql.DB { return sql.OpenDB(connector{dsn}) }

type connector struct{ dsn string }

func (c connector) Driver() driver.Driver { return Driver }

func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := Driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return Wrap(conn.(Conn)), nil
}

// Wrap hides cancellation from one driver connection.
func Wrap(c Conn) Conn { return quietConn{c} }

func quiet(ctx context.Context) (context.Context, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return context.WithoutCancel(ctx), nil
}

type quietConn struct{ Conn }

// Unwrap returns the driver connection, for driver-specific calls such as
// online backup.
func (c quietConn) Unwrap() Conn { return c.Conn }

// Raw unwraps a connection that database/sql's Conn.Raw passed in.
func Raw(raw any) any {
	if c, ok := raw.(interface{ Unwrap() Conn }); ok {
		return c.Unwrap()
	}
	return raw
}

func (c quietConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.Conn.BeginTx(ctx, opts)
}

func (c quietConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	s, err := c.Conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return quietStmt{s.(stmt)}, nil
}

func (c quietConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.Conn.ExecContext(ctx, query, args)
}

func (c quietConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.Conn.QueryContext(ctx, query, args)
}

func (c quietConn) Ping(ctx context.Context) error {
	ctx, err := quiet(ctx)
	if err != nil {
		return err
	}
	return c.Conn.Ping(ctx)
}

type stmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

type quietStmt struct{ stmt }

func (s quietStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return s.stmt.ExecContext(ctx, args)
}

func (s quietStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return s.stmt.QueryContext(ctx, args)
}
