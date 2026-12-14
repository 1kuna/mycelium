package paged

import (
	"context"
	"database/sql"
	"database/sql/driver"

	_ "modernc.org/sqlite"
)

// openQuiet opens SQLite so that no context cancellation reaches the
// driver. The driver interrupts the whole connection from another
// goroutine when a context ends, and that interrupt can land on the
// transaction's ROLLBACK. The read transaction then stays open and no
// checkpoint can pass it: on 12-14 the queue's WAL grew to 3.6 GB and
// every read slowed with it. Cancellation is checked before each call;
// every call is one bounded statement.
func openQuiet(dsn string) *sql.DB {
	return sql.OpenDB(quietConnector{dsn})
}

type quietConnector struct{ dsn string }

func (c quietConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := c.Driver().Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return quietConn{conn.(sqliteConn)}, nil
}

func (quietConnector) Driver() driver.Driver { return registered }

// The registered driver carries the process's SQL functions.
var registered = func() driver.Driver {
	db, err := sql.Open("sqlite", "")
	if err != nil {
		panic(err)
	}
	defer db.Close()
	return db.Driver()
}()

type sqliteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.SessionResetter
	driver.Validator
}

type quietConn struct{ sqliteConn }

func quiet(ctx context.Context) (context.Context, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return context.WithoutCancel(ctx), nil
}

func (c quietConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.sqliteConn.BeginTx(ctx, opts)
}

func (c quietConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	s, err := c.sqliteConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return quietStmt{s.(sqliteStmt)}, nil
}

func (c quietConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.sqliteConn.ExecContext(ctx, query, args)
}

func (c quietConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return c.sqliteConn.QueryContext(ctx, query, args)
}

type sqliteStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

type quietStmt struct{ sqliteStmt }

func (s quietStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return s.sqliteStmt.ExecContext(ctx, args)
}

func (s quietStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	ctx, err := quiet(ctx)
	if err != nil {
		return nil, err
	}
	return s.sqliteStmt.QueryContext(ctx, args)
}
