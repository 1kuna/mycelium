package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"mycelium/v7/contract"
)

var errSeedDirectory = errors.New("store: seed directory identity unavailable")

type seedFile struct {
	path, options string
	dir           *os.File
	locks         []*os.File
	refs          int
	identity      os.FileInfo
	parent        os.FileInfo
	name          string
}

// Unix SQLite retains the first opener's -shm pathname on the database
// inode. All pools for that inode must share the directory handle, even
// across a seed-to-replica transition. Reject a second name for the same
// inode: two sets of WAL sidecars cannot safely serve one database.
var seedFiles = struct {
	sync.Mutex
	open map[*seedFile]bool
}{open: make(map[*seedFile]bool)}

func seedFileAt(root *os.Root, name string) (*seedFile, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return nil, errSeedDirectory
	}
	parent, err := root.Stat(".")
	if err != nil {
		return nil, err
	}
	info, err := root.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if info != nil && !info.Mode().IsRegular() {
		return nil, errSeedDirectory
	}
	seedFiles.Lock()
	defer seedFiles.Unlock()
	for existing := range seedFiles.open {
		if info == nil || !os.SameFile(info, existing.identity) {
			continue
		}
		if existing.name != name || !os.SameFile(parent, existing.parent) {
			return nil, errSeedDirectory
		}
		existing.refs++
		return existing, nil
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	file := &seedFile{dir: dir, name: name, parent: parent, identity: info, refs: 1}
	file.path, file.options, err = file.location(name)
	if err != nil {
		return nil, errors.Join(errSeedDirectory, err, file.closeHandles())
	}
	// A fresh backup is private until both SQLite connections close.
	if info != nil {
		seedFiles.open[file] = true
	}
	return file, nil
}

func (f *seedFile) Close() error {
	seedFiles.Lock()
	defer seedFiles.Unlock()
	f.refs--
	if f.refs != 0 {
		return nil
	}
	delete(seedFiles.open, f)
	return f.closeHandles()
}

func (f *seedFile) closeHandles() error {
	err := f.dir.Close()
	for _, lock := range f.locks {
		err = errors.Join(err, lock.Close())
	}
	return err
}

// sql.DB.Close can return with a transaction still holding a connection.
// Pin independently until the physical SQLite connection actually closes.
type seedConnector struct {
	driver driver.Driver
	file   *seedFile
	dsn    string
}

func (c seedConnector) Driver() driver.Driver { return c.driver }

func (c seedConnector) Connect(context.Context) (driver.Conn, error) {
	seedFiles.Lock()
	if c.file.refs == 0 {
		seedFiles.Unlock()
		return nil, errSeedDirectory
	}
	c.file.refs++
	seedFiles.Unlock()
	conn, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, errors.Join(err, c.file.Close())
	}
	return &seedConn{sqliteConn: conn.(sqliteConn), file: c.file}, nil
}

type sqliteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

type seedConn struct {
	sqliteConn
	file *seedFile
}

func (c *seedConn) Close() error {
	return errors.Join(c.sqliteConn.Close(), c.file.Close())
}

func (f *seedFile) pool(path, query string) (*sql.DB, error) {
	if f == nil {
		return sql.Open("sqlite", sqliteDSN(path, query))
	}
	dsn := sqliteDSN(path, f.options+query)
	// Use the registered driver, including its functions and hooks.
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return sql.OpenDB(seedConnector{db.Driver(), f, dsn}), nil
}

func openSeedAt(root *os.Root, name string) (*DB, error) {
	return openMemberAt(root, name, nil, migrationSeed)
}

func openMemberAt(root *os.Root, name string, clock contract.Clock, role databaseRole) (*DB, error) {
	file, err := seedFileAt(root, name)
	if err != nil {
		return nil, err
	}
	d, err := openDatabase(file.path, file, clock, role)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	d.seed = file
	return d, nil
}

func checkSeedDirectory(root *os.Root, path string) error {
	original, err := root.Stat(".")
	if err != nil {
		return err
	}
	current, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	if !os.SameFile(original, current) {
		return errSeedDirectory
	}
	return nil
}
