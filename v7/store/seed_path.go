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
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/quietsql"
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
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errSeedDirectory
	}
	seedFiles.Lock()
	defer seedFiles.Unlock()
	for existing := range seedFiles.open {
		if !os.SameFile(info, existing.identity) {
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
	seedFiles.open[file] = true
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

// database/sql closes the connector with the pool. Checked-out
// connections retain their own references until their physical close.
func (c seedConnector) Close() error { return c.file.Close() }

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
	return &seedConn{sqliteConn: quietsql.Wrap(conn.(sqliteConn)), file: c.file}, nil
}

// Queue database connections never pass cancellation to SQLite: a
// cancelled query can leave its read transaction open (see quietsql).
type sqliteConn = quietsql.Conn

type seedConn struct {
	sqliteConn
	file *seedFile
}

func (c *seedConn) Close() error {
	return errors.Join(c.sqliteConn.Close(), c.file.Close())
}

func (f *seedFile) pool(path, query string) (*sql.DB, error) {
	if f == nil {
		return quietsql.Open(sqliteDSN(path, query)), nil
	}
	dsn := sqliteDSN(path, f.options+query)
	// Use the registered driver, including its functions and hooks.
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	seedFiles.Lock()
	f.refs++
	seedFiles.Unlock()
	return sql.OpenDB(seedConnector{db.Driver(), f, dsn}), nil
}

// Closing even a rejected writable SQLite connection can checkpoint a
// stale alias WAL into the original inode. Use mode=ro, not just query_only,
// and include committed WAL frames in the check (immutable would skip them).
// Keep the same registry reference and directory through both opens.
func (f *seedFile) preflight(root *os.Root, role string) error {
	custody, err := memberfs.Custody(root, role, f.name, f.identity)
	if err != nil {
		return err
	}
	reader, err := f.pool(f.path, "mode=ro&_pragma=query_only(1)")
	if err != nil {
		return err
	}
	err = checkCustody(reader, role, custody)
	if err := errors.Join(err, reader.Close()); err != nil {
		return err
	}
	current, err := memberfs.Custody(root, role, f.name, f.identity)
	if err != nil {
		return err
	}
	if current != custody {
		return memberfs.CopyHold(role)
	}
	return nil
}

func checkCustody(reader *sql.DB, role, custody string) error {
	var query string
	switch role {
	case "log":
		query = "SELECT custody=? FROM member"
	case "queue":
		query = "SELECT custody=? FROM raft_applied WHERE id=1"
	case "seed":
		if err := checkSeed(reader); err != nil {
			return err
		}
		query = "SELECT custody=? FROM seed_pin WHERE singleton=1"
	default:
		return errSeedDirectory
	}
	var original bool
	if err := reader.QueryRow(query, custody).Scan(&original); err != nil {
		return memberfs.CustodyHold(role, err)
	}
	if !original {
		return memberfs.CopyHold(role)
	}
	return nil
}

// OpenRaftLog keeps SQLite and its WAL on the probed root using the same
// descriptor lifetime and alias checks as the member queue.
func OpenRaftLog(root *os.Root, name string) (*sql.DB, string, error) {
	file, err := seedFileAt(root, name)
	if err != nil {
		return nil, "", err
	}
	defer file.Close()
	if err := file.preflight(root, "log"); err != nil {
		return nil, "", err
	}
	db, err := file.pool(file.path, "mode=rw&_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)")
	if err != nil {
		return nil, "", err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		return nil, "", errors.Join(err, db.Close())
	}
	custody, err := memberfs.Custody(root, "log", name, file.identity)
	if err != nil {
		return nil, "", errors.Join(err, db.Close())
	}
	return db, custody, nil
}

func openSeedAt(root *os.Root, name string) (*DB, error) {
	return openMemberAt(root, name, nil, migrationSeed)
}

func openMemberAt(root *os.Root, name string, clock contract.Clock, role databaseRole) (*DB, error) {
	file, err := seedFileAt(root, name)
	if err != nil {
		return nil, err
	}
	kind := "queue"
	if role == migrationSeed {
		kind = "seed"
	}
	if err := file.preflight(root, kind); err != nil {
		return nil, errors.Join(err, file.Close())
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
	currentRoot, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.Join(errSeedDirectory, err)
	}
	defer currentRoot.Close()
	current, err := currentRoot.Stat(".")
	if err != nil {
		return err
	}
	if !os.SameFile(original, current) {
		return errSeedDirectory
	}
	return nil
}
