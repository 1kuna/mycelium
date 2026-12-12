package store

import (
	"errors"
	"os"
	"path/filepath"
)

var errSeedDirectory = errors.New("store: seed directory identity unavailable")

type seedFile struct {
	path, options string
	dir           *os.File
	locks         []*os.File
}

func seedFileAt(root *os.Root, name string) (*seedFile, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return nil, errSeedDirectory
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	file := &seedFile{dir: dir}
	file.path, file.options, err = file.location(name)
	if err != nil {
		return nil, errors.Join(errSeedDirectory, err, file.Close())
	}
	return file, nil
}

func (f *seedFile) Close() error {
	err := f.dir.Close()
	for _, lock := range f.locks {
		err = errors.Join(err, lock.Close())
	}
	return err
}

// openSeedAt transfers ownership of the directory handle to the pools.
// SQLite may open more connections or create sidecars after this returns.
func openSeedAt(root *os.Root, name string) (*DB, error) {
	file, err := seedFileAt(root, name)
	if err != nil {
		return nil, err
	}
	d, err := openDatabase(file.path, file.options, nil, migrationSeed)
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
