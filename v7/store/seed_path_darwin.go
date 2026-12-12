package store

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// The volume namespace resolves the directory by its live file identity.
// Holding dir prevents reuse of that identity until SQLite has closed.
func (f *seedFile) location(name string) (string, string, error) {
	info, err := f.dir.Stat()
	if err != nil {
		return "", "", err
	}
	stat := info.Sys().(*syscall.Stat_t)
	parent := fmt.Sprintf("/.vol/%d/%d", stat.Dev, stat.Ino)
	actual, err := os.Stat(parent)
	if err != nil {
		return "", "", err
	}
	if !os.SameFile(info, actual) {
		return "", "", errSeedDirectory
	}
	return filepath.Join(parent, name), "", nil
}
