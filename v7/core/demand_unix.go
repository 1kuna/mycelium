//go:build darwin || linux

package core

import (
	"os"

	"golang.org/x/sys/unix"
)

// Match SQLite's unixTempFileDir. Its VFS reads the environment once at
// initialization and skips directories without write and search access.
var demandTempDirs = [...]string{os.Getenv("SQLITE_TMPDIR"), os.Getenv("TMPDIR"), "/var/tmp", "/usr/tmp", "/tmp", "."}

func demandTempDir() string {
	for _, dir := range demandTempDirs {
		if dir == "" {
			continue
		}
		if info, err := os.Stat(dir); err == nil && info.IsDir() && unix.Access(dir, unix.W_OK|unix.X_OK) == nil {
			return dir
		}
	}
	return ""
}
