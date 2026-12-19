package core

import "os"

// Both SQLite and os.TempDir use the Windows temporary directory.
func demandTempDir() string { return os.TempDir() }
