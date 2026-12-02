package myce

import "path/filepath"

// QueueStateRoots enumerates the queue startup roots before any writes.
// Defaults are resolved here so install and startup cannot omit an implicit root.
func QueueStateRoots(database, files, joining string, discovery bool) []string {
	if database == "" {
		return []string{files, joining}
	}
	if files == "" {
		files = database + ".files"
	}
	if discovery && joining == "" {
		joining = database + ".joining"
	}
	return []string{filepath.Dir(database), files, joining}
}
