package localfs

import "io/fs"

// Permissions say nothing here of who may look into a folder.
func owner(fs.FileInfo) int { return -1 }
