package author

import "io/fs"

func systemFile(fs.FileInfo) bool { return false }
