//go:build !darwin && !linux

package bytestore

import "os"

// clone is nil where no copy-on-write call is known: imports copy instead.
var clone func(root *os.Root, name string, src *os.File) error
