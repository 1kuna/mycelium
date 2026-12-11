//go:build !darwin && !linux

package env

import "io/fs"

func imageRegularFile(fs.FileInfo) bool { return false }
