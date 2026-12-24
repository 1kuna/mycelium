package body

import "io/fs"

// A Windows machine serves nobody its files.
func lstat(string) (*Meta, error) { return nil, fs.ErrNotExist }

func alive(int) (bool, error) { return false, fs.ErrNotExist }
