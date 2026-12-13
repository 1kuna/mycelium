//go:build !linux

package plantrace

import "os"

func Open(string) (*os.File, error) { return nil, os.ErrInvalid }
