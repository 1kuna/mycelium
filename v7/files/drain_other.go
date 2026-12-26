//go:build !linux

package files

import "os"

func writebackRange(*os.File, int64, int64) error { return nil }

func dropCached(*os.File, int64, int64) {}

func readAhead(*os.File, bool) {}
