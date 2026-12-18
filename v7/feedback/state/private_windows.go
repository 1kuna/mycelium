package state

import "mycelium/v7/localfs"

func protectDir(dir string) error { return localfs.ProtectWindowsData(dir) }
