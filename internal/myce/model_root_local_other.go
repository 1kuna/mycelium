//go:build !darwin && !linux

package myce

func modelRootLocalFilesystem(string) bool { return false }
func modelRootLocalFD(int) bool            { return false }
