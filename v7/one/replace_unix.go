//go:build unix && !linux

package one

import "syscall"

func replace(path string, args, env []string) (int, error) {
	return 126, syscall.Exec(path, args, env)
}
