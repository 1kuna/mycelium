package main

import (
	"errors"
	"os"
)

func reexec() error {
	return errors.New("Windows upgrades are installed by the Mycelium app while Off")
}

func reexecWithListeners([]*os.File) error { return reexec() }
