package main

import (
	"errors"
	"os"
)

func inheritedFile(int) *os.File { return nil }

func reexec() error {
	return errors.New("Windows upgrades are installed by the Mycelium app while Off")
}
