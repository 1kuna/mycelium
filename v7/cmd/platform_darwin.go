package main

import (
	"io"

	"mycelium/v7/install"
	"mycelium/v7/machine"
)

func platformCommand(args []string, stdin io.Reader, stdout io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != machine.Command {
		return false, nil
	}
	return true, machine.Run(args[1:], stdin, stdout, version, install.CheckDedicatedWorkerStopped)
}
