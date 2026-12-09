package main

import (
	"errors"
	"io"

	"mycelium/v7/wsl"
)

func platformCommand(args []string, in io.Reader, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != wsl.Command {
		return false, nil
	}
	if len(args) == 2 {
		switch args[1] {
		case "serve":
			return true, wsl.Serve()
		case "connect":
			return true, wsl.Connect(in, out)
		}
	}
	return true, errors.New("a WSL bridge mode is required")
}
