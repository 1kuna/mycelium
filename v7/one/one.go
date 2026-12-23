// Package one runs a command as if every attached computer were this one.
//
// Home is where the command was typed. The command itself runs here; each
// program it starts may run here or on an attached computer (package body),
// which sees home's files as they stood when that program started. What it
// wrote is made at home only when it has ended well and everything it read is
// still the same; otherwise it runs again here. So a computer that is slow,
// lost or wrong costs time and nothing else.
package one

import (
	"errors"
	"os"

	"mycelium/v7/client"
)

// inside marks what runs as part of a typed command already.
const inside = "MYCE_TYPED"

// ErrOff: this machine was not told to run typed commands.
var ErrOff = errors.New("typed commands are off on this computer")

func off() bool {
	n, err := client.ReadInstalled("")
	return (err != nil || !n.Commands) && os.Getenv("MYCE_HOST") == "" && os.Getenv(inside) == ""
}
