// Package wsl runs the Linux runtime inside one dedicated distro. The
// Windows worker owns queue contact, custody on disk, staging and delivery.
package wsl

import (
	"time"

	"mycelium/v7/contract"
)

const (
	Command = "_wsl-bridge"
	Mount   = "/mnt/mycelium"
	RAMPool = "wsl-ram"
	Binary  = "/usr/local/libexec/myce"
)

type Begin struct {
	ID   string
	Spec contract.ProcessSpec
}

type Confirm struct {
	ID     string
	Commit bool
}

type Resume struct {
	ID      string
	Custody contract.Custody
}

type Control struct {
	ID, Action string
	Background bool
}

type Reading struct {
	Attempt  contract.AttemptReading
	Started  time.Time
	LiveTree bool
}

type Guest struct {
	Memory  contract.Pool
	Device  *contract.Device
	VRAM    contract.Pool
	Sandbox []string
}
