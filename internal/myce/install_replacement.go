package myce

import (
	"context"

	"mycelium/internal/installation"
)

// replacementManager binds the manager to the same effective-definition
// policy as the saved runtime settings. In particular, an ExecStart override
// may use the installed-service wrapper and equivalent duration spellings.
func replacementManager(c ServiceConfig, command installation.Command, retired ...string) installation.UserManager {
	return installation.UserManager{
		Command: command,
		CheckDropIns: func(ctx context.Context) error {
			return validateInstallDropIns(ctx, c, command, retired...)
		},
	}
}
