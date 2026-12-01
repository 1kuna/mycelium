package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
	"mycelium/internal/submission"
)

type profileOverrides = authoring.SubmissionOverrides

func runProfile(ctx context.Context, name string, args []string, itemInputs map[string]string, key, config, joining, address, token string, out, errOut io.Writer, overrides ...profileOverrides) error {
	p, root, data, err := readProfile(name)
	if err != nil {
		return err
	}
	return runPreparedProfile(ctx, root, p, data, args, itemInputs, key, config, joining, address, token, out, errOut, overrides...)
}

// readProfile locates, strictly decodes and validates a profile; run and
// spec check --resolve share it.
func readProfile(name string) (authoring.Profile, string, []byte, error) {
	profile, root, data, err := authoring.ReadProfile(name)
	var invalid *authoring.InvalidProfile
	if errors.As(err, &invalid) {
		err = &exitError{64, err}
	}
	return profile, root, data, err
}

func runPreparedProfile(ctx context.Context, root string, p authoring.Profile, data []byte, args []string, itemInputs map[string]string, key, config, joining, address, token string, out, errOut io.Writer, overrides ...profileOverrides) error {
	options := submission.Options{
		Root: root, Profile: p, Recipe: data, Args: args, Inputs: itemInputs, Key: key,
		Authority: myce.ClientAuthority{Config: config, Joining: joining},
		Address:   address, Token: token,
	}
	if len(overrides) > 0 {
		options.Overrides = overrides[0]
	}
	receipt, err := submission.Run(ctx, options, errOut)
	if receipt != nil {
		writeErr := json.NewEncoder(out).Encode(receipt)
		if err == nil {
			err = writeErr
		}
	}
	if err != nil || options.Overrides.Foreground {
		return err
	}
	switch receipt.Status {
	case "queued", "running", "stopping", "paused":
		fmt.Fprintf(errOut, "wake: myce wait %s\n", receipt.JobID)
	}
	return nil
}
