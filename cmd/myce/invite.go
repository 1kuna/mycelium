package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"mycelium/internal/myce"
)

func inviteCommand(args []string) error {
	f := flag.NewFlagSet("invite", flag.ContinueOnError)
	private := f.Bool("private-file", false, "export a private credential file for the first worker or installs without a signed release; requires --out")
	manifest := f.String("release-manifest", "", "override queue-approved signed release JSON")
	key := f.String("release-key", "", "provisioned public PEM for a manifest override")
	origin := f.String("release-url", "", "trusted publisher HTTPS directory override")
	ca := f.String("release-ca", "", "provisioned publisher CA PEM for a manifest override")
	ttl := f.Duration("expires", 15*time.Minute, "one-time invite lifetime, at most one hour")
	out := f.String("out", "", "optionally save the paste-ready command as a private file")
	identityDir := f.String("identity-dir", "myce.db.joining", "existing queue joining identity directory")
	source := f.String("joining-file", os.Getenv("MYCE_JOINING_FILE"), "existing private invitation (default: installed hypha)")
	address := f.String("queue", os.Getenv("MYCE_QUEUE"), "saved HTTPS queue origin")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *private && *out == "" {
		return errors.New("usage: myce invite [--out FILE] [--joining-file FILE | --identity-dir DIR] [--queue HTTPS_ORIGIN]")
	}
	explicitIdentity := false
	f.Visit(func(flag *flag.Flag) {
		if flag.Name == "identity-dir" {
			explicitIdentity = true
		}
	})
	command, err := myce.IssueInvite(context.Background(), myce.InviteOptions{
		Source: *source, IdentityDir: *identityDir, Address: *address, ExplicitIdentity: explicitIdentity,
		Private: *private, Manifest: *manifest, Key: *key, Origin: *origin, CA: *ca, TTL: *ttl, Out: *out,
	})
	if err != nil {
		return err
	}
	if *private {
		fmt.Println("Transfer the private invitation and myce binary to the new hypha. Then run:")
	}
	fmt.Println(command)
	return nil
}
