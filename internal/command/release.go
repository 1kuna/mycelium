package command

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/release"
)

func version(args []string) error {
	f := flag.NewFlagSet("version", flag.ContinueOnError)
	v := f.String("expect-version", "", "require this release version")
	goos := f.String("expect-os", "", "require this operating system")
	arch := f.String("expect-arch", "", "require this architecture")
	start := f.String("expect-start-gate", "", "require this launch protocol")
	attempt := f.String("expect-attempt-protocol", "", "require this attempt protocol")
	native := f.Bool("require-native-sensing", false, "require native owner signals on macOS")
	f.Bool("json", false, "print version as JSON")
	if err := parseExactArgs(f, args, 0, "version accepts flags only"); err != nil {
		return err
	}
	info := myce.Version()
	if *v != "" && info.Version != *v || *goos != "" && info.OS != *goos || *arch != "" && info.Arch != *arch || *start != "" && info.StartGate != *start || *attempt != "" && info.AttemptProtocol != *attempt || *native && info.OS == "darwin" && !info.NativeSensing {
		return errors.New("release version, target or native sensing mismatch")
	}
	return json.NewEncoder(os.Stdout).Encode(info)
}
func releaseCommand(ctx context.Context, std stdio, args []string) error {
	if len(args) > 0 && args[0] == "approve" {
		return releaseApprove(ctx, std, args[1:])
	}
	if len(args) == 1 && args[0] == "build-targets" {
		for _, target := range myce.ReleaseTargets {
			cgo := 0
			if target.NativeSensing {
				cgo = 1
			}
			fmt.Fprintf(std.Out, "%s %s %d\n", target.OS, target.Arch, cgo)
		}
		return nil
	}
	if len(args) == 0 || args[0] != "manifest" {
		return errors.New("usage: myce release manifest --dir DIR --version VERSION --commit COMMIT --assembly-receipt FILE --assembly-sha256 SHA256 --signing-key PRIVATE_PEM\n       myce release approve VERSION [--config CONFIG] [--allow-downgrade] [--verify-only]\n       myce release approve --release-manifest FILE --release-key PUBLIC_PEM --release-url HTTPS_DIRECTORY [--release-ca PUBLIC_PEM] [--config CONFIG] [--allow-downgrade] [--verify-only]")
	}
	f := flag.NewFlagSet("release manifest", flag.ContinueOnError)
	f.SetOutput(std.Err)
	dir := f.String("dir", "", "release artifacts directory")
	version := f.String("version", "", "release version")
	key := f.String("signing-key", "", "private Ed25519 PKCS8 PEM")
	receipt := f.String("assembly-receipt", "", "verified assembly receipt")
	receiptHash := f.String("assembly-sha256", "", "independently retained assembly receipt SHA-256")
	commit := f.String("commit", "", "expected assembly source commit")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 || *dir == "" || *key == "" {
		return errors.New("release directory and signing key required")
	}
	return release.WriteManifest(*dir, *version, *key, *commit, *receipt, *receiptHash)
}

func releaseApprove(ctx context.Context, std stdio, args []string) error {
	f, authority := newFlags(std, "release approve")
	manifest := f.String("release-manifest", "", "signed release JSON, for publisher provisioning or key rotation")
	key := f.String("release-key", "", "publisher Ed25519 public key PEM, for provisioning or rotation")
	origin := f.String("release-url", "", "publisher HTTPS directory, for provisioning or rotation")
	ca := f.String("release-ca", "", "publisher CA PEM with --release-url (default ordinary HTTPS trust)")
	verifyOnly := f.Bool("verify-only", false, "verify the signed release without approving it")
	force := f.Bool("allow-downgrade", false, "explicitly replace an equal or older default approval")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	// Bound each admin HTTP transaction, including an unavailable queue. Retrying
	// after a lost response is safe because identical approvals are idempotent.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// Without trust flags, the queue's approved release names the publisher
	// directory and key; the flags provision or rotate them.
	provisioned := *manifest == "" && *key == "" && *origin == "" && *ca == ""
	if !(provisioned && f.NArg() == 1 || f.NArg() == 0 && *manifest != "" && *key != "" && *origin != "") {
		return errors.New("usage: myce release approve VERSION, or with --release-manifest, --release-key and --release-url")
	}
	var approval myce.EnrollmentReleaseApproval
	var err error
	version := f.Arg(0)
	if !provisioned {
		if approval, version, err = release.ReadApproval(*manifest, *key, *origin, *ca, *force); err != nil {
			return err
		}
		if *verifyOnly {
			return json.NewEncoder(std.Out).Encode(map[string]string{"verified_version": version, "origin": approval.Origin})
		}
	}
	client, err := authority.owner()
	if err != nil {
		return err
	}
	defer closeClient(client)
	if provisioned {
		var current myce.EnrollmentRelease
		if err = client.Call(ctx, "GET", "/api/invites/release", nil, &current); err != nil {
			return err
		}
		if approval, err = release.FetchApproval(ctx, current, version, *force); err != nil {
			return err
		}
		if *verifyOnly {
			return json.NewEncoder(std.Out).Encode(map[string]string{"verified_version": version, "origin": approval.Origin})
		}
	}
	if err = client.Call(ctx, "POST", "/api/invites/release", approval, nil); err != nil {
		return err
	}
	return json.NewEncoder(std.Out).Encode(map[string]string{"approved_version": version, "origin": approval.Origin})
}
