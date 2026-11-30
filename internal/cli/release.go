package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/release"
)

func (a CLI) version(_ context.Context, args []string) error {
	f := flag.NewFlagSet("version", flag.ContinueOnError)
	f.SetOutput(a.Err)
	v := f.String("expect-version", "", "require this release version")
	goos := f.String("expect-os", "", "require this operating system")
	arch := f.String("expect-arch", "", "require this architecture")
	start := f.String("expect-start-gate", "", "require this launch protocol")
	attempt := f.String("expect-attempt-protocol", "", "require this attempt protocol")
	native := f.Bool("require-native-sensing", false, "require native owner signals on macOS")
	f.Bool("json", false, "print version as JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("version accepts flags only")
	}
	info := myce.Version()
	if *v != "" && info.Version != *v || *goos != "" && info.OS != *goos || *arch != "" && info.Arch != *arch || *start != "" && info.StartGate != *start || *attempt != "" && info.AttemptProtocol != *attempt || *native && info.OS == "darwin" && !info.NativeSensing {
		return errors.New("release version, target or native sensing mismatch")
	}
	return json.NewEncoder(a.Out).Encode(info)
}
func (a CLI) release(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "approve" {
		return a.releaseApprove(ctx, args[1:])
	}
	if len(args) == 1 && args[0] == "targets" {
		return json.NewEncoder(a.Out).Encode(myce.ReleaseTargets)
	}
	if len(args) == 1 && args[0] == "build-targets" {
		for _, target := range myce.ReleaseTargets {
			cgo := 0
			if target.NativeSensing {
				cgo = 1
			}
			fmt.Fprintf(a.Out, "%s %s %d\n", target.OS, target.Arch, cgo)
		}
		return nil
	}
	if len(args) == 0 || args[0] != "manifest" {
		return errors.New("usage: myce release manifest --dir DIR --version VERSION --signing-key PRIVATE_PEM [--assembly-receipt FILE --assembly-sha256 SHA256 --commit COMMIT]\n       myce release approve --release-manifest FILE --release-key PUBLIC_PEM --release-url HTTPS_DIRECTORY [--config CONFIG] [--release-ca PUBLIC_PEM] [--allow-downgrade] [--verify-only]")
	}
	f := flag.NewFlagSet("release manifest", flag.ContinueOnError)
	f.SetOutput(a.Err)
	dir := f.String("dir", "", "release artifacts directory")
	version := f.String("version", "", "release version")
	key := f.String("signing-key", "", "private Ed25519 PKCS8 PEM")
	receipt := f.String("assembly-receipt", "", "verified assembly receipt (avoids executing Darwin)")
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

func (a CLI) releaseApprove(ctx context.Context, args []string) error {
	f, authority := a.flags("release approve")
	authority.Owner = true
	manifest := f.String("release-manifest", "", "signed enrollment release JSON")
	key := f.String("release-key", "", "independently provisioned publisher Ed25519 public key PEM")
	origin := f.String("release-url", "", "trusted publisher HTTPS directory")
	ca := f.String("release-ca", "", "provisioned publisher CA PEM (default ordinary HTTPS trust)")
	verifyOnly := f.Bool("verify-only", false, "verify signature, manifest and public trust without contacting the queue")
	force := f.Bool("allow-downgrade", false, "explicitly replace an equal or older default approval")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *manifest == "" || *key == "" || *origin == "" {
		return errors.New("release approve requires --release-manifest, --release-key and --release-url")
	}
	approval, version, err := release.ReadApproval(*manifest, *key, *origin, *ca, *force)
	if err != nil {
		return err
	}
	if *verifyOnly {
		return json.NewEncoder(a.Out).Encode(map[string]string{"verified_version": version, "origin": approval.Origin})
	}
	client, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer client.close()
	// Bound one admin HTTP transaction, including an unavailable queue. Retrying
	// after a lost response is safe because identical approvals are idempotent.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err = client.Call(ctx, "POST", "/api/invites/release", approval, nil); err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(map[string]string{"approved_version": version, "origin": approval.Origin})
}
