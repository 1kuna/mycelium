package dev

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// A private plan describes one voter. On the issuing side Source is the
// stopped standalone database. The destination never needs that path.
type enrollmentPlan struct {
	Source  string
	Member  uint64
	Voters  [3]uint64
	Cluster [16]byte
	Config  memberConfig
}

// EnrollQueue transfers one online seed to all voters. The operator
// connects each pair of commands over authenticated private pipes.
func EnrollQueue(ctx context.Context, dir, phase string, in io.Reader, out io.Writer) error {
	var target uint64
	if name, id, ok := strings.Cut(phase, "="); ok && name == "issue" {
		var err error
		target, err = strconv.ParseUint(id, 10, 64)
		if err != nil || target == 0 {
			return shared.ErrInvalidBootstrap
		}
		phase = name
	}
	switch phase {
	case "local", "issue", "accept", "copy", "send", "receive":
	default:
		return shared.ErrInvalidBootstrap
	}
	plan, err := readEnrollment(dir)
	if err != nil {
		return err
	}
	c := plan.Config
	e := shared.Enrollment{Voters: plan.Voters, Paths: memberfs.Paths{Queue: filepath.Join(dir, "seed.db"), Log: filepath.Join(dir, "raft.db")}}
	projection := filepath.Join(dir, "projection")
	switch phase {
	case "copy":
		return paged.CopySeed(ctx, projection, filepath.Join(dir, "transfer.db"))
	case "send":
		var base paged.Root
		if err := json.NewDecoder(io.LimitReader(in, 4096)).Decode(&base); err != nil {
			return err
		}
		return paged.SendSeed(ctx, projection, base, out)

	}
	e.Data, err = paged.Open(projection, plan.Cluster, c.Limits)
	if err != nil {
		return err
	}
	defer e.Data.Close()
	c.Seed = e.Data.Current()
	if phase == "receive" {
		if plan.Member == c.StoreMember {
			return shared.ErrInvalidBootstrap
		}
		if err := e.Data.VerifySeedCopy(ctx); err != nil {
			return err
		}
		if err := json.NewEncoder(out).Encode(c.Seed); err != nil {
			return err
		}
		return e.Data.ReceiveSeed(ctx, in)
	}
	if phase == "accept" {
		if plan.Member == c.StoreMember {
			return shared.ErrInvalidBootstrap
		}
		c.Identity, err = e.AcceptRemote(ctx, plan.Member, c.SealKey, in, out)
		if err != nil {
			return err
		}
		return saveDecision(filepath.Join(dir, "member.json"), c)
	}
	if !filepath.IsAbs(plan.Source) || (plan.Member == c.StoreMember && dir != filepath.Join(filepath.Dir(plan.Source), "member")) {
		return shared.ErrInvalidBootstrap
	}
	if info, err := os.Lstat(plan.Source); err != nil || !info.Mode().IsRegular() {
		return errors.Join(err, shared.ErrInvalidBootstrap)
	}
	source, err := store.Open(plan.Source, contract.SystemClock{})
	if err != nil {
		return err
	}
	defer source.Close()
	journal, err := source.StartJournal()
	if err != nil {
		return err
	}
	defer journal.Close()
	inventory, err := os.Open(filepath.Join(dir, "inventory"))
	if err != nil {
		return err
	}
	defer inventory.Close()
	switch phase {
	case "local":
		if c.StoreMember != plan.Member {
			return shared.ErrInvalidBootstrap
		}
		c.Identity, err = e.ProvisionOwner(ctx, journal, plan.Member, inventory)
		if err != nil {
			return err
		}
		return saveDecision(filepath.Join(dir, "member.json"), c)
	case "issue":
		if c.StoreMember != plan.Member || target == c.StoreMember || !slices.Contains(plan.Voters[:], target) {
			return shared.ErrInvalidBootstrap
		}
		seed, err := os.ReadFile(filepath.Join(filepath.Dir(plan.Source), "member", "return.key"))
		if err != nil {
			return err
		}
		if len(seed) != ed25519.SeedSize {
			return shared.ErrInvalidBootstrap
		}
		signer := ed25519.NewKeyFromSeed(seed)
		if !signer.Public().(ed25519.PublicKey).Equal(c.SealKey) {
			return shared.ErrInvalidBootstrap
		}
		_, err = e.ProvisionRemote(ctx, journal, target, inventory, signer, in, out)
		return err
	default:
		return shared.ErrInvalidBootstrap
	}
}

func readEnrollment(dir string) (enrollmentPlan, error) {
	var plan enrollmentPlan
	raw, err := os.ReadFile(filepath.Join(dir, "enrollment.json"))
	if err != nil {
		return plan, err
	}

	if err := json.Unmarshal(raw, &plan); err != nil {
		return plan, err
	}
	c := plan.Config
	if plan.Cluster == [16]byte{} || plan.Member == 0 || !slices.Contains(plan.Voters[:], plan.Member) || !slices.Contains(plan.Voters[:], c.StoreMember) || len(c.SealKey) != ed25519.PublicKeySize {
		return plan, shared.ErrInvalidBootstrap
	}

	return plan, nil
}

// The private staging directory sits beside member. It never selects
// authority on restart. Only an installed member does that.
func (n *QueueNode) followQueue(ctx context.Context, published func() error) error {
	dir := filepath.Join(filepath.Dir(n.cfg.DB), "staging")
	plan, err := readEnrollment(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if plan.Source != n.cfg.DB || !filepath.IsAbs(plan.Source) || plan.Member != plan.Config.StoreMember {
		return shared.ErrInvalidBootstrap
	}
	q, ok := n.Queue.(*core.Queue)
	if !ok {
		return shared.ErrInvalidBootstrap
	}
	j, err := q.StartMigration()
	if err != nil {
		return err
	}
	defer j.Close()
	paths := memberfs.Paths{Queue: filepath.Join(dir, "seed.db"), Log: filepath.Join(dir, "raft.db")}
	if _, err := os.Lstat(paths.Queue); errors.Is(err, os.ErrNotExist) {
		if _, err := j.BackupSeed(ctx, paths); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	seed, err := store.OpenSeedContext(ctx, paths.Queue)
	if err != nil {
		return err
	}
	defer seed.Close()
	projection := filepath.Join(dir, "projection")
	if err := os.Mkdir(projection, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	data, err := paged.Open(projection, plan.Cluster, plan.Config.Limits)
	if err != nil {
		return err
	}
	defer data.Close()
	ready := false
	err = j.FollowSeed(ctx, seed, data, func(root paged.Root) error {
		ready = true
		// Replace a status file atomically so an operator can compare this
		// cursor with the serving queue before starting the transfer.
		raw, err := json.Marshal(root)
		if err != nil {
			return err
		}
		temp := filepath.Join(dir, "cursor.tmp")
		if err := os.WriteFile(temp, raw, 0600); err != nil {
			return err
		}
		if err := os.Rename(temp, filepath.Join(dir, "cursor.json")); err != nil {
			return err
		}
		if published != nil {
			return published()
		}
		return nil
	})

	if !ready || ctx.Err() == nil || !errors.Is(err, context.Canceled) {
		return err
	}
	return finishEnrollment(ctx, dir, plan, j, seed, data)
}

// Only an explicitly armed shutdown finishes the tail. If the copy is
// behind, leave the journal and standalone source available for retry.
func finishEnrollment(ctx context.Context, dir string, plan enrollmentPlan, j *store.Journal, seed *store.DB, data *paged.Store) error {
	var cluster [16]byte
	raw, err := os.ReadFile(filepath.Join(dir, "cutover.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if json.Unmarshal(raw, &cluster) != nil || cluster != plan.Cluster {
		return shared.ErrInvalidBootstrap
	}
	inventory, err := os.Open(filepath.Join(dir, "inventory"))
	if err != nil {
		return err
	}
	defer inventory.Close()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	e := shared.Enrollment{Voters: plan.Voters, Data: data}
	if err := e.Finish(ctx, j, seed, inventory); err != nil {
		return err
	}
	return saveDecision(filepath.Join(dir, "sealed.json"), data.Current())
}
