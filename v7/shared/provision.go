package shared

import (
	"context"
	"encoding/hex"

	"errors"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Seal records the final source facts, membership and private inventory
// before any candidate can consume a member ID.
func Seal(j *store.Journal, cluster string, conf pb.ConfState, inventory io.Reader) error {
	if err := validateMembership(0, conf); err != nil {
		return membershipHold(err)
	}
	group, err := conf.Marshal()
	if err != nil {
		return err
	}
	return j.Seal(store.Manifest{Cluster: cluster, Membership: group, Inventory: inventory})
}

// Provision verifies the candidate's inventory against the source seal,
// stages the log under its bootstrap lock, then binds the caught-up queue
// and publishes the matching log under that same lock.
// A failure after binding consumes the ID even if the log never appears.
func Provision(j *store.Journal, paths memberfs.Paths, cluster string, member uint64, conf pb.ConfState, inventory io.Reader) (store.ReplicaID, error) {
	if member == 0 {
		return store.ReplicaID{}, membershipHold(errors.New("missing local member ID"))
	}
	if err := validateMembership(member, conf); err != nil {
		return store.ReplicaID{}, membershipHold(err)
	}
	group, err := conf.Marshal()
	if err != nil {
		return store.ReplicaID{}, err
	}
	// Use the exact configuration verified above, even if the caller's
	// slices were changed while the inventory was read.
	var sealed pb.ConfState
	if err := sealed.Unmarshal(group); err != nil {
		return store.ReplicaID{}, err
	}
	return j.ProvisionReplica(paths, member, store.Manifest{Cluster: cluster, Membership: group, Inventory: inventory}, publishLog(paths, sealed))
}

func publishLog(paths memberfs.Paths, sealed pb.ConfState) store.PublishLog {
	return func(root *os.Root, id store.ReplicaID, bind func() error) error {
		return withBootstrapLock(root, filepath.Base(paths.Log), (*os.File).Sync, func(stage logStage) error {
			return stage.publish(id, sealed, (*os.File).Sync, memberfs.MarkAttempt, bind)
		})
	}

}

// Enrollment binds the same three voters and inventory to each seed.
// Each candidate consumes a separate pin and log identity.
type Enrollment struct {
	Voters [3]uint64
	Paths  memberfs.Paths
	Data   *paged.Store
}

func (e Enrollment) manifest(member uint64, inventory io.Reader) (store.Manifest, pb.ConfState, error) {
	conf := pb.ConfState{Voters: e.Voters[:]}
	if err := validateMembership(member, conf); err != nil {
		return store.Manifest{}, conf, membershipHold(err)
	}
	root := e.Data.Current()
	if root.Index != Genesis || root.Term != 1 {
		return store.Manifest{}, conf, ErrInvalidBootstrap
	}
	group, err := conf.Marshal()
	return store.Manifest{Cluster: hex.EncodeToString(root.Cluster[:]), Membership: group, Inventory: inventory}, conf, err
}

func (e Enrollment) Seal(ctx context.Context, j *store.Journal, inventory io.Reader) error {
	m, _, err := e.manifest(0, inventory)
	if err != nil {
		return err
	}
	return j.SealProjection(ctx, e.Paths, m, e.Data)
}

func (e Enrollment) Provision(ctx context.Context, j *store.Journal, member uint64, inventory io.Reader) (store.ReplicaID, error) {
	m, conf, err := e.manifest(member, inventory)
	if err != nil {
		return store.ReplicaID{}, err
	}
	if member == 0 {
		return store.ReplicaID{}, ErrInvalidBootstrap
	}
	return j.ProvisionProjection(ctx, e.Paths, member, m, e.Data, publishLog(e.Paths, conf))
}
