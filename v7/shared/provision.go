package shared

import (
	"errors"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/internal/memberfs"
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
	publish := func(root *os.Root, id store.ReplicaID, bind func() error) error {
		return withBootstrapLock(root, filepath.Base(paths.Log), (*os.File).Sync, func(stage logStage) error {
			return stage.publish(id, sealed, (*os.File).Sync, memberfs.MarkAttempt, bind)
		})
	}
	return j.ProvisionReplica(paths, member, store.Manifest{Cluster: cluster, Membership: group, Inventory: inventory}, publish)
}
