package shared

import (
	"errors"
	"io"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Seal records the final source facts, membership and private inventory
// before any candidate can consume a member ID.
func Seal(j *store.Journal, cluster string, conf pb.ConfState, inventory io.Reader) error {
	if err := validateMembership(0, conf); err != nil {
		return errors.Join(ErrInvalidBootstrap, err)
	}
	group, err := conf.Marshal()
	if err != nil {
		return err
	}
	return j.Seal(store.Manifest{Cluster: cluster, Membership: group, Inventory: inventory})
}

// Provision verifies the candidate's inventory against the source seal,
// binds the caught-up queue and only then publishes the matching log.
// A failure after binding consumes the ID even if the log never appears.
func Provision(j *store.Journal, paths memberfs.Paths, cluster string, member uint64, conf pb.ConfState, inventory io.Reader) (store.ReplicaID, error) {
	if member == 0 {
		return store.ReplicaID{}, ErrInvalidBootstrap
	}
	if err := validateMembership(member, conf); err != nil {
		return store.ReplicaID{}, errors.Join(ErrInvalidBootstrap, err)
	}
	group, err := conf.Marshal()
	if err != nil {
		return store.ReplicaID{}, err
	}
	id, err := j.ProvisionReplica(paths, member, store.Manifest{Cluster: cluster, Membership: group, Inventory: inventory})
	if err != nil {
		return store.ReplicaID{}, err
	}
	// Use the exact configuration verified above, even if the caller's
	// slices were changed while the inventory was read.
	var sealed pb.ConfState
	if err := sealed.Unmarshal(group); err != nil {
		return store.ReplicaID{}, err
	}
	if err := bootstrapLog(paths, id, sealed); err != nil {
		return store.ReplicaID{}, err
	}
	return id, nil
}
