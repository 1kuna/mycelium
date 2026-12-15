package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func (n *QueueNode) ConfigureRelease(self *install.Self) {
	if r := n.routes; r != nil {
		r.release = self
		self.Followers = r.rollFollowers
	}
}

type voterUpdate struct {
	Term, Index uint64
	Version     string
	Activate    bool
}

// Use the existing mutually authenticated voter channel. The request
// carries no publisher, key or executable. Read those from local consensus.
func (n *QueueNode) releaseRPC(w http.ResponseWriter, req *http.Request) {
	r := n.routes
	ctx := req.Context()
	var in voterUpdate
	if req.Header.Get("X-Queue-Internal") != "release" || json.NewDecoder(http.MaxBytesReader(w, req.Body, 4096)).Decode(&in) != nil {
		http.Error(w, "invalid release request", 400)
		return
	}
	leader := r.member.Leader()
	current := func() bool {
		root := n.data.Current()
		return leader != 0 && leader != r.local && leader == r.member.Leader() && root.Term == in.Term &&
			req.TLS.PeerCertificates[0].VerifyHostname(shared.PeerName(root.Cluster, leader)) == nil
	}
	if n.data.AwaitIndex(ctx, in.Index) != nil || !current() {
		http.Error(w, "queue election", 503)
		return
	}
	if !in.Activate || in.Version == r.release.Running {
		json.NewEncoder(w).Encode(r.release.Running)
		return
	}
	var raw bytes.Buffer
	err := n.data.ReadControl(ctx, func(v *paged.View) error {
		_, err := store.PagedGet(v, store.Settings, contract.SettingRelease, &raw)
		return err
	})
	if err != nil || r.release.InstallFollower(ctx, raw.Bytes(), in.Version, current) != nil {
		http.Error(w, "voter could not install approved release", 409)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	http.NewResponseController(w).Flush()
	r.release.Restart()
}

func (p *memberPeer) release(ctx context.Context, in voterUpdate) (string, error) {
	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, "POST", p.target.String()+"/internal/release", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("X-Queue-Internal", "release")
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted && in.Activate {
		return "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", errors.New(resp.Status)
	}
	var version string
	err = json.NewDecoder(resp.Body).Decode(&version)
	return version, err
}

// A read barrier followed by both applied-index proofs precedes every
// restart. Wait for the returning voter to apply a new barrier before
// touching its sibling. The leader goes last, leaving two updated voters.
func (r *memberRoutes) rollFollowers(ctx context.Context, version string) error {
	term := r.member.LeaderTerm()
	lead, err := r.member.Leadership(term)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(lead, cancel)
	defer stop()
	var returning uint64
	for {
		root, err := r.member.Barrier(ctx, term)
		if err != nil {
			return err
		}
		in := voterUpdate{Term: term, Index: root.Index, Version: version}
		var next uint64
		for id, peer := range r.peers {
			running, err := peer.release(ctx, in)
			if id == returning && (err != nil || running != version) {
				next = returning
				break
			}
			if err != nil {
				return fmt.Errorf("voter %d unavailable: %w", id, err)
			}
			if running != version {
				next = id
			}
		}
		if next == 0 {
			return ctx.Err()
		}
		if next != returning {
			in.Activate = true
			if _, err := r.peers[next].release(ctx, in); err != nil {
				return fmt.Errorf("voter %d activation: %w", next, err)
			}
			returning = next
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(tickEvery):
		}
	}
}
