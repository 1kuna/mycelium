package dev

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/feedback"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/shared"
)

type memberRoutes struct {
	member          *core.Member
	local, storage  uint64
	listen          string
	identity        *tls.Config
	peers           map[uint64]*memberPeer
	handlerInternal http.Handler
	release         *install.Self
}

type memberPeer struct {
	target    *url.URL
	transport *http.Transport
}

func newMemberRoutes(file memberConfig, c shared.MemberConfig) (*memberRoutes, error) {
	clients := x509.NewCertPool()
	r := &memberRoutes{local: c.Member, storage: file.StoreMember, listen: file.APIListen, peers: map[uint64]*memberPeer{}}
	for i, p := range c.Peers {
		clients.AddCert(p.Certificate)
		roots := x509.NewCertPool()
		roots.AddCert(p.Certificate)
		addr := file.Peers[i].APIAddress
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, err
		}
		r.peers[p.Member] = &memberPeer{target: &url.URL{Scheme: "https", Host: addr},
			transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13,
				Certificates: []tls.Certificate{c.Identity}, RootCAs: roots, ServerName: shared.PeerName(c.Seed.Cluster, p.Member)},
				DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext, TLSHandshakeTimeout: 3 * time.Second, IdleConnTimeout: time.Minute}}
	}
	if r.listen == "" || r.remoteStore() && r.peers[r.storage] == nil {
		return nil, shared.ErrInvalidBootstrap
	}
	r.identity = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{c.Identity}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients}
	return r, nil
}

func (r *memberRoutes) remoteStore() bool { return r.local != r.storage }

func (r *memberRoutes) serve(ctx context.Context) error {
	l, err := tls.Listen("tcp", r.listen, r.identity)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: r.handlerInternal, ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	defer func() {
		for _, p := range r.peers {
			p.transport.CloseIdleConnections()
		}
	}()
	err = srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Forward once, before consuming the body. Only a local leader serves
// queue operations. Upload offsets and blob names belong to one store.
func (r *memberRoutes) handler(n *QueueNode, h http.Handler) http.Handler {
	internal := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/internal/release" && req.Method == "POST" && r.release != nil {
			n.releaseRPC(w, req)
			return
		}
		if req.Header.Get("X-Queue-Internal") == "file" && req.Method == "POST" && req.URL.Path == "/internal/file" {
			n.fileRPC(w, req)
			return
		}
		if r.destination(req) != r.local {
			http.Error(w, "queue election", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, req)
	})
	r.handlerInternal = internal
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		to := r.destination(req)
		if to == r.local {
			h.ServeHTTP(w, req)
			return
		}
		p := r.peers[to]
		if p == nil {
			http.Error(w, "queue election", http.StatusServiceUnavailable)
			return
		}
		proxy := httputil.ReverseProxy{Transport: p.transport, Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.Header.Del("X-Queue-Internal")
			pr.SetURL(p.target)
			pr.SetXForwarded() // the file index records where a worker reports from
		}}
		proxy.ServeHTTP(w, files.AwaitUpload(req))
	})
}

func (r *memberRoutes) destination(req *http.Request) uint64 {
	switch {
	case req.URL.Path == "/api/ping":
		return r.local
	case strings.HasPrefix(req.URL.Path, "/api/files/"), req.URL.Path == feedback.Path:
		return r.storage
	default:
		leader := r.member.Leader()
		if leader == r.local && r.member.LeaderTerm() == 0 {
			return 0
		}
		return leader
	}
}

type fileCall struct {
	Target                 core.SweepTarget
	Method                 string
	Ref                    contract.FileRef
	Spec                   *contract.Spec
	Machine, Stage, Remedy string
	Bytes                  uint64
}
type fileResult struct {
	Found    bool
	Findings []*contract.APIError
}

func (n *QueueNode) fileRPC(w http.ResponseWriter, req *http.Request) {
	var in fileCall
	if json.NewDecoder(http.MaxBytesReader(w, req.Body, 64<<20)).Decode(&in) != nil {
		http.Error(w, "invalid file call", 400)
		return
	}
	out, err := n.handleFile(req.Context(), in)
	if err != nil {
		var api *contract.APIError
		if !errors.As(err, &api) {
			http.Error(w, "storage unavailable", 503)
			return
		}
		out.Findings = []*contract.APIError{api}
	}
	json.NewEncoder(w).Encode(out)
}

func (n *QueueNode) handleFile(ctx context.Context, in fileCall) (out fileResult, err error) {
	if in.Method != "inputs" && in.Method != "refusal" && in.Method != "expired" && !in.Ref.Valid() {
		return out, shared.ErrUnavailable
	}
	switch in.Method {
	case "check":
		out.Found, err = n.routes.member.CheckRemoval(ctx, in.Target)
	case "expired":
		member, ok := n.Queue.(*core.Member)
		if !ok || !contract.ValidSHA(in.Ref.SHA256) {
			return out, shared.ErrUnavailable
		}
		out.Found, err = member.FileExpired(ctx, in.Ref.SHA256)
	case "stored":
		err = n.Queue.FileStored(ctx, in.Ref)
	case "reused":
		out.Found, err = n.Queue.FileReused(ctx, in.Ref)
	case "refusal":
		err = n.Queue.RecordStoreRefusal(in.Machine, in.Stage, in.Remedy, in.Bytes)
	default:
		if n.routes.remoteStore() {
			return out, shared.ErrUnavailable
		}
		switch in.Method {
		case "stat":
			out.Found, err = n.Blobs.Stat(ctx, in.Ref)
		case "verify-checkpoint":
			out.Found, err = n.Blobs.VerifyCheckpoint(ctx, in.Ref)
		case "remove":
			if in.Ref != in.Target.Ref {
				return out, shared.ErrUnavailable
			}
			err = n.removeLocal(ctx, in.Target)
		case "inputs":
			if in.Spec == nil {
				return out, shared.ErrUnavailable
			}
			for _, finding := range n.inputs(ctx, *in.Spec) {
				var api *contract.APIError
				if !errors.As(finding, &api) {
					return out, finding
				}
				out.Findings = append(out.Findings, api)
			}
		default:
			err = shared.ErrUnavailable
		}
	}
	return
}

func (r *memberRoutes) call(ctx context.Context, to uint64, in fileCall) (out fileResult, err error) {
	p := r.peers[to]
	if p == nil {
		return out, shared.ErrUnavailable
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", p.target.String()+"/internal/file", bytes.NewReader(raw))
	if err != nil {
		return out, err
	}
	req.Header.Set("X-Queue-Internal", "file")
	res, err := p.transport.RoundTrip(req)
	if err != nil {
		return out, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return out, shared.ErrUnavailable
	}
	if err = json.NewDecoder(res.Body).Decode(&out); err == nil && in.Method != "inputs" && len(out.Findings) > 0 {
		err = out.Findings[0]
	}
	return
}

func (n *QueueNode) publishFile(ctx context.Context, in fileCall) (bool, error) {
	var out fileResult
	var err error
	if r := n.routes; r != nil && r.member.LeaderTerm() == 0 {
		out, err = r.call(ctx, r.member.Leader(), in)
	} else {
		out, err = n.handleFile(ctx, in)
	}
	return out.Found, err
}

func (r *memberRoutes) checkInputs(ctx context.Context, s contract.Spec) []error {
	result, err := r.call(ctx, r.storage, fileCall{Method: "inputs", Spec: &s})
	if err != nil {
		return []error{err}
	}
	var findings []error
	for _, f := range result.Findings {
		findings = append(findings, f)
	}
	return findings
}

type remoteBlobs struct {
	contract.Blobs
	routes *memberRoutes
}

func (b remoteBlobs) Stat(ctx context.Context, ref contract.FileRef) (bool, error) {
	result, err := b.routes.call(ctx, b.routes.storage, fileCall{Method: "stat", Ref: ref})
	return result.Found, err
}

func (b remoteBlobs) VerifyCheckpoint(ctx context.Context, ref contract.FileRef) (bool, error) {
	result, err := b.routes.call(ctx, b.routes.storage, fileCall{Method: "verify-checkpoint", Ref: ref})
	return result.Found, err
}

func (n *QueueNode) removeFenced(ctx context.Context, target core.SweepTarget) error {
	if r := n.routes; r != nil && r.remoteStore() {
		_, err := r.call(ctx, r.storage, fileCall{Method: "remove", Target: target, Ref: target.Ref})
		return err
	}
	return n.removeLocal(ctx, target)
}

func (n *QueueNode) removeLocal(ctx context.Context, target core.SweepTarget) error {
	return n.store.RemoveGuarded(ctx, target.Ref, func() (bool, error) {
		if r := n.routes; r != nil && r.member.LeaderTerm() == 0 {
			result, err := r.call(ctx, r.member.Leader(), fileCall{Method: "check", Ref: target.Ref, Target: target})
			return result.Found, err
		}
		return n.Queue.(*core.Member).CheckRemoval(ctx, target)
	})
}
