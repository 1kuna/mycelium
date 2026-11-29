package myce

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const fleetAuthorizePath = "/api/fleet/authorize"

func logFleetAuthorizationDecision(r *http.Request, proof *FleetRuntimeProof, err error) {
	if r.Method != http.MethodGet || r.URL.Path != fleetAuthorizePath {
		return
	}
	caller := "active"
	if e := r.Context().Err(); e != nil {
		caller = ClientErrorCause(e)
	}
	log.Printf("event=fleet_authorization side=queue cause=%q caller=%s", fleetAuthorizationCause(err, proof, r.URL.Query().Get("session")), caller)
}

func (a API) registerFleetUpgrade(mux *requestMux) {
	a.registerProductionLeases(mux)
	mux.HandleFunc("POST /api/fleet/upgrade", func(w http.ResponseWriter, r *http.Request) {
		var request FleetUpgradeRequest
		if !decode(w, r, &request) {
			return
		}
		out, err := a.Queue.StartFleetUpgrade(request, r.Context())
		respond(w, out, err)
	})
	mux.HandleFunc("POST /api/fleet/upgrade/checkpoint", func(w http.ResponseWriter, r *http.Request) {
		var request FleetCheckpointRequest
		if !decode(w, r, &request) {
			return
		}
		out, err := a.Queue.CheckpointFleetUpgrade(request, r.Context())
		respond(w, out, err)
	})
	mux.HandleFunc("GET /api/fleet/publisher", func(w http.ResponseWriter, r *http.Request) {
		requestUnlock1 := requestReadLock(r.Context(), &a.Queue.mu)
		key := bytes.Clone(a.Queue.s.EnrollmentReleaseKey)
		requestUnlock1()
		w.Header().Set("Cache-Control", "no-store")
		respond(w, struct {
			PublicKey []byte `json:"public_key"`
		}{key}, nil)
	})
	// Current workers fetch only when their check-in reply says an instruction
	// may be waiting (plus once at start); the queue's own runtime only in its
	// queue_update phase. Previous-release workers poll every heartbeat.
	mux.HandleFunc("GET /api/fleet/instruction", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		var out FleetUpdateInstruction
		unlock := requestReadLock(r.Context(), &a.Queue.mu)
		inactive := a.Queue.s.FleetUpgrade == nil || a.Queue.s.FleetUpgrade.State != "running"
		unlock()
		w.Header().Set("Cache-Control", "no-store")
		if inactive && v.Get("operation") == "" {
			// Expected only once per worker start; anything more is a caller
			// polling without the check-in gate (#1393).
			log.Printf("event=fleet_instruction_idle_request caller=%s host=%q machine=%q", fleetInstructionCaller(v), v.Get("host"), v.Get("machine"))
			respond(w, out, nil)
			return
		}
		// The selection and drain run in the same transaction as the answer.
		err := a.Queue.updateRequest(r.Context(), func() error {
			a.Queue.maintain()
			var e error
			out, e = a.Queue.fleetInstruction(v.Get("host"), v.Get("machine"), v.Get("session"))
			// A helper asking about its own operation learns when it is obsolete.
			if operation := v.Get("operation"); e == nil && operation != "" && out.Operation != operation {
				u := a.Queue.s.FleetUpgrade
				if u == nil || u.State != "running" || u.Operation != operation {
					e = fleetError("fleet_instruction_stale")
				}
			}
			return e
		}, &queueUpdateTiming{measureWriter: true})
		respond(w, out, err)
	})
	mux.HandleFunc("GET "+fleetAuthorizePath, func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		var proof *FleetRuntimeProof
		// Authorization changes no state. Do not queue a writer or persist
		// accounting just to read the operation and clone its runtime proof.
		// Keep the decision and proof in one read section; encode after unlock.
		unlock := requestReadLock(r.Context(), &a.Queue.mu)
		err := func() error {
			if a.Queue.stopping.Load() {
				return queueStopping()
			}
			u := a.Queue.s.FleetUpgrade
			revision, e := strconv.Atoi(v.Get("revision"))
			if e != nil || u == nil || revision != u.Revision {
				return fleetError("fleet_instruction_stale")
			}
			if e := a.Queue.authorizeFleetUpdate(v.Get("operation"), v.Get("host"), v.Get("machine"), v.Get("session")); e != nil {
				return e
			}
			if v.Get("machine") == "@queue" {
				proof = cloneFleetProof(a.Queue.fleetQueue.Proof)
			} else if m := a.Queue.s.Machines[v.Get("machine")]; m != nil {
				proof = cloneFleetProof(m.Fleet)
			}
			return nil
		}()
		unlock()
		// Older helpers collapse transport/HTTP/proof failures to one code.
		// Retain the queue's decision independently of the helper version, and
		// record caller cancellation without claiming the answer was delivered.
		logFleetAuthorizationDecision(r, proof, err)
		respond(w, proof, err)
	})
	mux.HandleFunc("POST /api/fleet/ack", func(w http.ResponseWriter, r *http.Request) {
		var ack FleetUpgradeAck
		if !decode(w, r, &ack) {
			return
		}
		respond(w, map[string]bool{"ok": true}, a.Queue.AckFleetUpgrade(ack, r.Context()))
	})
	mux.HandleFunc("GET /api/fleet/artifact", a.fleetArtifact)
}

// Authenticated control-path proxy. The worker independently verifies the frozen
// Ed25519 envelope and streamed hash/size. No fleet credential leaves the queue.
func (a API) fleetArtifact(w http.ResponseWriter, r *http.Request) {
	q := a.Queue
	unlockRequest := requestReadLock(r.Context(), &q.mu)
	u := q.s.FleetUpgrade
	var release EnrollmentRelease
	var artifact ReleaseArtifact
	valid := false
	if u != nil && u.State == "running" && u.Operation == r.URL.Query().Get("operation") {
		release = cloneFleetRelease(u.Release)
		for _, v := range release.Manifest.Artifacts {
			if v.File == r.URL.Query().Get("target") {
				artifact = v
				valid = true
				break
			}
		}
	}
	unlockRequest()
	if !valid {
		respond(w, nil, fleetError("fleet_artifact_stale"))
		return
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	if release.CACert != "" {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM([]byte(release.CACert))
		transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(release.Origin, "/")+"/"+artifact.File, nil)
	if err != nil {
		respond(w, nil, fleetError("fleet_artifact_unavailable"))
		return
	}
	response, err := client.Do(req)
	if err != nil {
		respond(w, nil, fleetError("fleet_artifact_unavailable"))
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		respond(w, nil, fleetError("fleet_artifact_unavailable"))
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = io.Copy(w, io.LimitReader(response.Body, artifact.Size+1))
}

// Workers that see this protocol in the check-in reply fetch their instruction
// only while FleetInstructionWaiting is set, instead of on every heartbeat.
const fleetInstructionProtocol = "fleet-instruction-waiting-v1"

// q.mu held, after maintenance. fleetInstruction can only return work for the
// active host of a running upgrade, so only that host's workers need to ask.
// The instruction request itself keeps every proof, custody and session fence.
func (q *Queue) fleetInstructionWaiting(host string) bool {
	u, h := q.s.FleetUpgrade, q.fleetActiveHost()
	return u != nil && u.State == "running" && h != nil && h.Host == host
}

// q.mu held. fleetInstruction issues the queue's own instruction only in its
// host's queue_update phase.
func (q *Queue) fleetQueueInstructionWaiting(host string) bool {
	h := q.fleetActiveHost()
	return q.fleetInstructionWaiting(host) && h.Phase == "queue_update"
}

// fleetInstructionCaller names who asked, for log attribution: the queue's
// own runtime, an update helper checking its operation, or a worker.
func fleetInstructionCaller(v url.Values) string {
	switch {
	case v.Get("machine") == "@queue":
		return "queue"
	case v.Get("operation") != "":
		return "helper"
	}
	return "worker"
}
