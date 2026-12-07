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
	mux.HandleFunc("GET /api/fleet/publisher", func(w http.ResponseWriter, r *http.Request) {
		requestUnlock1 := requestReadLock(r.Context(), &a.Queue.mu)
		key := bytes.Clone(a.Queue.s.EnrollmentReleaseKey)
		requestUnlock1()
		w.Header().Set("Cache-Control", "no-store")
		respond(w, struct {
			PublicKey []byte `json:"public_key"`
		}{key}, nil)
	})
	// Missing and already issued instructions are reads. Only granting a
	// replacement needs a write to commit the admission fence.
	mux.HandleFunc("GET /api/fleet/instruction", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		host, machine, session := v.Get("host"), v.Get("machine"), v.Get("session")
		operation := v.Get("operation")
		w.Header().Set("Cache-Control", "no-store")
		q := a.Queue
		unlock := requestReadLock(r.Context(), &q.mu)
		candidate := q.fleetCandidateFor(host, machine, q.fleetQueueSnapshot())
		out := q.fleetInstruction(candidate, session)
		issue := operation == "" && out.Operation == "" && q.fleetCandidateWaiting(candidate) && candidate.proof.Session == session
		unlock()
		var err error
		switch {
		case issue:
			err = q.updateRequest(r.Context(), func() error {
				out = q.issueFleetInstruction(host, machine, session)
				return nil
			})
		case operation != "" && operation != out.Operation:
			err = fleetError("fleet_instruction_stale")
		case out.Operation == "":
			log.Printf("event=fleet_instruction_idle_request caller=%s host=%q machine=%q", fleetInstructionCaller(v), host, machine)
		}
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
			revision, e := strconv.Atoi(v.Get("revision"))
			if e != nil || revision != fleetInstructionRevision {
				return fleetError("fleet_instruction_stale")
			}
			proof, e = a.Queue.authorizeFleetUpdateProof(v.Get("operation"), v.Get("host"), v.Get("machine"), v.Get("session"))
			return e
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
	var origin, ca string
	var artifact ReleaseArtifact
	release := q.s.EnrollmentRelease
	if release != nil {
		for machine, update := range q.s.FleetUpdates {
			if update.Operation != r.URL.Query().Get("operation") {
				continue
			}
			c := q.fleetCandidateFor(update.Host, machine, q.fleetQueueSnapshot())
			if c.reason == "update_available" && update.active(q.clock.Now()) && update.matches(c, release) &&
				c.artifact.File == r.URL.Query().Get("target") {
				origin, ca, artifact = release.Origin, release.CACert, c.artifact
			}
			break
		}
	}
	unlockRequest()
	if origin == "" {
		respond(w, nil, fleetError("fleet_artifact_stale"))
		return
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	if ca != "" {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM([]byte(ca))
		transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(origin, "/")+"/"+artifact.File, nil)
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
