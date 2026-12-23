package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"mycelium/v7/contract"
)

func (s *server) evidence(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, contract.WorkerEvidenceLimit))
	if err != nil {
		fail(w, refusal(http.StatusRequestEntityTooLarge, "body_too_large"))
		return
	}
	version, err := s.o.WorkerTransfer.PublishEvidence(r.Context(), raw)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, version)
}

type workerStream struct {
	w       http.ResponseWriter
	started bool
}

func (s *workerStream) Write(b []byte) (int, error) {
	if !s.started {
		s.started = true
		s.w.Header().Set("Content-Type", "application/octet-stream")
	}
	return s.w.Write(b)
}

func (s *workerStream) finish(err error) {
	if err == nil {
		return
	}
	// A JSON error would become part of the next resumable download.
	if s.started {
		panic(http.ErrAbortHandler)
	}
	fail(s.w, err)
}

func (s *server) prefetch(w http.ResponseWriter, r *http.Request) {
	var req contract.PrefetchRequest
	if !decodeWorker(w, r, &req) {
		return
	}
	inputs, err := s.q.FetchPrefetch(r.Context(), req)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, inputs)
}

func (s *server) launch(w http.ResponseWriter, r *http.Request) {
	var req contract.LaunchRequest
	if decodeWorker(w, r, &req) {
		dst := workerStream{w: w}
		dst.finish(s.o.WorkerTransfer.FetchLaunch(r.Context(), req, &dst))
	}
}

func (s *server) details(w http.ResponseWriter, r *http.Request) {
	var req contract.WorkerVersion
	if !decodeWorker(w, r, &req) {
		return
	}
	dst := workerStream{w: w}
	machine := r.Header.Get(attachedHeader)
	if machine == "" {
		dst.finish(s.o.WorkerTransfer.FetchDetails(r.Context(), req, &dst))
		return
	}
	// An attached computer reads only details written for it.
	var held bytes.Buffer
	var d contract.WorkerDetails
	err := s.o.WorkerTransfer.FetchDetails(r.Context(), req, &held)
	if err == nil && (json.Unmarshal(held.Bytes(), &d) != nil || d.Machine != machine) {
		err = contract.ErrStale
	}
	if err == nil {
		_, err = held.WriteTo(&dst)
	}
	dst.finish(err)
}

func (s *server) demand(w http.ResponseWriter, r *http.Request) {
	var req contract.DemandPageRequest
	if !decodeWorker(w, r, &req) {
		return
	}
	out, err := s.o.WorkerTransfer.FetchDemand(r.Context(), req.Version, req.Page)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, out)
}

func (s *server) confirmDemand(w http.ResponseWriter, r *http.Request) {
	var req contract.DemandRequest
	if !decodeWorker(w, r, &req) {
		return
	}
	out, err := s.o.WorkerTransfer.ConfirmDemand(r.Context(), req)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, out)
}
