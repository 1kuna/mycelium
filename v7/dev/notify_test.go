package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
)

// A receiver that stays down through every attempt parks its completion.
// Once its owner fixes it and registers it again at the same URL, the
// canary proves it and the parked completion is delivered, without any
// other job waking delivery (r6.77 parity).
func TestRegisteringTheSameURLAgainRedeliversParkedCompletions(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	allow := []string{"127.0.0.0/8", "::1"}
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, NotifyAllow: allow})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var mu sync.Mutex
	up, got := true, map[string]int{}
	rcv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			ID string `json:"delivery_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&e)
		mu.Lock()
		defer mu.Unlock()
		got[e.ID]++
		if !up {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer rcv.Close()
	count := func(prefix string) (n int) {
		mu.Lock()
		defer mu.Unlock()
		for id, c := range got {
			if strings.HasPrefix(id, prefix) {
				n += c
			}
		}
		return n
	}
	srv := httptest.NewServer(n.HandlerWith(api.Options{Token: "t"}))
	defer srv.Close()
	register := func() {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/notify/receivers/p/agent", strings.NewReader(`{"url":"`+rcv.URL+`/hook"}`))
		req.Header.Set("Authorization", "Bearer t")
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("register: %d", res.StatusCode)
		}
	}
	register()
	done := make(chan error, 1)
	go func() { done <- api.Deliver(ctx, n.Queue, "", allow, clock) }()
	defer func() { stop(); <-done }()

	mu.Lock()
	up = false
	mu.Unlock()
	j, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{Name: "t", Project: "p",
		Run: contract.RunSpec{Command: []string{"true"}}}, NotifyTarget: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Queue.Cancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	completion := "job-completion/" + j.ID
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("never: %s", what)
			}
			clock.Advance(10 * time.Minute) // past any retry backoff
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait("five failed attempts", func() bool { return count(completion) >= 5 })
	time.Sleep(50 * time.Millisecond)
	clock.Advance(time.Hour)
	time.Sleep(50 * time.Millisecond)
	if c := count(completion); c != 5 {
		t.Fatalf("attempts after parking: %d", c)
	}

	mu.Lock()
	up = true
	mu.Unlock()
	register()
	deadline := time.Now().Add(10 * time.Second)
	for count(completion) < 6 {
		if time.Now().After(deadline) {
			t.Fatal("the parked completion was not delivered after registering the same URL again")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
