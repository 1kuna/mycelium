package scenario

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/feedback"
	"mycelium/v7/feedback/state"
)

func TestFeedbackPrivateRetryAndReview(t *testing.T) {
	f := newFleet(t)
	var mode atomic.Int32
	queueURL := f.srv.URL
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mode.Load() == 1 {
			panic(http.ErrAbortHandler) // no queue connection
		}
		forward, err := http.NewRequestWithContext(r.Context(), r.Method, queueURL+r.URL.Path, r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		forward.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(forward)
		if err != nil {
			t.Error(err)
			return
		}
		defer resp.Body.Close()
		if mode.Load() == 2 {
			io.Copy(io.Discard, resp.Body)
			panic(http.ErrAbortHandler) // queue committed, reply lost
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer proxy.Close()
	run := func(in string, args ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		if code := cli.Main(append([]string{"feedback"}, args...), strings.NewReader(in), &out, &stderr); code != 0 {
			t.Fatalf("feedback exit %d: %s", code, stderr.String())
		}
		return out.String()
	}
	homeA, homeB := t.TempDir(), t.TempDir()
	setHome := func(home string) {
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
	}
	setHome(homeA)
	t.Setenv("MYCE_QUEUE", proxy.URL)
	t.Setenv("MYCE_TOKEN", f.token)
	t.Setenv(contract.EnvJoin, "")
	db := filepath.Join(f.root, "queue", "queue.db")
	review := func() []state.Group {
		t.Helper()
		var groups []state.Group
		if err := json.Unmarshal([]byte(run("", "review", "--db", db)), &groups); err != nil {
			t.Fatal(err)
		}
		return groups
	}
	one := feedback.Observation{Outcome: "Retrieve two completed results", Observed: "I ran result twice and found batch wait afterward", Impact: "Two commands instead of one", Suggestion: "Add a batch download command", Topic: "batch results"}
	two := feedback.Observation{Outcome: "Collect several job outputs", Observed: "I found wait only from the job follow-up", Impact: "Extra help lookup", Topic: "Batch Results"}
	submit := func(o feedback.Observation, want string) feedback.Receipt {
		t.Helper()
		body, _ := json.Marshal(o)
		start := time.Now()
		out := run(string(body))
		t.Logf("feedback %s: %d input bytes, %d receipt bytes, %s elapsed", want, len(body), len(out), time.Since(start))
		var receipt feedback.Receipt
		if err := json.Unmarshal([]byte(out), &receipt); err != nil || receipt.State != want || len(receipt.ID) != 64 {
			t.Fatalf("receipt %q: %v", out, err)
		}
		return receipt
	}

	mode.Store(1)
	pending := submit(one, "pending")
	if got := review(); len(got) != 0 {
		t.Fatalf("disconnected feedback reached queue: %+v", got)
	}
	mode.Store(0)
	setHome(homeB)
	second := submit(two, "received")
	if got := run("", "flush"); !strings.Contains(got, `"received":0`) {
		t.Fatalf("second client flushed first client's outbox: %s", got)
	}
	setHome(homeA)
	origin, err := client.New(client.Config{Queue: proxy.URL, Token: f.token})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := state.Pending(origin.FeedbackScope())
	if err != nil {
		t.Fatal(err)
	}
	original, err := outbox.Read(pending.ID)
	if err != nil {
		t.Fatal(err)
	}
	mode.Store(2)
	if err := origin.SendFeedback(t.Context(), original); err == nil {
		t.Fatal("lost receipt counted as confirmed")
	}
	mode.Store(0)

	// Independent HTTP clients can replay concurrently, including after a
	// lost receipt. Every replay must see the same durable observation.
	var retries sync.WaitGroup
	for range 12 {
		retries.Go(func() {
			c, err := client.New(client.Config{Queue: proxy.URL, Token: f.token})
			if err == nil {
				err = c.SendFeedback(t.Context(), original)
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	retries.Wait()
	if got := run("", "flush"); !strings.Contains(got, `"received":1`) {
		t.Fatalf("first client did not deliver its outbox: %s", got)
	}
	if got := run("", "flush"); !strings.Contains(got, `"received":0`) {
		t.Fatalf("acknowledged outbox was kept: %s", got)
	}
	f.restart()
	start := time.Now()
	groups := review()
	if len(groups) != 1 || len(groups[0].Reports) != 2 {
		t.Fatalf("wanted grouped distinct evidence after restart: %+v", groups)
	}
	group := groups[0].ID
	run("", "resolve", group, pending.ID, "--category", "discoverability",
		"--note", "Batch wait already accepts multiple IDs. The main help now shows this.", "--db", db)
	groups = review()
	if len(groups) != 1 || len(groups[0].Reports) != 1 || groups[0].Reports[0].ID != second.ID ||
		groups[0].Disposition == nil || groups[0].Disposition.Category != "discoverability" {
		t.Fatalf("resolve discarded unreviewed evidence: %+v", groups)
	}
	t.Logf("review, record a disposition, and recheck: %s elapsed", time.Since(start))
	c, err := client.New(client.Config{Queue: f.srv.URL, Token: f.token})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SendFeedback(t.Context(), original); err != nil {
		t.Fatal(err)
	}
	if got := review(); len(got) != 1 || len(got[0].Reports) != 1 {
		t.Fatalf("resolved retry restored evidence: %+v", got)
	}
	run("", "resolve", groups[0].ID, second.ID, "--category", "discoverability",
		"--note", "Verified multi-job wait from the command help.", "--db", db)
	if got := review(); len(got) != 0 {
		t.Fatalf("resolved group still consumes review output: %+v", got)
	}
	t.Setenv("MYCE_QUEUE", f.srv.URL)
	repeat := submit(one, "received")
	if repeat.ID == pending.ID {
		t.Fatal("an independent recurrence reused the original receipt")
	}
	run("", "resolve", group, repeat.ID, "--category", "unresolved-evidence", "--note", "Recheck current help", "--db", db)
	if got := review(); len(got) != 1 || len(got[0].Reports) != 1 || got[0].Reports[0].ID != repeat.ID {
		t.Fatalf("unresolved recurrence disappeared: %+v", got)
	}
}

func TestFeedbackDoesNotExposeReportsOverHTTP(t *testing.T) {
	f := newFleet(t)
	remote, err := client.New(client.Config{Queue: "http://example.invalid", Token: f.token})
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.CheckFeedbackTransport(); err == nil {
		t.Fatal("remote plaintext feedback permitted")
	}
	for _, check := range []struct {
		method, token, body string
		status              int
	}{
		{http.MethodPost, "", `{}`, http.StatusUnauthorized},
		{http.MethodGet, f.token, "", http.StatusMethodNotAllowed},
		{http.MethodPost, f.token, `{"outcome":"a","observed":"b","impact":"c","version":"dev","submission":"example","raw_log":"private marker"}`, http.StatusBadRequest},
		{http.MethodPost, f.token, `{"outcome":"a","observed":"b","impact":"` + f.token + `","version":"dev","submission":"example"}`, http.StatusBadRequest},
	} {
		req, err := http.NewRequestWithContext(t.Context(), check.method, f.srv.URL+feedback.Path, strings.NewReader(check.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+check.token)
		resp, err := f.srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != check.status || bytes.Contains(body, []byte("private marker")) ||
			bytes.Contains(body, []byte("raw_log")) || bytes.Contains(body, []byte(f.token)) {
			t.Fatalf("%s got %d: %s (%v)", check.method, resp.StatusCode, body, err)
		}
	}
}

func TestFeedbackDiscoveryAndMissingFieldDiagnostic(t *testing.T) {
	var out, stderr bytes.Buffer
	if code := cli.Main([]string{"--help"}, strings.NewReader(""), &out, &stderr); code != 0 ||
		!strings.Contains(out.String(), "wait     Wait for one or more jobs and fetch outputs with --out") ||
		!strings.Contains(out.String(), "feedback Report private workflow feedback") {
		t.Fatalf("main help exit %d: %s %s", code, out.String(), stderr.String())
	}
	out.Reset()
	stderr.Reset()
	// A report blaming stdin for losing the intended outcome could still
	// reveal that the validation message needs to identify the missing field.
	in := strings.NewReader(`{"observed":"Feedback was refused","impact":"I retried delivery"}`)
	if code := cli.Main([]string{"feedback"}, in, &out, &stderr); code == 0 ||
		out.Len() != 0 || !strings.Contains(stderr.String(), "outcome is required") {
		t.Fatalf("missing outcome exit %d: %s %s", code, out.String(), stderr.String())
	}
}
