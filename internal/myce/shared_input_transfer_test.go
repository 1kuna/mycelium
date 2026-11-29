package myce

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSharedInputTransferRenewsProgressAndIgnoresWholeRequestCap(t *testing.T) {
	source := t.TempDir()
	ref := sharedFixtureFile(t, source, "file", "healthy progress")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("ETag", fmt.Sprintf("%q", ref.SHA256))
		w.Header().Set("Content-Length", fmt.Sprint(ref.SizeBytes))
		_, _ = w.Write([]byte("healthy progress"))
	}))
	defer server.Close()
	original := Client{URL: server.URL, HTTP: &http.Client{Timeout: time.Millisecond}}
	dest := filepath.Join(t.TempDir(), "download")
	if err := original.DownloadFile(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if original.HTTP.Timeout != time.Millisecond {
		t.Fatal("mutated API client timeout")
	}
	if got, err := os.ReadFile(dest); err != nil || string(got) != "healthy progress" {
		t.Fatal(string(got), err)
	}
	secure := httptest.NewUnstartedServer(server.Config.Handler)
	secure.EnableHTTP2 = true
	secure.StartTLS()
	defer secure.Close()
	secureClient := secure.Client()
	secureClient.Timeout = time.Millisecond
	transport := secureClient.Transport.(*http.Transport)
	transport.TLSClientConfig.NextProtos = []string{"h2", "http/1.1"}
	secureTransfer := Client{URL: secure.URL, HTTP: secureClient}
	if err := secureTransfer.DownloadFile(context.Background(), ref, filepath.Join(t.TempDir(), "secure")); err != nil {
		t.Fatal("TLS transfer", err)
	}
	if transport.TLSClientConfig.NextProtos[0] != "h2" {
		t.Fatal("mutated TLS authority")
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	// Use virtual progress times for renewal, with the real pipe deadline
	// safely in the future. The fourth read starts after the initial deadline.
	const idle = 100 * time.Millisecond
	clock := &fakeClock{now: time.Now().Add(time.Hour)}
	pipe := &transferDeadlinePipe{Conn: a}
	conn := &fileTransferConn{Conn: pipe, idle: idle, clock: clock}
	writerDone := make(chan error, 1)
	go func() {
		_, err := b.Write([]byte("xxxx"))
		writerDone <- err
	}()
	buf := make([]byte, 1)
	for i := 0; i < 4; i++ {
		if n, err := conn.Read(buf); err != nil || n != 1 || buf[0] != 'x' {
			t.Fatalf("read %d: bytes=%d, body=%q, error=%v", i, n, buf, err)
		}
		if want := clock.Now().Add(idle); !pipe.deadline.Equal(want) {
			t.Fatalf("read %d: idle deadline %s, want %s", i, pipe.deadline, want)
		}
		clock.Advance(40 * time.Millisecond)
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}

	// Keep exercising a real idle expiry with a peer that sends no more bytes.
	conn.clock = nil
	if _, err := conn.Read(buf); !errors.Is(err, errFileTransferStalled) {
		t.Fatalf("stalled input: %v", err)
	}
}

type transferDeadlinePipe struct {
	net.Conn
	deadline time.Time
}

func (c *transferDeadlinePipe) SetDeadline(end time.Time) error {
	c.deadline = end
	return c.Conn.SetDeadline(end)
}

func TestSharedInputsStoredReferencesHaveRetentionAndAdmission(t *testing.T) {
	q, clock := fixture(t)
	input := SharedInput{SHA256: "0000000000000000000000000000000000000000000000000000000000000000", SizeBytes: 10}
	s := Spec{Name: "shared", Project: "test", Run: RunSpec{Command: []string{"true"}}, Needs: ResourceNeeds{CPUCores: 1, MemoryGB: 1}, SharedInputs: map[string]SharedInput{"asset": input}}
	if _, err := q.Submit(s); err == nil {
		t.Fatal("unavailable stored shared input admitted")
	}
	source := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(source, []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(source)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	c := Client{URL: server.URL, Token: "test"}
	if err = c.UploadJobInput(context.Background(), source, ref); err != nil {
		t.Fatal(err)
	}
	input.SHA256, input.SizeBytes = ref.SHA256, ref.SizeBytes
	s.SharedInputs["asset"] = input
	check(t, q, cacheCapacityMachine("reader", 1<<20), nil)
	j, err := q.Submit(s)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(8 * 24 * time.Hour)
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(q.files.blob(ref)); err != nil {
		t.Fatal("queued shared input lost", err)
	}
	if err = q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(8 * 24 * time.Hour)
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(q.files.blob(ref)); !os.IsNotExist(err) {
		t.Fatal("terminal shared input not reclaimed", err)
	}
	s.SharedInputs["ASSET"] = input
	if err := s.Validate(); err == nil {
		t.Fatal("colliding environment names accepted")
	}
}
