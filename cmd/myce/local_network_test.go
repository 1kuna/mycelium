package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestWorkerRetriesLocalNetworkConsentWithoutExiting(t *testing.T) {
	calls, pauses := 0, 0
	client, err := resolveWorkerJoining(context.Background(), func(context.Context) (myce.Client, error) {
		calls++
		if calls <= 20 {
			return myce.Client{}, myce.ErrLocalNetworkAccess
		}
		return myce.Client{URL: "https://test.invalid"}, nil
	}, func(_ context.Context, d time.Duration) error {
		pauses++
		if d != 2*time.Second {
			t.Fatal("unbounded consent retry rate", d)
		}
		return nil
	})
	if err != nil || client.URL != "https://test.invalid" || calls != 21 || pauses != 20 {
		t.Fatalf("consent recovery: calls=%d pauses=%d err=%v", calls, pauses, err)
	}
}

func TestWorkerConsentRetryCancellationAndTrustRefusal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	_, err := resolveWorkerJoining(ctx, func(context.Context) (myce.Client, error) {
		return myce.Client{}, myce.ErrLocalNetworkAccess
	}, func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal("consent wait ignored cancellation", err)
	}
	refused := errors.New("credential or identity rejected")
	_, err = resolveWorkerJoining(context.Background(), func(context.Context) (myce.Client, error) {
		return myce.Client{}, refused
	}, func(context.Context, time.Duration) error {
		t.Fatal("trust refusal must not retry")
		return nil
	})
	if !errors.Is(err, refused) {
		t.Fatal("trust refusal changed", err)
	}
}

func TestStatusShowsJoinedWorkerLocalNetworkBlock(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("the LaunchAgent consent hint is macOS-specific")
	}
	for _, name := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_PROJECT_TOKEN_FILE"} {
		t.Setenv(name, "")
	}
	path := filepath.Join(t.TempDir(), "joining.json")
	// Use a different TLS identity so status cannot depend on a successful queue response.
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	i := myce.Invitation{Version: 1, Address: server.URL,
		Fingerprint: strings.Repeat("a", 64), Token: "test-only"}
	if err := myce.WriteInvitation(path, i); err != nil {
		t.Fatal(err)
	}
	network := myce.NewJoiningNetworkStatus(path)
	network.Observe(syscall.EHOSTUNREACH)
	t.Cleanup(func() { network.Observe(nil) })
	args := []string{"status", "--json", "--joining-file", path}
	out, stderr, err := captureUsageOutput(t, args)
	if err == nil || out != "" || !strings.Contains(stderr, myce.JoiningLocalNetworkHint) {
		t.Fatalf("offline status stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	network.Observe(nil)
	_, stderr, _ = captureUsageOutput(t, args)
	if strings.Contains(stderr, myce.JoiningLocalNetworkHint) {
		t.Fatal("status still reported the cleared block")
	}
}
