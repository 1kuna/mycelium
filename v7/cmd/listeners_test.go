//go:build darwin || linux

package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/install"
)

// An invite is consumed before the response reaches the caller. A slow
// handler must be able to finish that one-use reply even past the deadline.
func TestQueueDrainKeepsCommittedReply(t *testing.T) {
	consumed, finish := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(consumed)
		<-finish
		fmt.Fprint(w, "only reply")
	}))
	defer srv.Close()
	reply := make(chan string, 1)
	go func() {
		resp, err := srv.Client().Post(srv.URL, "application/json", nil)
		if err != nil {
			reply <- err.Error()
			return
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		reply <- string(data)
	}()
	<-consumed
	upgrade := make(chan struct{}, 1)
	ended := drainQueue(t.Context(), srv.Config, upgrade, time.Millisecond)
	close(finish)
	if got := <-reply; ended || got != "only reply" {
		t.Fatalf("drained early: %v, reply: %q", ended, got)
	}
	select {
	case <-upgrade:
	case <-time.After(5 * time.Second):
		t.Fatal("upgrade never resumed after the old response finished")
	}
}

// A request already in the listen backlog must reach the new queue, or the
// installed release if the candidate fails before it can serve.
func TestQueueReplacement(t *testing.T) {
	if mode, _, _ := strings.Cut(os.Getenv(queueChild), "\n"); mode != "" {
		version = "v7.0.1"
		if mode == candidate {
			version = "v7.0.2"
		}
		if err := queueRole([]string{"--config", os.Getenv("MYCE_TEST_CONFIG")}); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, failure := range []string{"none", "exec", "startup"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			root := filepath.Join(dir, "state")
			_, _, err := install.TemporaryIdentity(root)
			if err != nil {
				t.Fatal(err)
			}
			sockets, err := queueFiles("localhost:0", "")
			if err != nil {
				t.Fatal(err)
			}
			defer sockets.close()
			l, err := net.FileListener(sockets.files[0])
			if err != nil {
				t.Fatal(err)
			}
			addr := l.Addr().String()
			l.Close()
			cfg := contract.NodeConfig{Host: "test", DB: filepath.Join(root, "queue.db"), Listen: "localhost:0", Queue: "http://" + addr, Credentials: filepath.Join(dir, "auth")}
			token := rand.Text()
			if err := os.WriteFile(cfg.Credentials, client.CredentialsText(token, cfg.Queue), 0o600); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "config.json")
			raw, _ := json.Marshal(cfg)
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("MYCE_TEST_CONFIG", path)
			q, err := dev.NewQueue(dev.QueueConfig{DB: cfg.DB, Clock: contract.SystemClock{}})
			if err != nil {
				t.Fatal(err)
			}
			approved := "v7.0.2"
			if failure == "startup" {
				approved = "v7.0.3" // candidate fails convergence after opening the DB
			}
			release := install.Release{Manifest: install.Manifest{Version: approved, QueueHandoff: true}}
			b, _ := json.Marshal(release)
			if err := q.Queue.SetSetting(t.Context(), contract.SettingRelease, b); err != nil {
				t.Fatal(err)
			}
			if err := q.Close(); err != nil {
				t.Fatal(err)
			}

			test, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			exe := filepath.Join(dir, "queue")
			if err := os.Link(test, exe); err != nil {
				t.Fatal(err)
			}
			if failure == "exec" {
				err = os.WriteFile(exe+".pending", []byte("invalid executable"), 0o700)
			} else {
				bin, readErr := os.ReadFile(test)
				if readErr != nil {
					t.Fatal(readErr)
				}
				err = os.WriteFile(exe+".pending", bin, 0o700)
			}
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			deadline, _ := ctx.Deadline()
			conn.SetDeadline(deadline)
			req, _ := http.NewRequest(http.MethodGet, cfg.Queue+"/api/status", nil)
			req.Close = true
			req.Header.Set("Authorization", "Bearer "+token)
			if err := req.Write(conn); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				done <- sockets.supervise(ctx, exe, []string{"-test.run=^TestQueueReplacement$"})
			}()
			resp, err := http.ReadResponse(bufio.NewReader(conn), req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			want := "v7.0.1"
			if failure == "none" {
				want = approved
			}
			if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), `"queue_release":"`+want+`"`) {
				t.Fatalf("status from %s: %s %s, %v", want, resp.Status, body, err)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			original, _ := os.Stat(test)
			installed, err := os.Stat(exe)
			if err != nil || os.SameFile(original, installed) != (failure != "none") {
				t.Fatalf("installed binary after %s: %v", failure, err)
			}
		})
	}
}

// Dial both sockets before replacement and again after the replacement
// accepts. TLS must still authenticate with the original queue pin.
func TestQueueListenersAcrossExec(t *testing.T) {
	sockets, err := queueFiles("localhost:0", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sockets.close()
	listeners, err := sockets.listeners()
	if err != nil {
		t.Fatal(err)
	}
	if sockets.report != nil {
		cert, _, err := install.LoadIdentity(install.IdentityPath(os.Getenv("MYCE_TEST_IDENTITY")))
		if err != nil {
			t.Fatal(err)
		}
		listeners[1] = tls.NewListener(listeners[1], &tls.Config{Certificates: []tls.Certificate{cert}})
		if err := confirmQueue(sockets.report, os.Stdin); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			for _, l := range listeners {
				conn, err := l.Accept()
				if err != nil {
					t.Fatal(err)
				}
				fmt.Fprint(conn, l.Addr())
				conn.Close()
			}
		}
		return
	}
	dir := t.TempDir()
	t.Setenv("MYCE_TEST_IDENTITY", dir)
	_, pin, err := install.TemporaryIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	test, _ := os.Executable()
	exe := filepath.Join(dir, "queue")
	if err := os.Link(test, exe+".pending"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	for phase := range 2 {
		var clients []net.Conn
		for _, l := range listeners {
			if phase == 0 {
				l.Close()
			}
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			clients = append(clients, conn)
		}
		if phase == 0 {
			go func() {
				done <- sockets.supervise(ctx, exe, []string{"-test.run=^TestQueueListenersAcrossExec$"})
			}()
		}
		clients[1] = tls.Client(clients[1], client.PinnedTransport(pin).TLSClientConfig)
		for i, conn := range clients {
			deadline, _ := ctx.Deadline()
			conn.SetDeadline(deadline)
			body, err := io.ReadAll(conn)
			if err != nil || string(body) != listeners[i].Addr().String() {
				t.Fatalf("connection %d received %q, %v", i, body, err)
			}
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
