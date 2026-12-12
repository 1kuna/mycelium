//go:build darwin || linux

package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/install"
)

// Dial after the old servers close and again during the replacement's
// startup. Neither client retries or reconnects.
func TestQueueListenersAcrossExec(t *testing.T) {
	if os.Getenv("MYCE_TEST_QUEUE_EXEC") != "" {
		queueExecChild(t)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestQueueListenersAcrossExec$")
	cmd.Dir = t.TempDir()
	_, pin, err := install.TemporaryIdentity(cmd.Dir)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Env = append(os.Environ(), "MYCE_TEST_QUEUE_EXEC=1")
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			cmd.Wait()
		}
	}()
	reader := bufio.NewReader(output)
	var plain, joining string
	if _, err := fmt.Fscanln(reader, &plain, &joining); err != nil {
		t.Fatal(err)
	}
	var clients []net.Conn
	for _, phase := range []string{"closed", "replaced"} {
		var ready string
		if _, err := fmt.Fscanln(reader, &ready); err != nil || ready != phase {
			t.Fatalf("waiting for %s: %q, %v", phase, ready, err)
		}
		for _, addr := range []string{plain, joining} {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			clients = append(clients, conn)
		}
		if _, err := fmt.Fprintln(input, "continue"); err != nil {
			t.Fatal(err)
		}
	}
	for i, conn := range clients {
		if conn.RemoteAddr().String() == joining {
			conn = tls.Client(conn, client.PinnedTransport(pin).TLSClientConfig)
		}
		body, err := io.ReadAll(conn)
		if err != nil || string(body) != []string{plain, joining}[i%2] {
			t.Fatalf("connection %d received %q, %v", i, body, err)
		}
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func queueExecChild(t *testing.T) {
	next := os.Getenv(queueFDs) != ""
	if next {
		fmt.Println("replaced")
		fmt.Scanln(new(string))
	}
	l, err := listenQueue("localhost:0", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if !next {
		fmt.Println(l.plain.Addr(), l.joining.Addr())
		if err := l.save(); err != nil {
			t.Fatal(err)
		}
		l.plain.Close()
		l.joining.Close()
		fmt.Println("closed")
		fmt.Scanln(new(string))
		t.Fatal(reexecWithListeners(l.saved))
	}
	if os.Getenv(queueFDs) != "" {
		t.Fatal("inherited descriptors still advertised to child processes")
	}
	cert, _, err := install.LoadIdentity(install.IdentityPath("."))
	if err != nil {
		t.Fatal(err)
	}
	joining := tls.NewListener(l.joining, &tls.Config{Certificates: []tls.Certificate{cert}})
	for _, listener := range []net.Listener{l.plain, joining} {
		for range 2 {
			c, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprint(c, listener.Addr())
			c.Close()
		}
	}
}

func TestQueueListenerConfigChange(t *testing.T) {
	t.Setenv(queueFDs, "")
	l, err := listenQueue("localhost:0", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if matchesAddress(l.joining, "") || matchesAddress(l.joining, l.plain.Addr().String()) || matchesAddress(l.joining, ":0") {
		t.Fatal("reused a listener after disabling it or changing its port or interface")
	}
	if !matchesAddress(l.joining, l.joining.Addr().String()) {
		t.Fatal("rejected the unchanged joining address")
	}
}
