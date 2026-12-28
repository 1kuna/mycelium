package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

// watch opens the queue's live picture in a browser. The page comes through
// a small door on this computer, which holds the credential, so the browser
// never sees it and no certificate has to be trusted. The door only passes
// reads of that page.
func watch(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "watch")
	quiet := f.Bool("no-open", false, "print the address without opening a browser")
	phone := f.Bool("phone", false, "let a phone or another computer on this network open it too")
	port := f.Int("port", 0, "use this port instead of any free one")
	if err := positionals(f, args, 0, "usage: myce watch [--phone] [--no-open] [--port N]"); err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	// A queue from before this page answers route_unknown here, not in the browser.
	if err := c.Call(ctx, http.MethodGet, "/api/watch", nil, new([]byte)); err != nil {
		return fmt.Errorf("this queue can't show its picture: %w", err)
	}
	host := "127.0.0.1"
	if *phone {
		host = ""
	}
	l, err := net.Listen("tcp", net.JoinHostPort(host, fmt.Sprint(*port)))
	if err != nil {
		return err
	}
	key := make([]byte, 5) // whoever has the address may look, and only look
	if _, err := rand.Read(key); err != nil {
		return err
	}
	at := l.Addr().(*net.TCPAddr).Port
	path := "/" + hex.EncodeToString(key) + "/"
	local := fmt.Sprintf("http://127.0.0.1:%d%s", at, path)
	srv := &http.Server{Handler: door(path, c), ReadHeaderTimeout: 5 * time.Second}
	go func() { <-ctx.Done(); srv.Close() }()
	fmt.Fprintln(s.out, "Watching at", local)
	if *phone {
		for _, ip := range networkAddresses() {
			fmt.Fprintf(s.out, "On your phone: http://%s%s\n", net.JoinHostPort(ip, fmt.Sprint(at)), path)
		}
	}
	fmt.Fprintln(s.err, "Press Ctrl-C to stop watching. Nothing else stops.")
	if !*quiet {
		openBrowser(local, func(err error) {
			fmt.Fprintln(s.err, "Couldn't open a browser:", err)
		})
	}
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// forwarder is the part of the client the door uses.
type forwarder interface {
	Forward(w http.ResponseWriter, r *http.Request, path string)
}

func door(path string, c forwarder) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+path+"{$}", func(w http.ResponseWriter, r *http.Request) { c.Forward(w, r, "/") })
	mux.HandleFunc("GET "+path+"api/watch", func(w http.ResponseWriter, r *http.Request) { c.Forward(w, r, "/api/watch") })
	mux.HandleFunc("GET "+path+"api/status", func(w http.ResponseWriter, r *http.Request) { c.Forward(w, r, "/api/status?sections=alerts") })
	return mux
}

func networkAddresses() (out []string) {
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && n.IP.IsPrivate() {
			out = append(out, n.IP.String())
		}
	}
	return out
}

func openBrowser(address string, report func(error)) {
	name := map[string]string{"darwin": "open", "windows": "explorer"}[runtime.GOOS]
	if name == "" {
		name = "xdg-open"
	}
	cmd := exec.Command(name, strings.TrimSpace(address))
	if err := cmd.Start(); err != nil {
		report(err)
		return
	}
	go func() {
		if err := cmd.Wait(); err != nil {
			report(err)
		}
	}()
}
