package myce

import (
	"crypto/tls"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
)

func joiningTestServer(t *testing.T, handler http.Handler) (*httptest.Server, Invitation) {
	t.Helper()
	identity, err := LoadJoiningIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cert, err := identity.TLS()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	return server, Invitation{Version: 1, Token: "throwaway-test-only", Fingerprint: identity.Fingerprint(), Address: server.URL}
}
