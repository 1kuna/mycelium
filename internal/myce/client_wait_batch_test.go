package myce

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWaitJobsRejectsInvalidTLSAuthority(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("TLS identity failure must prevent authenticated HTTP requests")
	}))
	defer server.Close()
	const token = "synthetic-wait-fixture"
	pinned, err := (Invitation{Version: 1, Fingerprint: strings.Repeat("00", 32), Token: token}).Client(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	for name, client := range map[string]Client{
		"certificate": {URL: server.URL, Token: token},
		"pin":         pinned,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
			defer cancel()
			err := client.WaitJobs(ctx, nil, []string{"fixture"}, 0, WaitObserver{})
			if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "tls_identity") {
				t.Fatalf("wait should report a TLS identity failure: %v (%v)", err, ctx.Err())
			}
			for _, private := range []string{token, server.URL, "x509"} {
				if strings.Contains(err.Error(), private) {
					t.Fatal("wait exposed authority diagnostics")
				}
			}
		})
	}
}
