package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestQueueDebugReportsUnexpectedServeFailure(t *testing.T) {
	srv, listener, err := queueDebug("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	var diagnostics bytes.Buffer
	serveQueueDebug(srv, listener, &diagnostics)
	if !strings.Contains(diagnostics.String(), "debug listener") {
		t.Fatalf("missing runtime failure diagnostic: %q", &diagnostics)
	}

	srv, listener, err = queueDebug("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	diagnostics.Reset()
	serveQueueDebug(srv, listener, &diagnostics)
	if diagnostics.Len() != 0 {
		t.Fatalf("normal shutdown logged a failure: %q", &diagnostics)
	}
}
