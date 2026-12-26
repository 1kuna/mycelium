package client

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestStatusRejectsMissingDocument(t *testing.T) {
	for _, body := range []string{"null\n", "", "{}", "[]}"} {
		t.Run(body, func(t *testing.T) {
			c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, body)
			}))
			got, err := c.Status(t.Context(), "")
			if body == "{}" {
				if err != nil || string(got) != body {
					t.Fatalf("status = %q, %v", got, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "status document") {
				t.Fatalf("status = %q, %v; want a status document error", got, err)
			}
		})
	}
}
