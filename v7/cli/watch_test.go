package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"mycelium/v7/client"
)

// The door lends its credential to reads of the picture and to nothing else.
func TestWatchDoorOnlyShowsThePicture(t *testing.T) {
	t.Parallel()
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Cookie") != "" {
			http.Error(w, "wrong credential", http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, r.Method, " ", r.URL)
	}))
	defer queue.Close()
	c, err := client.New(client.Config{Queue: queue.URL, Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	h := door("/key/", c)
	for _, x := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/key/", 200, "GET /"},
		{"GET", "/key/api/watch", 200, "GET /api/watch"},
		{"GET", "/key/api/status?sections=jobs", 200, "GET /api/status?sections=alerts"},
		{"GET", "/key/api/policy", 404, ""},
		{"GET", "/", 404, ""},
		{"GET", "/api/watch", 404, ""},
		{"POST", "/key/api/watch", 405, ""},
	} {
		r := httptest.NewRequest(x.method, x.path, nil)
		r.Header.Set("Cookie", "a=b")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != x.code || x.body != "" && w.Body.String() != x.body {
			t.Errorf("%s %s: %d %q", x.method, x.path, w.Code, w.Body.String())
		}
	}
}
