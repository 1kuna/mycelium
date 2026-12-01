package myce

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func assertUploadError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var body struct{ Code, Error string }
	if w.Code != status || w.Header().Get("Content-Type") != "application/json" ||
		json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Code != code || body.Error == "" ||
		w.Header().Get("X-Myce-Error-Code") != code {
		t.Fatalf("upload error: status=%d headers=%v body=%s; want %d %s", w.Code, w.Header(), w.Body.String(), status, code)
	}
}
