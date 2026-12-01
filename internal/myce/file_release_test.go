package myce

import (
	"errors"
	"testing"
)

func releaseCode(t *testing.T, err error, code string) {
	t.Helper()
	var he *HTTPError
	if !errors.As(err, &he) || he.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}
