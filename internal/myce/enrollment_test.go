package myce

import (
	"context"
	"path/filepath"
	"testing"
)

func TestEnrollmentRunnerSmokeStripsTokenAndRetainsNoCustody(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "private-smoke-test-token")
	dir := t.TempDir()
	if err := enrollmentRunnerSmoke(context.Background(), dir, RealClock{}); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "enrollment-command-*.json"))
	if err != nil || len(files) != 0 {
		t.Fatal("smoke custody retained", files, err)
	}
}
