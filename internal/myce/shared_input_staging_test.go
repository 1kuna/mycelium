package myce

import (
	"testing"
)

func onlySharedStaging(t *testing.T, cache *SharedInputCache) *sharedInputStaging {
	t.Helper()
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.staging) != 1 {
		t.Fatalf("expected one source operation, got %d", len(cache.staging))
	}
	for pending := range cache.staging {
		return pending
	}
	return nil
}
