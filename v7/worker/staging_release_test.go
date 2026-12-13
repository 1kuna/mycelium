//go:build demand_release

package worker

import "testing"

// The old inline report exceeded 2 MiB around 1,500 measured recipes.
func TestReplicatedStagingEnvelope(t *testing.T) {
	testReplicatedStaging(t, 1500, 1985704)
}
