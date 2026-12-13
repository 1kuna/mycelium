//go:build demand_release

package core

import "testing"

func TestDemandReleaseEnvelope(t *testing.T) {
	testDemandEnvelope(t, [][3]int{{128, 4096, 1}, {256, 4096, 1}, {0, 4096, 7}})
}
