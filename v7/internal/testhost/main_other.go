//go:build !darwin

package testhost

import "testing"

// Main limits concurrent suites only on macOS.
func Main(m *testing.M) int { return Run(m) }
