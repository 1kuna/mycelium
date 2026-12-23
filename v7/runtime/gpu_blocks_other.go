//go:build !linux

package runtime

// GPUBlocks finds nothing missing: only Linux shares a CUDA GPU's memory.
func GPUBlocks(n int) int { return n }
