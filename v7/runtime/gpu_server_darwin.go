package runtime

import (
	"context"

	"mycelium/v7/contract"
)

// Only Linux has NVIDIA's MPS.
type gpuServers struct{}

type gpuServer struct{}

func (r *Runner) takeGPUServer(context.Context) (*gpuServer, error) { return nil, nil }

func (r *Runner) giveBackGPUServer(*gpuServer) {}

func (s *gpuServer) serve(*contract.ProcessSpec) {}

func (s *gpuServer) grant(*plan) {}

func (s *gpuServer) join(group) error { return nil }

func lostGPUServer(string) bool { return false }
