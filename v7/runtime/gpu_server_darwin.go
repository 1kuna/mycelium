package runtime

import "context"

// Only Linux has NVIDIA's MPS.
type gpuServers struct{}

type gpuServer struct{ dir string }

func (r *Runner) takeGPUServer(context.Context) (*gpuServer, error) { return nil, nil }

func (r *Runner) giveBackGPUServer(*gpuServer) {}

func (s *gpuServer) join(group) error { return nil }

func lostGPUServer(string) bool { return false }
