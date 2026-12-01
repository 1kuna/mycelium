package myce

import "testing"

func TestContainerCommandDetection(t *testing.T) {
	for _, args := range [][]string{
		{"/usr/bin/docker", "run", "image"},
		{"env", "A=B", "nerdctl", "run", "image"},
		{"bash", "-c", `exec "ctr" run image id`},
	} {
		if !containerCommand(args) {
			t.Errorf("runtime command went undetected: %v", args)
		}
	}
	for _, args := range [][]string{
		{"sh", "-c", "printf '%s' 'docker run image'"},
		{"python3", "read-docker-results.py"},
		{"bash", "-c", "echo native # docker run image"},
	} {
		if containerCommand(args) {
			t.Errorf("native command refused: %v", args)
		}
	}
}
