package myce

import (
	"path/filepath"
	"runtime"
	"strings"
)

const jobContainerEscape = "job_container_escape"
const nativeContainerGuidance = "run natively with a locked environment"

func checkContainerCommands(run RunSpec) error {
	if runtime.GOOS != "linux" {
		return nil
	}
	if containerCommand(run.Command) {
		return reject(jobContainerEscape, nil)
	}
	for _, sidecar := range run.Sidecars {
		if containerCommand(sidecar.Command) {
			return reject(jobContainerEscape, nil)
		}
	}
	return nil
}

func containerCommand(args []string) bool {
	for len(args) > 0 {
		switch filepath.Base(args[0]) {
		case "docker", "dockerd", "docker-compose", "containerd", "ctr", "nerdctl", "podman", "crictl", "runc", "crun":
			return true
		case "exec", "command", "env":
			args = args[1:]
			for len(args) > 0 && (args[0] == "--" || strings.Contains(args[0], "=")) {
				args = args[1:]
			}
		case "sh", "bash", "dash", "ash", "zsh", "ksh":
			for i, option := range args[1:] {
				if !strings.HasPrefix(option, "-") || option == "--" {
					break
				}
				if !strings.HasPrefix(option, "--") && strings.Contains(option, "c") && i+2 < len(args) {
					return simpleContainerShellCommand(args[i+2])
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// Recognize a leading literal invocation in common sh -c commands. The
// socket guard covers indirect calls without interpreting shell programs.
func simpleContainerShellCommand(script string) bool {
	args := strings.Fields(script)
	for i, arg := range args {
		if len(arg) >= 2 && (arg[0] == '\'' || arg[0] == '"') && arg[len(arg)-1] == arg[0] {
			args[i] = arg[1 : len(arg)-1]
		}
	}
	return containerCommand(args)
}
