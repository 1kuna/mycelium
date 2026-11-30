package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

var ephemeralCoreProbe = sync.OnceValues(func() (ephemeralRefusal, error) {
	args, err := nativePolicyArgs(nativeLinuxPolicy{Read: []string{"/usr", "/bin", "/lib", "/lib64"}, Ephemeral: true}, []string{"/bin/sh", "-c", `test "$(ulimit -c)" = 0 && test "$(ulimit -H -c)" = 0`})
	if err != nil {
		return ephemeralCoreLimitUnqualified, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err = exec.CommandContext(ctx, args[0], args[1:]...).Run(); err != nil {
		return ephemeralCoreLimitUnqualified, errors.New("ephemeral core-limit helper probe failed")
	}
	return "", nil
})

func ephemeralNamespaceSupport() (ephemeralRefusal, error) {
	support := nativeLinuxDetection()
	if support.mode == "namespace" {
		return "", nil
	}
	refusal := ephemeralNamespaceRequired
	if support.reason == "namespace_policy_denied" {
		refusal = ephemeralNamespacePolicy
	}
	return refusal, errors.New("ephemeral worker data requires native PID/mount namespaces; fallback confinement is unsupported")
}

func (w Worker) ephemeralWorkerSupport() (ephemeralRefusal, error) {
	if refusal, err := ephemeralNamespaceSupport(); err != nil {
		return refusal, err
	}
	pattern, err := os.ReadFile("/proc/sys/kernel/core_pattern")
	if refusal, err := w.qualifyEphemeralExecution(pattern, err, qualifyCoreRouter); err != nil {
		return refusal, err
	}
	return ephemeralCoreProbe()
}

func suppressEphemeralCores() error {
	// Root ownership and the handler protocol were checked by the worker at
	// launch, outside the rootless user namespace. Host root may be unmapped
	// here; repeating host-UID checks would reject the already-qualified route.
	pattern, err := os.ReadFile("/proc/sys/kernel/core_pattern")
	if err := ephemeralCorePattern(pattern, err); err != nil {
		return err
	}
	return unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{Cur: 0, Max: 0})
}
