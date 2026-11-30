//go:build darwin && cgo

package myce

/*
#include <errno.h>
#include <libproc.h>
#include <mach/mach.h>
#include <signal.h>
#include <stdint.h>

// XNU private libproc interfaces. Qualify the complete cleanup path before
// using coalition custody.
extern int coalition_info_resource_usage(uint64_t, void *, size_t) __attribute__((weak_import));
extern int proc_signal_with_audittoken(audit_token_t *, int) __attribute__((weak_import));

enum { myce_proc_unique_id = 17, myce_proc_coalition = 20 };
struct myce_proc_unique_id_info {
    uint8_t uuid[16];
    uint64_t unique_id, parent_unique_id;
    uint32_t pid_version, parent_pid_version;
    uint64_t reserved[2];
};

static int myce_resource_coalition(int pid, uint64_t *id) {
    uint64_t info[5]; // Two coalition IDs followed by three reserved words.
    errno = 0;
    if (proc_pidinfo(pid, myce_proc_coalition, 0, info, sizeof(info)) != sizeof(info)) {
        return errno ? errno : EIO;
    }
    *id = info[0]; // COALITION_TYPE_RESOURCE
    return 0;
}

static int myce_coalition_live_tasks(uint64_t id, uint64_t *live) {
    if (!coalition_info_resource_usage) return ENOTSUP;
    // Only the stable prefix of coalition_resource_usage is needed.
    uint64_t counts[2] = {0, 0}; // tasks_started, tasks_exited
    errno = 0;
    if (coalition_info_resource_usage(id, counts, sizeof(counts)) != 0) return errno ? errno : EIO;
    if (counts[0] == 0 || counts[1] > counts[0]) return EIO;
    *live = counts[0] - counts[1];
    return 0;
}

static int myce_has_audittoken_signal(void) {
    return proc_signal_with_audittoken != NULL;
}

static int myce_kill_coalition_member(int pid, uint64_t id) {
    uint64_t actual;
    if (myce_resource_coalition(pid, &actual) != 0 || actual != id) return 0;

    struct myce_proc_unique_id_info info;
    errno = 0;
    if (proc_pidinfo(pid, myce_proc_unique_id, 0, &info, sizeof(info)) != sizeof(info)) {
        return errno ? errno : EIO;
    }
    // Recheck membership after reading the PID version, then use the
    // kernel's PID-version-checked signal so a recycled PID cannot be hit.
    if (myce_resource_coalition(pid, &actual) != 0 || actual != id) return 0;
    audit_token_t token = { .val = {0, 0, 0, 0, 0, pid, 0, info.pid_version} };
    return proc_signal_with_audittoken(&token, SIGKILL);
}
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// Only the already verified, per-attempt launchd service uses this check.
// XNU inherits its resource coalition across fork and exec, independently of
// PGID, SID and reparenting. An ordinary process cannot switch coalitions.
func custodianDescendantCheck() (func(bool) error, error) {
	if C.myce_has_audittoken_signal() == 0 {
		return nil, fmt.Errorf("signal custodian descendants by audit token: %w", syscall.ENOTSUP)
	}
	self := os.Getpid()
	var id C.uint64_t
	if rc := C.myce_resource_coalition(C.int(self), &id); rc != 0 {
		return nil, fmt.Errorf("read custodian resource coalition: %w", syscall.Errno(rc))
	}
	liveTasks := func() (uint64, error) {
		var count C.uint64_t
		if rc := C.myce_coalition_live_tasks(id, &count); rc != 0 {
			return 0, fmt.Errorf("read custodian coalition task count: %w", syscall.Errno(rc))
		}
		return uint64(count), nil
	}
	count, err := liveTasks()
	if err != nil {
		return nil, err
	}
	if id == 0 || count != 1 {
		return nil, errors.New("custodian does not have a private resource coalition at launch")
	}
	return func(allowKill bool) error {
		count, err := liveTasks()
		if err != nil || count == 1 {
			return err // The trusted custodian is the only remaining task.
		}
		if count == 0 {
			return errors.New("custodian missing from its resource coalition")
		}
		pending := errors.New("waiting for custodian descendants to exit")
		if !allowKill {
			return pending // An existing accelerator stop grace still applies.
		}
		// The process list only supplies targets. Even an incomplete or stale
		// list cannot confirm release, which always requires the kernel count.
		procs, err := unix.SysctlKinfoProcSlice("kern.proc.all")
		if err != nil {
			return fmt.Errorf("find remaining custodian descendants: %w", err)
		}
		for _, p := range procs {
			pid := int(p.Proc.P_pid)
			if pid <= 1 || pid == self || p.Proc.P_stat == 5 {
				continue
			}
			if rc := C.myce_kill_coalition_member(C.int(pid), id); rc != 0 && rc != C.ESRCH {
				err = errors.Join(err, syscall.Errno(rc))
			}
		}
		return errors.Join(pending, err)
	}, nil
}
