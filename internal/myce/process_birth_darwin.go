package myce

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func savedCustodianBoot(v custodianSnapshot) string {
	if validBootID(v.BootID) {
		return v.BootID
	}
	// Snapshots written before boot_id existed: a custodian that started
	// before the current boot belongs to a previous one.
	sec, _, _ := strings.Cut(v.Birth, ":")
	started, err := strconv.ParseInt(sec, 10, 64)
	boot, bootErr := unix.SysctlTimeval("kern.boottime")
	if err != nil || started <= 0 || bootErr != nil || started >= boot.Sec {
		return ""
	}
	return "before-current-boot"
}

func currentCustodianBoot() (string, error) {
	boot, err := unix.Sysctl("kern.bootsessionuuid")
	if err != nil {
		return "", err
	}
	boot = strings.ToLower(boot)
	if !validBootID(boot) {
		return "", errors.New("invalid macOS boot identity")
	}
	return boot, nil
}

func priorBootProcess(pid int, birth, _ string) bool {
	sec, usec, ok := strings.Cut(birth, ":")
	s, secErr := strconv.ParseUint(sec, 10, 64)
	us, usecErr := strconv.ParseUint(usec, 10, 64)
	if pid <= 0 || int(int32(pid)) != pid || !ok || secErr != nil || s == 0 || usecErr != nil || us >= 1000000 ||
		strconv.FormatUint(s, 10) != sec || strconv.FormatUint(us, 10) != usec {
		return false
	}
	// The snapshot stamps the unique helper that owns these records. Confirm
	// that none of their exact process births are visible in the current boot.
	current, err := processBirth(pid)
	return errors.Is(err, os.ErrNotExist) || err == nil && current != "" && current != birth
}

func processBirth(pid int) (string, error) {
	processes, err := unix.SysctlKinfoProcSlice("kern.proc.pid", pid)
	if err != nil {
		return "", err
	}
	if len(processes) == 0 {
		return "", os.ErrNotExist
	}
	p := processes[0]
	if p.Proc.P_pid != int32(pid) || p.Proc.P_stat == 5 {
		return "", os.ErrNotExist
	}
	return fmt.Sprintf("%d:%d", p.Proc.P_starttime.Sec, p.Proc.P_starttime.Usec), nil
}
