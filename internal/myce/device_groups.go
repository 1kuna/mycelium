package myce

import (
	"os"
	"os/user"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

const staleDeviceGroupCapability = "stale_device_group:"

var deviceGroups = [...]string{"kvm", "render", "video"}

func localStaleDeviceGroups() []string {
	account, err := LookupWorkerAccount("")
	if err != nil {
		return nil
	}
	groups, err := os.Getgroups()
	if err != nil {
		return nil
	}
	// Device permissions also recognize the effective primary group.
	return staleDeviceGroups(account.Groups, append(groups, os.Getegid()), user.LookupGroup)
}

func staleDeviceGroups(account []uint32, process []int, lookup func(string) (*user.Group, error)) []string {
	var missing []string
	for _, name := range deviceGroups {
		group, err := lookup(name)
		if err != nil {
			continue
		}
		gid, err := strconv.ParseUint(group.Gid, 10, 32)
		if err == nil && slices.Contains(account, uint32(gid)) && !slices.Contains(process, int(gid)) {
			missing = append(missing, name)
		}
	}
	return missing
}

func (w Worker) reportDeviceGroups(m *Machine) {
	probe := w.deviceGroupProbe
	if probe == nil {
		if runtime.GOOS != "linux" || w.ServiceConfig == nil || workerSyntheticMemoryHost {
			return
		}
		probe = localStaleDeviceGroups
	}
	// Like other host findings, this uses the existing capability list so a
	// predecessor queue can accept the same check-in during a rolling upgrade.
	for _, name := range probe() {
		m.Capabilities = append(m.Capabilities, staleDeviceGroupCapability+name)
	}
}

func deviceGroupFinding(m Machine) string {
	var missing []string
	for _, name := range deviceGroups {
		if slices.Contains(m.Capabilities, staleDeviceGroupCapability+name) {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return ""
	}
	return "worker " + m.ID + ": the process lacks device groups now assigned to its account (" + strings.Join(missing, ", ") + "). When the host is idle, restart the user service manager or reboot the host."
}
