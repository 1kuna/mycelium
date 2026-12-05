package myce

import (
	"io/fs"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

const staleDeviceGroupCapability = "stale_device_group:"

var deviceGroups = [...]string{"kvm", "render", "video"}

func localStaleDeviceGroups() []string {
	groups, err := os.Getgroups()
	if err != nil {
		return nil
	}
	// Device permissions also recognize the effective primary group.
	return staleDeviceGroups(os.DirFS("/etc"), strconv.Itoa(os.Geteuid()), append(groups, os.Getegid()))
}

// Read both local account files each check-in. os/user caches the current
// user's passwd record, including the primary GID used by GroupIds.
func staleDeviceGroups(db fs.FS, uid string, process []int) []string {
	passwd, err := fs.ReadFile(db, "passwd")
	if err != nil {
		return nil
	}
	accountName, primary, ok := deviceGroupAccount(string(passwd), uid)
	if !ok {
		return nil
	}
	groups, err := fs.ReadFile(db, "group")
	if err != nil {
		return nil
	}
	memberships := map[int]bool{primary: true}
	deviceGIDs := map[string]int{}
	for _, line := range strings.Split(string(groups), "\n") {
		fields := strings.Split(strings.TrimSpace(line), ":")
		if len(fields) != 4 || fields[0] == "" || strings.ContainsAny(fields[0][:1], "#+-") {
			continue
		}
		gid, err := strconv.ParseUint(fields[2], 10, 32)
		if err != nil {
			continue
		}
		if slices.Contains(strings.Split(fields[3], ","), accountName) {
			memberships[int(gid)] = true
		}
		if _, known := deviceGIDs[fields[0]]; !known && slices.Contains(deviceGroups[:], fields[0]) {
			deviceGIDs[fields[0]] = int(gid)
		}
	}
	var missing []string
	for _, name := range deviceGroups {
		if gid, known := deviceGIDs[name]; known && memberships[gid] && !slices.Contains(process, gid) {
			missing = append(missing, name)
		}
	}
	return missing
}

func deviceGroupAccount(passwd, uid string) (name string, gid int, ok bool) {
	for _, line := range strings.Split(passwd, "\n") {
		fields := strings.SplitN(strings.TrimSpace(line), ":", 7)
		if len(fields) != 7 || fields[2] != uid || fields[0] == "" || strings.ContainsAny(fields[0][:1], "#+-") {
			continue
		}
		primary, err := strconv.ParseUint(fields[3], 10, 32)
		return fields[0], int(primary), err == nil
	}
	return "", 0, false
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
