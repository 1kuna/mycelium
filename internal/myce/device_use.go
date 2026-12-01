package myce

import (
	"slices"
	"strings"
	"time"
)

// DeviceUse is queue-owned assignment history. Stable hardware identity keeps
// history across sessions, driver updates and inventory ordinal changes.
type DeviceUse struct {
	Host           string    `json:"host"`
	Platform       string    `json:"platform"`
	Identity       string    `json:"identity"`
	LastAssignedAt time.Time `json:"last_assigned_at"`
	Assignments    uint64    `json:"assignments"`
}

func deviceUseKey(host string, d MachineDevice) string {
	return identityHash([]string{host, d.Platform, d.Identity})
}

func (q *Queue) recordDeviceUse(m *Machine) {
	for _, d := range m.Devices {
		if !slices.Contains(targetDevices(m), d.ID) {
			continue
		}
		if q.s.DeviceUse == nil {
			q.s.DeviceUse = map[string]DeviceUse{}
		}
		key := deviceUseKey(hostID(m), d)
		use := q.s.DeviceUse[key]
		use.Host, use.Platform, use.Identity = hostID(m), d.Platform, d.Identity
		use.LastAssignedAt = q.clock.Now()
		use.Assignments++
		q.s.DeviceUse[key] = use
	}
}

func (q *Queue) deviceUseOn(m *Machine) DeviceUse {
	for _, d := range m.Devices {
		if d.ID == m.Device {
			return q.s.DeviceUse[deviceUseKey(hostID(m), d)]
		}
	}
	return DeviceUse{}
}

func (q *Queue) deviceUseStatus(host string) []DeviceUse {
	out := []DeviceUse{}
	for _, use := range q.s.DeviceUse {
		if use.Host == host {
			out = append(out, use)
		}
	}
	slices.SortFunc(out, func(a, b DeviceUse) int {
		return strings.Compare(deviceMaintenanceKey(a.Platform, a.Identity), deviceMaintenanceKey(b.Platform, b.Identity))
	})
	return out
}
