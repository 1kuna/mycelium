package myce

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
)

// DeviceMaintenance is one accelerator's off-limits switch, keyed by stable
// identity, never a worker ordinal or session. The operator sets Disabled; a
// driver fault quarantine on the worker is the switch's other setter, and its
// health probe clears it. Turning the device on also clears the exact fault
// the operator saw (ClearFault), which the queue tells the worker to release;
// a newer or different fault stays. Enabled records retain the revision fence.
type DeviceMaintenance struct {
	Host       string         `json:"host"`
	Platform   string         `json:"platform"`
	Identity   string         `json:"identity"`
	Disabled   bool           `json:"disabled"`
	Reason     string         `json:"reason,omitempty"`
	ClearFault *FaultIdentity `json:"clear_fault,omitempty"`
	UpdatedAt  time.Time      `json:"updated_at"`
	Revision   uint64         `json:"revision"`
}

// FaultIdentity names one quarantine exactly: kernel fault event ids are
// boot-local and can repeat on a later boot.
type FaultIdentity struct {
	Event  string `json:"event"`
	BootID string `json:"boot_id"`
}

// deviceFaultClearProtocol: the queue accepts MachineDevice.Fault and can
// clear a quarantine. Workers send Fault only to queues advertising it.
const deviceFaultClearProtocol = "device-fault-clear-v1"

// DeviceFaultClear asks a worker to release a device's quarantine. It applies
// only while Fault is that device's current quarantine.
type DeviceFaultClear struct {
	Device string        `json:"device"` // platform:identity
	Fault  FaultIdentity `json:"fault"`
}

type DeviceMaintenanceRequest struct {
	Action     string  `json:"action"`
	Platform   string  `json:"platform"`
	Identity   string  `json:"identity"`
	Reason     string  `json:"reason,omitempty"`
	IfRevision *uint64 `json:"if_revision"`
	// ClearFault is the quarantine the operator saw; enable clears only it.
	ClearFault *FaultIdentity `json:"clear_fault,omitempty"`
}

func deviceMaintenanceKey(platform, identity string) string { return platform + ":" + identity }

func (q *Queue) deviceMaintenanceStatus(host string) []DeviceMaintenance {
	out := []DeviceMaintenance{}
	for _, p := range q.s.DeviceMaintenance[host] {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b DeviceMaintenance) int {
		return strings.Compare(deviceMaintenanceKey(a.Platform, a.Identity), deviceMaintenanceKey(b.Platform, b.Identity))
	})
	return out
}

// ResolveDevice accepts a displayed ID or a stable identity. The caller must
// send the resolved identity, never the ordinal, in its conditional mutation.
// Retained policy allows an absent device to be enabled by identity.
func (s HostMaintenanceStatus) ResolveDevice(selector string) (MachineDevice, error) {
	var matches []MachineDevice
	add := func(d MachineDevice) {
		if !slices.ContainsFunc(matches, func(old MachineDevice) bool { return old.Platform == d.Platform && old.Identity == d.Identity }) {
			matches = append(matches, d)
		}
	}
	for _, w := range s.Workers {
		for _, d := range w.Machine.Devices {
			if selector == d.ID || selector == d.Identity {
				add(d)
			}
		}
	}
	for _, p := range s.DeviceMaintenance {
		if selector == p.Identity {
			add(MachineDevice{Platform: p.Platform, Identity: p.Identity})
		}
	}
	if len(matches) != 1 {
		return MachineDevice{}, errors.New("DEVICE must resolve to exactly one stable inventory identity; inspect myce host status HOST")
	}
	return matches[0], nil
}

func (q *Queue) ChangeDeviceMaintenance(host string, r DeviceMaintenanceRequest) (HostMaintenanceStatus, error) {
	var out HostMaintenanceStatus
	if strings.TrimSpace(host) == "" || r.Platform == "" || r.Identity == "" || r.IfRevision == nil {
		return out, errors.New("host, platform, stable identity and if_revision are required")
	}
	if r.Action != "disable" && r.Action != "enable" || r.Action == "enable" && r.Reason != "" || r.Action == "disable" && r.ClearFault != nil {
		return out, errors.New("expected disable with optional reason, or enable with optional clear_fault")
	}
	err := q.update(func() error {
		if err := q.validateMachineNames([]string{host}); err != nil {
			return err
		}
		key := deviceMaintenanceKey(r.Platform, r.Identity)
		policy, known := q.s.DeviceMaintenance[host][key]
		if !known {
			for _, m := range q.s.Machines {
				if hostID(m) == host && m.Replacement == nil {
					known = known || slices.ContainsFunc(m.Devices, func(d MachineDevice) bool { return d.Platform == r.Platform && d.Identity == r.Identity })
				}
			}
		}
		if !known {
			return errors.New("unknown stable device identity on host")
		}
		if policy.Revision != *r.IfRevision {
			return ErrStale
		}
		var clearFault *FaultIdentity
		if r.ClearFault != nil {
			copy := *r.ClearFault
			clearFault = &copy
		}
		policy = DeviceMaintenance{Host: host, Platform: r.Platform, Identity: r.Identity, Disabled: r.Action == "disable", Reason: strings.TrimSpace(r.Reason), ClearFault: clearFault, UpdatedAt: q.clock.Now(), Revision: policy.Revision + 1}
		if q.s.DeviceMaintenance == nil {
			q.s.DeviceMaintenance = map[string]map[string]DeviceMaintenance{}
		}
		if q.s.DeviceMaintenance[host] == nil {
			q.s.DeviceMaintenance[host] = map[string]DeviceMaintenance{}
		}
		q.s.DeviceMaintenance[host][key] = policy
		if r.Action == "enable" {
			q.clearStoredDeviceExclusion(host, r.Platform, r.Identity)
		}
		q.maintain()
		out = q.hostMaintenanceStatus(host)
		return nil
	})
	return out, err
}

func (q *Queue) deviceAdmissionBlocked(m *Machine) bool {
	if m == nil || m.GPU == "cpu" {
		return false
	}
	if len(m.groupMembers) > 0 {
		return slices.ContainsFunc(m.groupMembers, q.deviceAdmissionBlocked)
	}
	// A shared interactive host lends CPU and RAM only.
	return q.s.HostMaintenance[hostID(m)].SharedHost != nil || q.deviceOff(m)
}

// deviceOff reports that an operator turned m's accelerator off.
func (q *Queue) deviceOff(m *Machine) bool {
	if m == nil || m.GPU == "cpu" {
		return false
	}
	if len(m.groupMembers) > 0 {
		return slices.ContainsFunc(m.groupMembers, q.deviceOff)
	}
	for _, d := range m.Devices {
		if d.ID == m.Device && d.Platform == m.GPU {
			return q.s.DeviceMaintenance[hostID(m)][deviceMaintenanceKey(d.Platform, d.Identity)].Disabled || q.storedExclusionMatches(hostID(m), d.Platform, d.Identity)
		}
	}
	return q.storedExclusionMatches(hostID(m), m.GPU, "")
}

// deviceFaultClears lists the quarantines on m that an operator turned on:
// only while the device still reports exactly the fault the operator saw.
func (q *Queue) deviceFaultClears(m *Machine) []DeviceFaultClear {
	var out []DeviceFaultClear
	for _, d := range m.Devices {
		clear := q.s.DeviceMaintenance[hostID(m)][deviceMaintenanceKey(d.Platform, d.Identity)].ClearFault
		if deviceFaultReason(d.Reason) && d.Fault != nil && clear != nil && *clear == *d.Fault {
			out = append(out, DeviceFaultClear{Device: deviceFaultKey(d), Fault: *clear})
		}
	}
	return out
}

const deviceMaintenanceStopCause = "planned_device_maintenance"

// Withdraw unstarted batch offers. Started attempts and their custody survive;
// the normal launch/Started fences serialize with the policy transaction.
func (q *Queue) maintainDeviceMaintenance() {
	for _, j := range q.liveJobs() {
		if j.State != "running" || j.StartedAt != nil || j.Spec.Needs.cpuOnly() {
			continue
		}
		if !q.deviceAdmissionBlocked(allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)) {
			continue
		}
		q.withdrawOffer(j, deviceMaintenanceStopCause, deviceMaintenanceStopCause)
		q.retainRelease(j)
	}
}

// withdrawOffer moves an unstarted offer off a host or device that went off
// limits. Waiting for its release and for the host is a capacity wait, not a
// failed start, so a relative start window pauses until it is offered again
// (#2599); an absolute start_by still binds.
func (q *Queue) withdrawOffer(j *Job, cause, why string) {
	q.moveAttempt(j, moveOrder{cause: cause, why: why})
	if wait := j.Spec.StartBy != nil && !absoluteStartBy(j); j.StartCapacityWaiting != wait {
		q.touchJob(j.ID).StartCapacityWaiting = wait
	}
}

func (a API) registerDeviceMaintenance(mux *requestMux) {
	mux.HandleFunc("POST /api/hosts/{id}/devices/maintenance", func(w http.ResponseWriter, r *http.Request) {
		var request DeviceMaintenanceRequest
		if !decode(w, r, &request) {
			return
		}
		status, err := a.Queue.ChangeDeviceMaintenance(r.PathValue("id"), request)
		respondOperation(w, status, err, "host_control_invalid")
	})
}
