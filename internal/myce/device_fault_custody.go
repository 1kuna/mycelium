package myce

import (
	"log"
	"os"
	"slices"
	"time"
)

// Device use starts at the first payload gate in a process group and ends
// when cleanup verifies the group and its descendants are gone. The worker's
// allocation gives the exact set of cards the group could use.
type deviceUseSpan struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end,omitzero"`
}

// Caller holds p.mu across the gate so the fault scan never observes a
// registered supervisor as device use before it can launch payload code.
func (p *process) openDeviceUseGate(clock Clock, gate *os.File, message string) error {
	opensSpan := len(p.job.AllocatedDevices) > 0 && !p.job.Spec.Needs.cpuOnly() &&
		(len(p.deviceUse) == 0 || !p.deviceUse[len(p.deviceUse)-1].End.IsZero())
	var at time.Time
	if opensSpan {
		at = clock.Now()
	}
	if _, err := gate.WriteString(message); err != nil {
		return err
	}
	if opensSpan {
		p.deviceUse = append(p.deviceUse, deviceUseSpan{Start: at})
		p.saveDeviceUse()
	}
	return nil
}

func (p *process) endDeviceUse(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := len(p.deviceUse); n > 0 && p.deviceUse[n-1].End.IsZero() {
		p.deviceUse[n-1].End = at
		p.saveDeviceUse()
	}
}

// Detached payload gates publish directly beside the existing custodian
// records. The fault reader need not wait for the next periodic snapshot.
func (p *process) saveDeviceUse() {
	if p.deviceUseID != "" {
		if err := saveWorkerJSON(custodianDir(p.checkpointStopDir), custodianName(p.deviceUseID, "device-use"), p.deviceUse); err != nil {
			log.Printf("event=device_use_receipt_failed job=%s attempt=%d", p.job.ID, p.job.Attempt)
		}
	}
}

func (p *process) deviceUseSpans() []deviceUseSpan {
	if p.custodian != nil {
		return readCustodianDeviceUse(p.custodian.dir, p.custodian.id)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.deviceUse)
}

func readCustodianDeviceUse(dir, id string) []deviceUseSpan {
	var spans []deviceUseSpan
	if readCustodianJSON(dir, custodianName(id, "device-use"), &spans) != nil {
		return nil
	}
	return spans
}

func faultOwners(marks []teardownMark, device string, at time.Time, observed []FaultAttempt) []FaultAttempt {
	var owners []FaultAttempt
	for _, mark := range marks {
		if at.IsZero() || !slices.Contains(mark.devices, device) || !slices.ContainsFunc(mark.use, func(span deviceUseSpan) bool {
			return !at.Before(span.Start) && (span.End.IsZero() || !at.After(span.End))
		}) {
			continue
		}
		owner := mark.attempt
		sameAttempt := func(a FaultAttempt) bool { return a.Execution == owner.Execution && a.Session == owner.Session }
		if slices.ContainsFunc(owners, sameAttempt) {
			continue
		}
		if i := slices.IndexFunc(observed, sameAttempt); i >= 0 {
			owner = observed[i]
		}
		owner.OwnsDevice = true
		owners = append(owners, owner)
	}
	return owners
}
