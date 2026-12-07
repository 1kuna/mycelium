package myce

import (
	"strings"
)

// Version zero is a valid hardware-facts profile. Missing facts are not capacity.
func validateCurrentCheckin(c Checkin) error {
	m := &c.Machine
	if m.ID == "" || m.Session == "" {
		return currentProtocolError("current worker protocol requires machine and session identity")
	}
	p := m.CapabilityProfile
	if p == nil || p.Version != 0 || (p.MemoryLayout != "separate" && p.MemoryLayout != "unified") {
		return currentProtocolError("current worker protocol requires a valid capability profile (version 0)")
	}
	if (m.HostMemoryBudgetGB > 0 || strings.HasPrefix(m.MemoryEnforcement, "memory ceilings enforced")) && (!m.HostMemoryMeasured || m.HostMemoryError != "") {
		return currentProtocolError("enforced host requires measured system RAM")
	}
	return nil
}

func currentProtocolError(message string) error {
	return &HTTPError{Status: 426, Code: "worker_protocol_invalid", Message: message}
}

// Previous-release workers send these additive fields only after the queue
// advertises them on a worker reply. Current workers always send them.
const faultEvidenceProtocol = "fault-evidence-v1"
const faultEvidenceHeader = "X-Myce-Fault-Evidence"
const hostRAMGateHeader = "X-Myce-Host-RAM-Gate"
const hostRAMGateProtocol = "host-ram-gate-v1"

const resourceProtocol = "attempt-resources-v1"
const resourceProtocolHeader = "X-Myce-Resource-Telemetry"
const cpuPressureProtocolHeader = "X-Myce-CPU-Pressure"
const cpuPressureProtocol = "cpu-pressure-v1"

const unifiedMemoryProtocol = "unified-attempt-memory-v1"
const hostMemorySampleProtocol = "host-memory-sample-v1"
const probeMemoryProtocol = "cpu-probe-memory-v1"

const hostHygieneProtocol = "host-hygiene-v1"

// Queues advertising this accept foreign-consumer owner, age, GPU memory and
// per-service totals; strict older queues receive the original foreign shape.
const hostForeignProtocol = "host-foreign-v2"
const hostCollectionProtocol = "worker-collection-v1"
const hostMountProgressProtocol = "mount-progress-v1"
