package xefault

import (
	"encoding/json"
	"testing"

	"mycelium/v7/contract"
)

func TestParseXeJournalPrefixes(t *testing.T) {
	// Raw MESSAGE lines stripped of the dmesg or journal timestamp.
	// 6.12.6: https://gitlab.freedesktop.org/drm/xe/kernel/-/work_items/3926 (journal.log)
	// 6.14.0-rc4: https://github.com/intel-gpu/xekmd-backports/pull/47#issuecomment-2696066117
	// 6.17.1 GT-only TLB timeout: https://github.com/strongtz/i915-sriov-dkms/issues/370
	// 7.0.0 Tile/GT queue and page faults: https://github.com/intel/compute-runtime/issues/948
	// 7.1.1 Tile/GT reset: https://github.com/CachyOS/linux-cachyos/issues/892
	for _, tc := range []struct{ name, message, kind, gt string }{
		{"6.12 start", "xe 0000:03:00.0: [drm] GT0: reset started", contract.XPUGTStart, "GT0"},
		{"6.12 failed", "xe 0000:03:00.0: [drm] *ERROR* GT0: reset failed (-ETIMEDOUT)", contract.XPUGTFailed, "GT0"},
		{"6.12 queue", "xe 0000:03:00.0: [drm] GT0: Engine reset: engine_class=rcs, logical_mask: 0x1, guc_id=57", contract.XPUEngineReset, "GT0"},
		{"6.14 start", "xe 0000:00:02.0: [drm] GT0: reset started", contract.XPUGTStart, "GT0"},
		{"6.14 done", "xe 0000:00:02.0: [drm] GT0: reset done", contract.XPUGTDone, "GT0"},
		{"6.17 TLB", "xe 0000:00:02.3: [drm] *ERROR* GT0: TLB invalidation fence timeout, seqno=7012 recv=7011", contract.XPUTLBTimeout, "GT0"},
		{"7.0 queue", "xe 0000:c7:00.0: [drm] Tile0: GT0: Engine reset: engine_class=ccs, logical_mask: 0x1, guc_id=23, state=0x289", contract.XPUEngineReset, "Tile0: GT0"},
		{"7.0 page", "xe 0000:c7:00.0: [drm] Tile0: GT0: Fault response: Unsuccessful -ENOENT", contract.XPUPageFault, "Tile0: GT0"},
		{"7.1 start", "xe 0000:00:02.0: [drm] Tile0: GT0: reset started", contract.XPUGTStart, "Tile0: GT0"},
		{"7.1 failed", "xe 0000:00:02.0: [drm] *ERROR* Tile0: GT0: reset failed (-ETIMEDOUT)", contract.XPUGTFailed, "Tile0: GT0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			line, _ := json.Marshal(map[string]string{
				"MESSAGE":              tc.message,
				"__REALTIME_TIMESTAMP": "100000000",
			})
			if event, ok := ParseJournal(line); !ok || event.Kind != tc.kind || event.GT != tc.gt {
				t.Fatalf("parsed %+v, want %s on %s", event, tc.kind, tc.gt)
			}
		})
	}
}

const kernelLossRow = `{"_TRANSPORT":"driver","MESSAGE_ID":"e9bf28e6e834481bb6f48f548ad13606","MESSAGE":"Missed 40 kernel messages","__REALTIME_TIMESTAMP":"100000001"}`

func TestParseJournalKernelLoss(t *testing.T) {
	event, ok := ParseJournal([]byte(kernelLossRow))
	if !ok || event.Kind != KernelLoss || event.PCI != "" {
		t.Fatalf("journal loss was ignored: %+v", event)
	}
}
