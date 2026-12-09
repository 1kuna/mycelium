package core

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A move can teach R5 only when the current R4 rule would have ordered it.
// Keep the actual cause and peak on the attempt for status and history.
func excludeUnprovenMemoryStop(o *contract.Observation, a *store.Attempt) {
	if o.Outcome == contract.OutcomeJobFault && a.Cause != nil &&
		a.Cause.Code == contract.CauseMemoryOverExpected && !provenMemoryStop(a) {
		o.Outcome = contract.OutcomePlanned
	}
}

func provenMemoryStop(a *store.Attempt) bool {
	if a.StartedAt == nil {
		return false
	}
	if a.Cause.RAMAtReserve {
		return true
	}
	if a.Cause.Reason == "" {
		return a.Stop != nil && a.Stop.Cause == contract.StopMemory && a.Stop.RAMAtReserve
	}
	// Older workers kept only a human-readable reading. The older keep
	// threshold and unqualified queue moves cannot establish a shortage.
	// Equal rounded readings cannot prove which side of the reserve it was.
	name, reading, ok := strings.Cut(a.Cause.Reason, ": footprint ")
	if !ok || (name != "host RAM" && name != "unified memory") {
		return false
	}
	_, reading, ok = strings.Cut(reading, "(free ")
	var free, reserve float64
	n, _ := fmt.Sscanf(reading, "%f GiB, reserve %f GiB,", &free, &reserve)
	return ok && n == 2 && free >= 0 && free < reserve
}

// loadObservations replays old observations with the stop evidence stored
// on the attempts that produced them. Read each affected job's attempts
// once, using the job index. Imported observations can lack an attempt
// with matching provenance and retain their original attribution.
func (q *Queue) loadObservations(tx *store.Tx) error {
	stops := map[string][]*store.Attempt{}
	return tx.Scan(store.Observations, "", nil, func(_ string, data []byte) error {
		var o contract.Observation
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if o.Outcome == contract.OutcomeJobFault && o.Job != "" && len(o.Peaks) != 0 {
			as, seen := stops[o.Job]
			if !seen {
				if err := tx.Attempts("job=?", []any{o.Job}, func(a *store.Attempt) error {
					if a.EndedAt != nil && a.Cause != nil && a.Cause.Code == contract.CauseMemoryOverExpected {
						as = append(as, a)
					}
					return nil
				}); err != nil {
					return err
				}
				stops[o.Job] = as
			}
			for _, a := range as {
				if a.VariantKey == o.Variant && a.Machine == o.Machine && a.EndedAt.Equal(o.At) && maps.Equal(a.Peaks, o.Peaks) {
					excludeUnprovenMemoryStop(&o, a)
					break
				}
			}
		}
		q.obs = append(q.obs, o)
		return nil
	})
}
