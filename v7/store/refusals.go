package store

import (
	"encoding/json"
	"time"

	"mycelium/v7/contract"
)

// oldRefusals are the separate records a job and a machine kept until Dec 2026.
// A live job may still have them when the queue is updated, and its next change
// stores them as Refusals.
type oldRefusals struct {
	Refused map[string]int                  `json:"refused"`
	Launch  map[string]map[string]oldLaunch `json:"launch_failures"`
	Load    map[string]map[string]oldLaunch `json:"load_failures"`
	Disk    map[string]contract.Refusal     `json:"disk_retries"` // these fields kept their names
	RAM     map[string]struct {
		At      time.Time `json:"at"`
		Usable  uint64    `json:"usable"`
		Blocked bool      `json:"blocked"`
		Reason  string    `json:"reason"`
		Needs   uint64    `json:"needs"`
		Held    uint64    `json:"held"`
	} `json:"ram_retries"`
}

type oldLaunch struct {
	contract.WorkerID
	Detail      string     `json:"detail"`
	Until       *time.Time `json:"until"`
	Failures    int        `json:"failures"`
	Unsupported bool       `json:"unsupported"`
	Cache       bool       `json:"cache"`
	Setup       bool       `json:"setup"`
}

func (o oldLaunch) refusal(machine, variant string) contract.Refusal {
	r := contract.Refusal{Machine: machine, Variant: variant, Kind: contract.RefusedLaunch, Reason: o.Detail, Worker: o.WorkerID}
	switch {
	case o.Unsupported:
		r.Kind = contract.RefusedPlatform
	case o.Cache:
		r.Kind = contract.RefusedCache
	case o.Setup:
		r.Kind = contract.RefusedSetup
	}
	if o.Until != nil {
		r = r.Again(contract.Refusal{Kind: r.Kind, Worker: r.Worker, Times: max(0, o.Failures-1)})
		r.At, r.Times = o.Until.Add(-r.After), o.Failures
	}
	return r
}

func (o *oldRefusals) ofJob() (rs contract.Refusals) {
	for machine, routes := range o.Launch {
		for variant, f := range routes {
			rs = rs.With(f.refusal(machine, variant))
		}
	}
	for machine, n := range o.Refused { // it counted most failed launches too
		if n -= rs.Times(machine); n > 0 {
			rs = rs.With(contract.Refusal{Machine: machine, Kind: contract.RefusedOnce, Times: n})
		}
	}
	for machine, r := range o.Disk {
		r.Machine, r.Kind = machine, contract.RefusedDisk
		rs = rs.With(r)
	}
	for machine, f := range o.RAM {
		r := contract.Refusal{Machine: machine, Kind: contract.RefusedRAM, At: f.At, Reason: f.Reason, Room: map[string]uint64{"ram": f.Usable}}
		if f.Blocked {
			r.Room["ram"] = 0
		}
		if f.Needs > 0 {
			r.Room, r.Need = nil, map[string]uint64{"ram": f.Needs}
		}
		if f.Held > 0 {
			r.Tried = map[string]uint64{"ram": f.Usable}
			r = r.Freed(f.Held)
		}
		rs = rs.With(r)
	}
	return rs
}

func (o *oldRefusals) ofMachine() map[contract.WorkKey]contract.Refusals {
	var all map[contract.WorkKey]contract.Refusals
	for work, routes := range o.Load {
		for variant, f := range routes {
			if all == nil {
				all = map[contract.WorkKey]contract.Refusals{}
			}
			all[contract.WorkKey(work)] = all[contract.WorkKey(work)].With(f.refusal("", variant))
		}
	}
	return all
}

func readOldRefusals(data []byte) (o oldRefusals, err error) {
	err = json.Unmarshal(data, &o)
	return o, err
}
