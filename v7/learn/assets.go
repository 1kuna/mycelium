package learn

import (
	"math"
	"time"
)

// Assets learns which cached entries a machine should keep (#3373). An
// entry's value is its predicted reuse times the seconds it would take to
// produce again, per byte it holds. Reuse counts the attempts on this
// machine that read the entry, each newer attempt weighing older reads by
// the estimator's decay, so recent and frequent reuse both count. Projects
// declare nothing.
type Assets struct {
	Runs  uint64            `json:"runs"`            // attempts that read the cache
	Keys  map[string]*asset `json:"keys,omitempty"`  // cache key -> what reading it taught
	Bytes float64           `json:"bytes,omitempty"` // decayed bytes produced
	Secs  float64           `json:"secs,omitempty"`  // decayed seconds producing them
}

type asset struct {
	Reuse   float64 `json:"reuse"`             // decayed reads as of run At
	At      uint64  `json:"at"`                // run of the last read
	Seconds float64 `json:"seconds,omitempty"` // the last time producing it took
}

// Ran starts the next attempt's reads.
func (a *Assets) Ran() { a.Runs++ }

// Read records one attempt reading key. produced is how long fetching or
// building it took on a miss, and zero on a hit.
func (a *Assets) Read(key string, produced time.Duration, bytes uint64) {
	if a.Keys == nil {
		a.Keys = map[string]*asset{}
	}
	e := a.Keys[key]
	if e == nil {
		e = &asset{}
		a.Keys[key] = e
	}
	if e.Reuse == 0 || e.At != a.Runs {
		e.Reuse = e.reuse(a.Runs) + 1
		e.At = a.Runs
	}
	if produced > 0 {
		e.Seconds = produced.Seconds()
		a.Bytes = a.Bytes*decay + float64(bytes)
		a.Secs = a.Secs*decay + produced.Seconds()
	}
}

// Produced records what fetching key ahead of any read took, without
// counting a read.
func (a *Assets) Produced(key string, produced time.Duration, bytes uint64) {
	if a.Keys == nil {
		a.Keys = map[string]*asset{}
	}
	e := a.Keys[key]
	if e == nil {
		e = &asset{At: a.Runs}
		a.Keys[key] = e
	}
	if produced > 0 {
		e.Seconds = produced.Seconds()
		a.Bytes = a.Bytes*decay + float64(bytes)
		a.Secs = a.Secs*decay + produced.Seconds()
	}
}

func (e *asset) reuse(now uint64) float64 {
	return e.Reuse * math.Pow(decay, float64(now-min(now, e.At)))
}

// Value is key's worth per byte kept: reuse times the seconds to produce it
// again. recreate is the owner's measurement (a build's duration) when it
// has one; otherwise the last fetch's, or the machine's rate.
func (a *Assets) Value(key string, bytes uint64, recreate time.Duration) float64 {
	e := a.Keys[key]
	if e == nil {
		return 0
	}
	size := float64(max(bytes, 1))
	secs := recreate.Seconds()
	if secs == 0 {
		secs = e.Seconds
	}
	if secs == 0 && a.Secs > 0 {
		secs = size * a.Secs / a.Bytes
	}
	if secs == 0 {
		secs = size // no rate yet: rank by reuse alone
	}
	return e.reuse(a.Runs) * secs / size
}

// Forget drops what was learned about entries no longer stored once their
// reuse has decayed past a horizon of attempts without a read.
func (a *Assets) Forget(stored func(string) bool) {
	for key, e := range a.Keys {
		if !stored(key) && e.reuse(a.Runs) < math.Pow(decay, horizon) {
			delete(a.Keys, key)
		}
	}
}
