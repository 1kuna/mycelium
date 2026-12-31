package contract

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"
)

// Refusal is why a machine could not take a job, and what the machine showed
// then. The job stays away until the machine shows something else, or until the
// wait is over. It is the only record of that: the planners, the check of a
// grant before it is sent, and builds all read this one.
type Refusal struct {
	Machine string `json:"machine,omitempty"`
	Variant string `json:"variant,omitempty"` // a failed launch speaks for one variant, all else for any
	Recipe  string `json:"recipe,omitempty"`  // exact environment recipe that failed to build
	Kind    string `json:"kind"`
	Reason  string `json:"reason,omitempty"`

	// At is when: by the queue's clock for a launch, and by the worker's
	// reading of the room for disk and RAM.
	At    time.Time     `json:"at"`
	Times int           `json:"times,omitempty"` // in a row
	After time.Duration `json:"after,omitempty"` // how long to stay away, unless what it lacked shows sooner

	Worker WorkerID `json:"worker,omitzero"` // the worker a launch failed on. Another may do better

	// The room there was, by volume or "ram". Room is what the refusal found,
	// and Tried also has what the try itself gave back after it. Need is what
	// the next try needs at least, absent when nothing says.
	Room  map[string]uint64 `json:"room,omitempty"`
	Tried map[string]uint64 `json:"tried,omitempty"`
	Need  map[string]uint64 `json:"need,omitempty"`

	// LaunchRAM is the grant that would have fit the worker's accounting
	// at a RefusedAdmission. Zero means none of this grant would have fit.
	LaunchRAM uint64 `json:"launch_ram,omitempty"`

	// Content is the shared cache entry a refused write was for, and
	// ContentBytes its part of Need. Another job may bring it in.
	Content      string `json:"content,omitempty"`
	ContentBytes uint64 `json:"content_bytes,omitempty"`

	// Kept counts the refusals of launches the machine had made disk room for,
	// up to the last one, at KeptAt. See Presses.
	Kept   int       `json:"kept,omitempty"`
	KeptAt time.Time `json:"kept_at,omitzero"`

	// Stopped marks runs the worker stopped as the RAM ran out, though the job
	// kept to its size. It stays when the job starts there again: see StoppedAfter.
	Stopped bool `json:"stopped,omitempty"`
}

// The kinds of Refusal. The launch kinds replace each other.
const (
	RefusedLaunch   = "launch"
	RefusedSetup    = "setup"       // its environment could not be built, for a reason not known to be the job's
	RefusedPlatform = "unsupported" // its packages can't be installed on this platform
	RefusedCache    = "cache"       // it lacked RAM only because file cache held it

	RefusedOnce      = "once" // turned down with nothing to wait for. It counts against the machine
	RefusedDisk      = "disk"
	RefusedRAM       = "ram"
	RefusedAdmission = "ram_admission" // the worker found less room than its grant needed
)

// WorkerID is a worker as a failed launch met it.
type WorkerID struct {
	Session     string `json:"session,omitempty"`
	Version     string `json:"version,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

func (m *MachineView) Worker() WorkerID {
	return WorkerID{m.Session, m.Version, m.Inventory.Fingerprint}
}

func (r Refusal) launch() bool {
	switch r.Kind {
	case RefusedLaunch, RefusedSetup, RefusedPlatform, RefusedCache:
		return true
	}
	return false
}

// Refusals holds at most one Refusal of a kind for a machine and variant. It is
// shared once made, so changes return a copy.
type Refusals []Refusal

func (rs Refusals) find(machine, variant, kind string) Refusal {
	like := Refusal{Machine: machine, Variant: variant, Kind: kind}
	if i := slices.IndexFunc(rs, like.replaces); i >= 0 {
		return rs[i]
	}
	return Refusal{}
}

func (r Refusal) replaces(old Refusal) bool {
	return r.Machine == old.Machine && r.Variant == old.Variant && (r.Kind == old.Kind || r.launch() && old.launch())
}

// Launch is the last launch of variant that failed on machine, Disk the last
// write there that found no room, and RAM the same for memory. Each is the zero
// Refusal, which stands in nothing's way, if there is none.
func (rs Refusals) Launch(machine, variant string) Refusal {
	return rs.find(machine, variant, RefusedLaunch)
}
func (rs Refusals) Disk(machine string) Refusal { return rs.find(machine, "", RefusedDisk) }
func (rs Refusals) RAM(machine string) Refusal  { return rs.find(machine, "", RefusedRAM) }
func (rs Refusals) Admission(machine, variant string) Refusal {
	return rs.find(machine, variant, RefusedAdmission)
}

// Times is how often in a row machine itself turned the job down. Room that ran
// short says nothing against a machine.
func (rs Refusals) Times(machine string) int {
	launches := 0
	for _, r := range rs {
		if r.Machine == machine && r.launch() {
			launches = max(launches, r.Times)
		}
	}
	return launches + rs.find(machine, "", RefusedOnce).Times
}

// With has r in place of the one before it.
func (rs Refusals) With(r Refusal) Refusals {
	return append(rs.Without(r.replaces), r)
}

// Once counts a refusal by machine that leaves nothing to wait for.
func (rs Refusals) Once(machine string, now time.Time) Refusals {
	return rs.With(Refusal{Machine: machine, Kind: RefusedOnce, At: now, Times: rs.find(machine, "", RefusedOnce).Times + 1})
}

// Press says whether machine may still make room for the job: see Presses.
func (rs Refusals) Press(machine string, now time.Time) bool {
	return rs.Disk(machine).Presses(now) && rs.RAM(machine).Presses(now)
}

func (rs Refusals) Without(gone func(Refusal) bool) Refusals {
	var kept Refusals
	for _, r := range rs {
		if !gone(r) {
			kept = append(kept, r)
		}
	}
	return kept
}

// RefusedBy lists what may still keep j from starting variant on m, the first
// to say first. An engine also has what earlier engines of its recipe met.
func (j *JobView) RefusedBy(m *MachineView, variant string) []Refusal {
	engine := m.Refusals[j.Work]
	if !j.Replica {
		engine = nil
	}
	if len(j.Refusals)+len(engine) == 0 {
		return nil
	}
	return slices.DeleteFunc([]Refusal{j.Refusals.Launch(m.ID, variant), engine.Launch("", variant), j.Refusals.Disk(m.ID), j.Refusals.RAM(m.ID),
		j.Refusals.Admission(m.ID, variant)},
		func(r Refusal) bool { return r.Kind == "" })
}

// Stands says whether r keeps its job off m at now. Where the room it needs is
// known, more room counts as soon as a newer reading shows it, and it is for
// the planner to weigh or make.
func (r Refusal) Stands(m *MachineView, now time.Time) bool {
	switch {
	case r.launch():
		return r.Holds(m.Worker(), now)
	case r.Kind == RefusedAdmission:
		return r.Worker == m.Worker() && (!r.freshAdmission(m) ||
			m.Sample.UsableRAM() < r.Need["ram"] && m.Sample.At.Before(r.At.Add(r.After)))
	case r.Kind == RefusedRAM && len(r.Need) > 0: // it waits for a larger opening, not for a later reading
		return r.delayed(m)
	case r.Kind == RefusedDisk || r.Kind == RefusedRAM:
		return r.early(m) || len(r.Need) == 0 && r.short(m)
	}
	return false
}

// freshAdmission returns whether there is a new room reading from the worker
// that refused the grant.
func (r Refusal) freshAdmission(m *MachineView) bool {
	return !m.Sample.MemoryStale && m.Sample.At.After(r.At)
}

// AdmissionLimit leaves a smaller trial when the old grant was a guess. A
// reading that confirms more room can restore the original guess at once.
func (r Refusal) AdmissionLimit(m *MachineView) uint64 {
	if r.Kind == RefusedAdmission && r.Worker == m.Worker() && r.freshAdmission(m) && m.Sample.UsableRAM() < r.Need["ram"] {
		return r.LaunchRAM
	}
	return 0
}

// AdmissionRetry compares new readings with the opening that actually earned
// the grant. The try may itself have lowered the rejected reading. Leave a
// bounded retry for jobs that fit exactly when the shortage was transient.
func (r Refusal) AdmissionRetry(last Refusal, planned uint64) Refusal {
	read := r.Tried["ram"]
	short := r.Need["ram"] - min(r.Need["ram"], read)
	r.Need = map[string]uint64{"ram": AddBytes(max(read, planned), short)}
	r.After = 5 * MemoryPeriod
	if r.Worker == last.Worker && planned < last.Need["ram"] {
		r.After = min(ownRAMDelay, max(r.After, 2*last.After))
	}
	return r
}

// Lacks says whether m still lacks the room r found missing, or must be left
// alone as refusals there repeat.
func (r Refusal) Lacks(m *MachineView) bool { return r.Kind != "" && (r.early(m) || r.short(m)) }

// OnlyDelayed says whether the write would fit on m, so its room is worth
// keeping until the delay ends.
func (r Refusal) OnlyDelayed(m *MachineView) bool { return !r.short(m) && r.delayed(m) }

// Until is when to try again, or nil if no time changes anything.
func (r Refusal) Until() *time.Time {
	if r.After == 0 {
		return nil
	}
	until := r.At.Add(r.After)
	return &until
}

// Holds reports whether a launch would still meet the worker it failed on, too soon.
func (r Refusal) Holds(on WorkerID, now time.Time) bool {
	until := r.Until()
	return r.launch() && r.Worker == on && (until == nil || now.Before(*until))
}

// A launch that keeps failing waits longer each time, up to this.
const maxLaunchRetryDelay = 32 * EnvironmentRetryDelay

// SetupDisproves is how long a command that began can still speak against an
// earlier failure: none before it is Recent after that.
const SetupDisproves = 2 * maxLaunchRetryDelay

// Recent reports whether another failed launch would follow this one in a row.
func (r Refusal) Recent(on WorkerID, now time.Time) bool {
	return r.Holds(on, now.Add(-maxLaunchRetryDelay))
}

// Again paces r, a launch that failed after last: later each time in a row.
func (r Refusal) Again(last Refusal) Refusal {
	if !last.Recent(r.Worker, r.At) {
		last.Times = 0
	}
	r.Times = last.Times + 1
	r.After = min(EnvironmentRetryDelay<<min(r.Times-1, 10), maxLaunchRetryDelay)
	return r
}

// few is how many failures in a row may be bad luck.
const few = 3

// Presses says whether the machine may still make room for this work: stop
// other work for it, or keep disk free for it. After a few refusals that did
// not help, so it leaves the others alone and only takes room that is free. It
// presses once more after each of ever longer waits, or room that others always
// use would never come to it. Runs stopped as the RAM ran out count the same,
// but wait 64 minutes at most: see StoppedAfter.
func (r Refusal) Presses(now time.Time) bool {
	if r.Stopped {
		return r.Times < few || now.After(r.At.Add(maxDiskDelay<<min(r.Times-few, 1)))
	}
	return r.Kept < few || now.After(r.KeptAt.Add(maxDiskDelay<<min(r.Kept-few, 6)))
}

// The delay only has to prevent a tight loop. While production's room is kept
// from other work, a long one would leave the machine idle.
const (
	maxDiskDelay           = 32 * time.Minute
	maxProductionDiskDelay = 2 * time.Minute
)

// ownRAMDelay is the wait while a machine has only what the job itself gave
// back: that is no more room than it had, and without a wait it would start
// and fail every second. Others may have given back room that no reading
// showed, so the wait is short: a try every 15 s costs little, and nobody
// misses 15 s.
const ownRAMDelay = 15 * time.Second

// Freed adds what the refused try itself held, which is free again. A kernel
// kill can take other jobs with it, and the next try needs the machine emptied,
// so each kill in a row doubles the delay.
func (r Refusal) Freed(ram uint64) Refusal {
	if ram > 0 {
		r.Tried, r.After = map[string]uint64{"ram": AddBytes(r.Tried["ram"], ram)}, doubling(r.Times)
	}
	return r
}

// doubling is the delay after times runs in a row ended for memory, 64 minutes
// at most: a job that no machine can hold soon leaves the others alone, and one
// that can run loses no night to it.
func doubling(times int) time.Duration { return ownRAMDelay << min(max(0, times-1), 8) }

// StoppedAfter counts r, a run the worker stopped as the RAM ran out though the
// job kept to its size, after last. It had room to start in. Other programs that
// come and go let it start each time and never finish, and others are stopped
// for it. So from the third in a row the delay doubles, and Presses holds.
// Clearly more room than the job has tried there starts the count again.
func (r Refusal) StoppedAfter(last Refusal, room uint64) Refusal {
	if !last.Stopped {
		last = Refusal{}
	}
	if !clearlyMore(room, last.Tried["ram"]) {
		r.Times = last.Times
	}
	r.Times++
	r.Stopped, r.Tried = true, map[string]uint64{"ram": max(room, last.Tried["ram"])}
	if r.Times >= few {
		r.After = doubling(r.Times)
	}
	return r
}

// NotLaunched is the count r after a launch there was refused for RAM. That run
// never began, so it neither adds to the count nor ends it.
func (r Refusal) NotLaunched(refused Refusal) Refusal {
	r.At, r.After = refused.At, doubling(r.Times)
	r.Tried = map[string]uint64{"ram": max(r.Tried["ram"], refused.Tried["ram"])}
	return r
}

func clearlyMore(room, tried uint64) bool { return room > AddBytes(tried, max(tried/8, 1<<30)) }

// Next is what the owner of a job that keeps ending for memory can do. One kill
// or two stops ask nothing of them.
func (r Refusal) Next() string {
	switch {
	case r.Kind != RefusedRAM || r.Times < 2 || r.Stopped && r.Times < few:
		return ""
	case r.Stopped:
		return "other programs on that machine leave too little room for it: use a machine with more memory, or make the job smaller. If they close, it starts by itself"
	}
	return "it probably uses more memory than it was given: cancel it, then lower its memory use or batch size, or state a larger memory_gb if a machine has more. If other programs filled the machine, wait"
}

// Following spaces out r, the disk refusal of a launch granted at granted on
// the machine that already gave last: a reading that says the write fits was
// wrong last time. The delay halves for each maxDiskDelay without a refusal
// since it ended.
func (r Refusal) Following(last Refusal, granted time.Time, production bool) Refusal {
	if last.Kind == "" {
		return r
	}
	r.Kept, r.KeptAt = last.Kept, last.KeptAt
	if r.At.Equal(last.At) {
		r.After, r.Tried = last.After, last.Tried // the same one, reported again
		return r
	}
	if last.Presses(granted) {
		r.Kept, r.KeptAt = last.Kept+1, r.At
	}
	most := maxDiskDelay
	if production && r.Presses(r.At) {
		most = maxProductionDiskDelay
	}
	quiet := max(0, r.At.Sub(last.At)-last.After) / maxDiskDelay
	if faded := last.After >> min(quiet, 63); quiet == 0 || faded >= time.Minute {
		r.After = min(max(2*faded, time.Minute), most)
	}
	return r
}

// FreeRoom is the room on each volume beside the writes held there.
func (s Sample) FreeRoom() map[string]uint64 {
	room := make(map[string]uint64, len(s.Disk))
	for _, v := range s.Disk {
		room[v.ID] = v.free()
	}
	return room
}

func (v DiskVolume) free() uint64 {
	room := v.RoomBytes
	for _, write := range v.Writes {
		room -= min(room, write.Remaining)
	}
	return room
}

// OutOfDisk is the refusal of a write on this reading. The operation can stage
// on either worker volume, so it keeps their readings separate. Other volumes
// can't make the refused write fit.
func (s Sample) OutOfDisk(reason string) Refusal {
	r := Refusal{Kind: RefusedDisk, Reason: reason, At: s.diskAt(), Room: make(map[string]uint64, len(s.Disk)), Tried: make(map[string]uint64, len(s.Disk))}
	for _, v := range s.Disk {
		if s.staged(v) {
			r.Room[v.ID], r.Tried[v.ID] = v.RoomBytes, v.free()
		}
	}
	return r
}

func (s Sample) staged(v DiskVolume) bool { return v.StateRoot || v.CacheRoot || !s.HasVolumeLedger() }

// OutOfRAM is the refusal of an allocation on this reading.
func (s Sample) OutOfRAM(reason string) Refusal {
	usable, open := s.ram()
	r := Refusal{Kind: RefusedRAM, Reason: reason, At: s.At, Room: map[string]uint64{"ram": 0}, Tried: map[string]uint64{"ram": usable}}
	if open {
		r.Room["ram"] = usable
	}
	return r
}

// RefusedGrant records the opening and the shortfall at local host admission.
func (s Sample) RefusedGrant(reason string, grant, short uint64) Refusal {
	r := s.OutOfRAM(reason)
	r.Kind = RefusedAdmission
	r.Need = map[string]uint64{"ram": AddBytes(r.Tried["ram"], short)}
	r.LaunchRAM = grant - min(grant, short)
	return r
}

// RAMReserve is what the machine keeps free of its RAM.
func (s Sample) RAMReserve() uint64 {
	for _, p := range s.Pools {
		if p.Name == "ram" {
			return p.AdmissionReserve()
		}
	}
	return 0
}

// ram is the RAM work could use, and whether the pool lets any start.
func (s Sample) ram() (usable uint64, open bool) {
	i := slices.IndexFunc(s.Pools, func(p Pool) bool { return p.Name == "ram" && p.CapacityBytes > 0 })
	if i < 0 {
		return 0, false
	}
	p := s.Pools[i]
	return min(p.Ceiling(), p.FreeBytes-min(p.FreeBytes, p.AdmissionReserve())), !p.BlocksStart()
}

// UsableRAM is the RAM work could start in now.
func (s Sample) UsableRAM() uint64 {
	if usable, open := s.ram(); open {
		return usable
	}
	return 0
}

// RanOut is the refusal after a run that was stopped at the reserve though it
// kept to its size: the opening it had was too small, so the next has to be
// larger by what the machine keeps free. False when the reading does not say
// what room it had.
func (r *MemoryStopReading) RanOut(reason string) (Refusal, bool) {
	if r == nil {
		return Refusal{}, false
	}
	ram, ok := r.Pools["ram"]
	if !ok || ram.FootprintBytes == nil {
		return Refusal{}, false
	}
	return Refusal{Kind: RefusedRAM, At: r.At, Reason: reason,
		Need: map[string]uint64{"ram": AddBytes(*ram.FootprintBytes, max(ram.FreeBytes, ram.ReserveBytes))}}, true
}

// Missing is the disk room the refused write would need on m now, by volume. An
// hour on, the plan's own estimate of a shared entry is the better guide: not
// every kind of entry is reported when it arrives.
func (r Refusal) Missing(m *MachineView) map[string]uint64 {
	if r.Content == "" || !r.arrived(m) && m.Sample.diskAt().Before(r.At.Add(time.Hour)) {
		return r.Need
	}
	need := make(map[string]uint64, len(r.Need))
	for id, bytes := range r.Need {
		need[id] = bytes - min(bytes, r.ContentBytes)
	}
	return need
}

// arrived says whether m has the shared entry the refused write was for.
func (r Refusal) arrived(m *MachineView) bool {
	key, env := strings.CutPrefix(r.Content, "env/")
	return r.Content != "" && (env && slices.Contains(m.Ready, key) || slices.Contains(m.Cached, r.Content))
}

func (s Sample) diskAt() time.Time { return cmp.Or(s.DiskAt, s.At) }

// reading is when m last read the room r is about, or false if it can't now.
func (r Refusal) reading(m *MachineView) (time.Time, bool) {
	if r.Kind == RefusedRAM {
		return m.Sample.At, !m.Sample.MemoryStale
	}
	return m.Sample.diskAt(), !m.Sample.DiskStale
}

// early says whether more room on m would change nothing yet: its reading is
// from before the refusal, or refusals there repeat.
func (r Refusal) early(m *MachineView) bool {
	at, fresh := r.reading(m)
	return !fresh || !at.After(r.At) || r.delayed(m)
}

// delayed says whether to leave m alone for now. Clearly more room than the try
// had ends it.
func (r Refusal) delayed(m *MachineView) bool {
	at, _ := r.reading(m)
	if r.After == 0 || r.arrived(m) || at.After(r.At.Add(r.After)) {
		return false
	}
	if r.Kind == RefusedRAM {
		if r.Stopped {
			return !clearlyMore(m.Sample.UsableRAM(), r.Tried["ram"])
		}
		// After a kernel kill, more room can be what else filled the machine and
		// then let go, and it may do so again.
		return len(r.Need) > 0 || m.Sample.UsableRAM() <= r.Tried["ram"]
	}
	if !at.After(r.At.Add(time.Minute)) {
		return true
	}
	fullest := uint64(math.MaxUint64) // the likely one when nothing says which was short
	for _, tried := range r.Tried {
		fullest = min(fullest, tried)
	}
	return !slices.ContainsFunc(m.Sample.Disk, func(v DiskVolume) bool {
		_, refused := r.Need[v.ID]
		tried, known := r.Tried[v.ID]
		return known && (refused || len(r.Need) == 0 && tried == fullest) && clearlyMore(v.free(), tried)
	})
}

// short says whether the room is still missing. When nothing says how much it
// takes, only more than there was can tell.
func (r Refusal) short(m *MachineView) bool {
	if at, fresh := r.reading(m); !fresh || !at.After(r.At) {
		return true
	}
	if len(r.Need) > 0 {
		missing := r.Missing(m)
		return slices.ContainsFunc(m.Sample.Disk, func(v DiskVolume) bool { return missing[v.ID] > v.free() })
	}
	if r.Kind == RefusedRAM {
		return m.Sample.UsableRAM() <= r.Room["ram"]
	}
	return !slices.ContainsFunc(m.Sample.Disk, func(v DiskVolume) bool { return m.Sample.staged(v) && v.RoomBytes > r.Room[v.ID] })
}
