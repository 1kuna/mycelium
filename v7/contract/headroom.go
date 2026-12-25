package contract

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"strings"
	"syscall"
	"time"
)

// ErrLaunchRAM is an allocation refused by local admission before a
// process runs. Installers must preserve it just like a kernel refusal.
var ErrLaunchRAM = &CauseError{Cause: Cause{
	Operation: "launch", Class: "host", Code: CauseMemoryHeadroom,
	DetailCode: "reservation_superseded",
	Reason:     "current RAM readings do not confirm room for the reservation",
}}

// NoGPUServerDetail is what a GPU job waits for on a machine with NoGPUServer.
const NoGPUServerDetail = "the GPU can't start more work: the driver finds no piece of RAM large enough, and the worker keeps trying"

// ErrNoGPUServer hands back a launch, or a check before it, that found none.
var ErrNoGPUServer = &CauseError{Cause: Cause{
	Operation: "launch", Class: "host", Code: CauseMemoryHeadroom,
	DetailCode: ErrLaunchRAM.Cause.DetailCode,
	Reason:     NoGPUServerDetail,
}, Err: ErrLaunchRAM}

// UsesGPUServer says whether an attempt on a unified CUDA device starts on the
// GPU server its worker keeps ready. Work that serves others or has the GPU to
// itself opens its own context.
func UsesGPUServer(class string, wholeDevices bool) bool {
	return class != "interactive" && !wholeDevices
}

// DetailCacheNotFreed marks a reservation that still lacked RAM after the
// worker had file cache dropped for it.
const DetailCacheNotFreed = "cache_not_freed"

// ReservationSuperseded distinguishes a changed sample from an allocation
// failure. Only the former can be retried on a new reading.
func (c *Cause) ReservationSuperseded() bool {
	return c != nil && c.Code == CauseMemoryHeadroom && (c.DetailCode == ErrLaunchRAM.Cause.DetailCode || c.DetailCode == DetailCacheNotFreed)
}

// BuildDiskReservationGrew reports that the worker recorded a larger disk
// requirement after the installer exhausted its build volume.
func (c *Cause) BuildDiskReservationGrew() bool {
	return c != nil && c.Code == CauseEnvironmentBuildFailed &&
		c.DetailCode == BuildDiagnosticDiskLimit && c.Class == BuildReservationGrew
}

// HeadroomCode classifies an allocation refusal without inspecting private
// error text. The same error can cross the runner, file and installer ports.
func HeadroomCode(err error) string {
	if errors.Is(err, ErrLaunchRAM) {
		return CauseMemoryHeadroom
	}
	for _, target := range diskExhausted {
		if errors.Is(err, target) {
			return CauseDiskHeadroom
		}
	}
	for _, target := range memoryExhausted {
		if errors.Is(err, target) {
			return CauseMemoryHeadroom
		}
	}
	return ""
}

// Headroom returns the public worker condition behind a failure, or nil.
// A classified environment wait or job finding takes priority over its underlying error.
func (c Cause) Headroom(err error) *Cause {
	if c.LaunchFaultCode() != "" || c.Code == CauseEnvironmentNotReady || c.Code == CauseEnvironmentBuildFailed && c.DetailCode != "" {
		return nil
	}
	if c.Code == CauseDiskHeadroom || c.Code == CauseMemoryHeadroom {
		return &c
	}
	code := HeadroomCode(err)
	switch {
	case code == CauseMemoryHeadroom:
		return &Cause{Operation: c.Operation, Class: "host", Code: code, Reason: "the worker needs more RAM"}
	case code == CauseDiskHeadroom || c.Class == "storage_full":
		class := "host"
		if c.Class == "storage_full" {
			class = c.Class
		}
		return &Cause{Operation: c.Operation, Class: class, Code: CauseDiskHeadroom, Reason: "the worker needs more disk space"}
	}
	return nil
}

// ResourceError carries the supervisor's allocation evidence through the
// same error path as a synchronous setup failure. Callers distinguish a
// job's own memory-limit kill from a launcher or installer running out.
func (e Exit) ResourceError() error {
	switch {
	case e.DiskFull || e.Cause != nil && e.Cause.Code == CauseDiskHeadroom:
		return syscall.ENOSPC
	case e.OOM || e.Cause != nil && e.Cause.Code == CauseMemoryHeadroom:
		return syscall.ENOMEM
	case e.Cause != nil && e.Cause.Code == CauseContactLost:
		return &CauseError{Cause: *e.Cause}
	}
	return nil
}

// DiskRetry records the space the worker reported beside a disk refusal.
// The operation can stage on either worker volume, so keep their readings
// separate. Other volumes cannot make a refused reservation eligible.
type DiskRetry struct {
	At     time.Time         `json:"at"`
	Room   map[string]uint64 `json:"room"`
	Need   map[string]uint64 `json:"need,omitempty"` // volume -> room the refused write needs; absent when the system refused it
	Reason string            `json:"reason"`

	// Content is the shared cache entry the refused write was for, and
	// ContentBytes its part of Need. Another job may bring it in.
	Content      string `json:"content,omitempty"`
	ContentBytes uint64 `json:"content_bytes,omitempty"`

	// After is how long to leave the machine alone once refusals there repeat:
	// a reading that says the write fits was wrong last time. Clearly more
	// room than Tried, what was free at the refusal and what the launch gave
	// back after it, ends it.
	After time.Duration     `json:"after,omitempty"`
	Tried map[string]uint64 `json:"tried,omitempty"`

	// Kept counts the refusals of launches the machine had made room for, up
	// to the last one, at KeptAt. See Presses.
	Kept   int       `json:"kept,omitempty"`
	KeptAt time.Time `json:"kept_at,omitzero"`
}

// Presses says whether the machine may still make room for this work: stop
// other work for it, or keep disk free for it. After a few refusals that did
// not help, so it leaves the others alone and only takes room that is free. It
// presses once more after each of ever longer waits, or room that others always
// use would never come to it.
func (r DiskRetry) Presses(now time.Time) bool {
	const few = 3
	return r.Kept < few || now.After(r.KeptAt.Add(maxDiskDelay<<min(r.Kept-few, 6)))
}

// The delay only has to prevent a tight loop. While production's room is kept
// from other work, a long one would leave the machine idle.
const (
	maxDiskDelay           = 32 * time.Minute
	maxProductionDiskDelay = 2 * time.Minute
)

// Following spaces out r, the refusal of a launch granted at granted on the
// machine that already gave last. The delay halves for each maxDiskDelay
// without a refusal since it ended.
func (r DiskRetry) Following(last DiskRetry, granted time.Time, production bool) DiskRetry {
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

func (s Sample) DiskRetry(reason string) DiskRetry {
	retry := DiskRetry{At: cmp.Or(s.DiskAt, s.At), Room: make(map[string]uint64, len(s.Disk)), Tried: make(map[string]uint64, len(s.Disk)), Reason: reason}
	legacy := !s.HasVolumeLedger()
	for _, v := range s.Disk {
		if v.StateRoot || v.CacheRoot || legacy {
			retry.Room[v.ID], retry.Tried[v.ID] = v.RoomBytes, v.free()
		}
	}
	return retry
}

// Missing is the room the refused write would need on m now, by volume. An
// hour on, the plan's own estimate of a shared entry is the better guide: not
// every kind of entry is reported when it arrives.
func (r DiskRetry) Missing(m *MachineView) map[string]uint64 {
	if r.Content == "" {
		return r.Need
	}
	if !r.arrived(m) && m.Sample.diskAt().Before(r.At.Add(time.Hour)) {
		return r.Need
	}
	need := make(map[string]uint64, len(r.Need))
	for id, bytes := range r.Need {
		need[id] = bytes - min(bytes, r.ContentBytes)
	}
	return need
}

// arrived says whether m has the shared entry the refused write was for.
func (r DiskRetry) arrived(m *MachineView) bool {
	key, env := strings.CutPrefix(r.Content, "env/")
	return r.Content != "" && (env && slices.Contains(m.Ready, key) || slices.Contains(m.Cached, r.Content))
}

func (s Sample) diskAt() time.Time { return cmp.Or(s.DiskAt, s.At) }

// Waiting says whether to leave m alone: the refused write still wouldn't fit,
// or refusals there repeat.
func (r DiskRetry) Waiting(m *MachineView) bool { return r.short(m) || r.delayed(m) }

// OnlyDelayed says whether the write would fit on m, so its room is worth
// keeping until the delay ends.
func (r DiskRetry) OnlyDelayed(m *MachineView) bool { return !r.short(m) && r.delayed(m) }

// Early says whether more room on m would change nothing yet: its reading is
// from before the refusal, or refusals there repeat.
func (r DiskRetry) Early(m *MachineView) bool {
	return m.Sample.DiskStale || !m.Sample.diskAt().After(r.At) || r.delayed(m)
}

func (r DiskRetry) delayed(m *MachineView) bool {
	at := m.Sample.diskAt()
	if r.After == 0 || r.arrived(m) || at.After(r.At.Add(r.After)) {
		return false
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
		return known && (refused || len(r.Need) == 0 && tried == fullest) && v.free() > AddBytes(tried, max(tried/8, 1<<30))
	})
}

// short says whether the write still wouldn't fit. When its size is unknown,
// only more room than there was can tell.
func (r DiskRetry) short(m *MachineView) bool {
	sample := m.Sample
	if sample.DiskStale || !sample.diskAt().After(r.At) {
		return true
	}
	if len(r.Need) > 0 {
		missing := r.Missing(m)
		return slices.ContainsFunc(sample.Disk, func(v DiskVolume) bool {
			need := missing[v.ID]
			return need > 0 && v.free() < need
		})
	}
	legacy := !sample.HasVolumeLedger()
	for _, v := range sample.Disk {
		if (v.StateRoot || v.CacheRoot || legacy) && v.RoomBytes > r.Room[v.ID] {
			return false
		}
	}
	return true
}

// RAMRetry records the host RAM observed alongside an allocation refusal.
type RAMRetry struct {
	At      time.Time `json:"at"`
	Usable  uint64    `json:"usable"`
	Blocked bool      `json:"blocked"`
	Reason  string    `json:"reason"`

	// Needs is set instead when the machine ran out of memory under a run that
	// kept to its size: the opening it had was too small, so the next has to
	// be larger by what the machine keeps free.
	Needs uint64 `json:"needs,omitempty"`

	// Held is what the job itself held, if it ran before it failed for memory.
	Held uint64 `json:"held,omitempty"`

	// Kills is how often in a row the kernel killed the job for memory, on any
	// machine.
	Kills int `json:"kills,omitempty"`
}

// ownRAMRetry is the wait while a machine has only what the job itself gave
// back: that is no more room than it had, and without a wait it would start
// and fail every second. Others may have given back room that no reading
// showed, so the wait is short: a try every 15 s costs little, and nobody
// misses 15 s.
const ownRAMRetry = 15 * time.Second

// Until is when a job that gets no more room than it had may try again. A kill
// can take other jobs with it, and the next try needs the machine emptied, so
// each kill in a row doubles the wait: a job that no machine can hold soon
// leaves them alone, and one that can run waits about as long as it has already
// been failing.
func (r RAMRetry) Until() time.Time {
	return r.At.Add(ownRAMRetry << min(max(0, r.Kills-1), 24)) // more would overflow
}

// Next is what the owner of a job that the kernel keeps killing for memory can
// do. One kill asks nothing of them.
func (r RAMRetry) Next() string {
	if r.Kills < 2 {
		return ""
	}
	return "it probably uses more memory than it was given: cancel it, then lower its memory use or batch size, or state a larger memory_gb if a machine has more. If other programs filled the machine, wait"
}

// RanOut is the retry after a run stopped at the reserve, or false when the
// reading does not say what room it had.
func (r *MemoryStopReading) RanOut(reason string) (RAMRetry, bool) {
	if r == nil {
		return RAMRetry{}, false
	}
	ram, ok := r.Pools["ram"]
	if !ok || ram.FootprintBytes == nil {
		return RAMRetry{}, false
	}
	return RAMRetry{At: r.At, Reason: reason, Needs: AddBytes(*ram.FootprintBytes, max(ram.FreeBytes, ram.ReserveBytes))}, true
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

func (s Sample) RAMRetry(reason string) RAMRetry {
	retry := RAMRetry{At: s.At, Blocked: true, Reason: reason}
	for _, p := range s.Pools {
		if p.Name == "ram" && p.CapacityBytes > 0 {
			retry.Usable = min(p.Ceiling(), p.FreeBytes-min(p.FreeBytes, p.AdmissionReserve()))
			retry.Blocked = p.BlocksStart()
			break
		}
	}
	return retry
}

func (r RAMRetry) Waiting(sample Sample) bool {
	if r.Needs > 0 { // it waits for a larger opening, not a later reading
		return r.Held > 0 && sample.At.Before(r.Until())
	}
	if sample.MemoryStale || !sample.At.After(r.At) {
		return true
	}
	current := sample.RAMRetry("")
	if current.Blocked || current.Usable == 0 || !r.Blocked && current.Usable <= r.Usable {
		return true
	}
	return r.Held > 0 && current.Usable <= AddBytes(r.Usable, r.Held) && sample.At.Before(r.Until())
}
