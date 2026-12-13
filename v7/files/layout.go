package files

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/localfs"
)

// StorageLayout is a private candidate for one machine. Pool and Backing
// come from the operator's physical inventory, including any hypervisor,
// controller, appliance and shared gateway invisible inside the machine.
type StorageLayout struct {
	Worker               contract.Inventory
	InteractiveReserveGB uint64
	Roots                []StorageRoot
	Reserve              uint64 // peak control seed, WAL, log, catch-up and recovery, in bytes
	Workload             string // immutable identity of the workload and service deadlines
}

// Only managed roots on dedicated machines are implicit. An offer or an
// authorized share must be explicit. No-retention takes precedence over
// both, including for a worker with a live queue profile.
func (l *StorageLayout) discover() error {
	switch l.Worker.Role {
	case "node", "services", "interactive":
	default:
		return errors.New("need the current worker inventory role")
	}
	personal := l.Worker.Personal || l.Worker.Chassis == "laptop"
	retain := l.Worker.RetainsData(l.InteractiveReserveGB)
	var managed StorageRoot
	explicit := false
	for _, r := range l.Roots {
		switch r.Role {
		case "state":
			managed = r
		case "store", "offer", "share":
			if !retain {
				return errors.New("no retained data: host excluded from storage bases and fleet caches")
			}
			if r.Role == "store" && personal {
				return errors.New("personal storage requires an explicit offer")
			}
			explicit = explicit || r.Role == "store"
		}
		if r.Role == "share" {
			rel, err := filepath.Rel(r.Mount, r.Path)
			if !filepath.IsAbs(r.Mount) || err != nil || !filepath.IsLocal(rel) || rel == "." {
				return errors.New("share must be below an authorized mount")
			}
		} else if r.Mount != "" {
			return errors.New("only a share may specify a mount")
		}
	}
	if retain && !personal && !explicit && managed.Path != "" {
		managed.Role = "store"
		l.Roots = append(l.Roots, managed)
	}
	return nil
}

type StorageRoot struct {
	Role, Path, Pool string
	Backing          []string
	Mount            string // mandatory for a share
}

type rootSample struct {
	Volume, Directory, Mount string
	Flags                    uint64
	Free, Total              uint64
}

func (r StorageRoot) protected() bool {
	return r.Role == "control" || r.Role == "service"
}

// The ID excludes changing space samples. Recheck space on every admission,
// even when the previous load evidence still matches the opened roots.
func (l StorageLayout) inspect(samples []rootSample) (string, error) {
	samples = slices.Clone(samples)
	roles := map[string]bool{}
	pools := map[string]string{}
	control := -1
	for i, r := range l.Roots {
		switch r.Role {
		case "control":
			control = i
		case "state", "cache", "store", "service", "offer", "share":
		default:
			return "", fmt.Errorf("unknown storage role %q", r.Role)
		}
		if roles[r.Role] && r.Role != "service" && r.Role != "share" && r.Role != "offer" {
			return "", fmt.Errorf("duplicate %s root", r.Role)
		}
		roles[r.Role] = true
		s := samples[i]
		if r.Pool == "" || len(r.Backing) == 0 || slices.Contains(r.Backing, "") ||
			s.Directory == "" || s.Volume == "" || s.Mount == "" {
			return "", fmt.Errorf("%s: unresolved storage identity", r.Role)
		}
		if pool, ok := pools[s.Volume]; ok && pool != r.Pool {
			return "", errors.New("one volume names multiple allocation pools")
		}
		pools[s.Volume] = r.Pool
		for j, other := range l.Roots[:i] {
			if r.protected() != other.protected() && s.Volume == samples[j].Volume {
				return "", fmt.Errorf("%s and %s share a protected filesystem", r.Role, other.Role)
			}
		}
	}
	offerOnly := len(roles) == 1 && roles["offer"]
	if !offerOnly && (control < 0 || !roles["state"] || !roles["cache"] || l.Reserve == 0 || l.Workload == "") {
		return "", errors.New("need control, state, cache, control reserve and workload identity")
	}
	for i, r := range l.Roots {
		s := samples[i]
		floor := localfs.DiskFloor(s.Total)
		if runtime.GOOS == "darwin" {
			floor = max(floor, 40<<30)
		}
		// A shared APFS container is one budget. Never add its volumes'
		// reported available bytes or credit a loop image as extra room.
		if s.Total == 0 || s.Free > s.Total || s.Free <= floor ||
			(control >= 0 && r.Pool == l.Roots[control].Pool && s.Free-floor < l.Reserve) {
			return "", fmt.Errorf("%s: insufficient room above floor for protected storage", r.Role)
		}
		samples[i].Free = 0
	}
	data, err := json.Marshal([]any{l, samples})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

// Sample through a held directory and verify that the current name still
// reaches it. A share must already exist below its authorized mount.
func (r StorageRoot) sample(ctx context.Context, reserve uint64) (rootSample, error) {
	if !filepath.IsAbs(r.Path) {
		return rootSample{}, errors.New("need an existing absolute directory")
	}
	root, err := os.OpenRoot(r.Path)
	if err != nil {
		return rootSample{}, err
	}
	defer root.Close()
	if err := checkVolume(root, r.Path, r.Mount); err != nil {
		return rootSample{}, err
	}
	dir, err := root.Open(".")
	if err != nil {
		return rootSample{}, err
	}
	defer dir.Close()
	var s rootSample
	s.Volume, s.Free, s.Total, err = localfs.VolumeUsage(dir)
	if err != nil {
		return s, err
	}
	id, flags, err := localfs.VolumeState(r.Path)
	if err != nil || id != s.Volume {
		return s, errors.New("volume changed during discovery")
	}
	s.Flags = flags
	s.Mount, err = storageMount(ctx, dir, r, reserve)
	if err != nil {
		return s, err
	}
	if r.Role == "share" {
		s.Directory = r.Path // bind the share source and authorized subdirectory
	} else {
		s.Directory, err = memberfs.DirectoryID(root)
		if err != nil {
			return s, err
		}
	}
	return s, checkVolume(root, r.Path, r.Mount)
}

// NativeRun summarizes a continuous trace, including every sync (not a
// percentile). The same unpaced job and load mix run in both arms.
type NativeRun struct {
	Layout                                         string
	Seconds, Syncs, MaxSyncUS                      int64
	ExpectedCheckins, Checkins                     int64
	ServiceRequests, MaxServiceUS, DeadlineUS      int64
	Builds, Bursts, Repairs, Checkpoints, Catchups int64
	UnpacedJobs, Uncapped, UnpacedBulk             bool
}

func (r NativeRun) check(id string, control bool) error {
	switch {
	case r.Layout != id:
		return errors.New("layout or workload changed")
	case r.Seconds < 1800 || r.Syncs < 300 || min(r.Builds, r.Bursts, r.Repairs, r.Checkpoints, r.Catchups) < 2:
		return errors.New("need 30 minutes of repeated concurrent load and at least 300 syncs")
	case !r.UnpacedJobs || control && (!r.Uncapped || !r.UnpacedBulk):
		return errors.New("need arbitrary job writes and an uncapped, unpaced control")
	case r.MaxSyncUS <= 0 || r.MaxSyncUS > 100000:
		return fmt.Errorf("control sync %d µs outside 1–100000", r.MaxSyncUS)
	case r.ExpectedCheckins < r.Seconds || r.Checkins != r.ExpectedCheckins:
		return errors.New("incomplete on-time check-ins")
	case r.ServiceRequests <= 0 || r.MaxServiceUS <= 0 || r.MaxServiceUS > r.DeadlineUS:
		return errors.New("service deadline missed or unmeasured")
	}
	return nil
}

type storageReport struct {
	Candidate      StorageLayout
	Control, Trial NativeRun
}

func (r storageReport) qualify(id string) error {
	if err := r.Control.check(id, true); err != nil {
		return fmt.Errorf("unpaced control: %w", err)
	}
	if err := r.Trial.check(id, false); err != nil {
		return fmt.Errorf("trial: %w", err)
	}
	if r.Control.DeadlineUS != r.Trial.DeadlineUS || !r.Trial.Uncapped || r.Trial.UnpacedBulk {
		return errors.New("keep kernel caps off and the same service deadline, pace only managed traffic")
	}
	return nil
}

// CheckStorage runs only in the short-lived offline command. A blocked
// filesystem call cannot hold up queue check-ins or spawn unbounded probes.
func CheckStorage(ctx context.Context, input io.Reader, out io.Writer, inventory bool) error {
	var report storageReport
	d := json.NewDecoder(input)
	d.DisallowUnknownFields()
	if err := d.Decode(&report); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("expected one storage report")
	}
	if err := report.Candidate.discover(); err != nil {
		return err
	}
	if !inventory && !slices.ContainsFunc(report.Candidate.Roots, func(r StorageRoot) bool { return r.Role == "control" }) {
		return errors.New("native qualification requires a control root")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	type result struct {
		id  string
		err error
	}
	done := make(chan result, 1)
	go func() {
		var samples []rootSample
		for _, r := range report.Candidate.Roots {
			s, err := r.sample(ctx, report.Candidate.Reserve)
			if err != nil {
				done <- result{err: fmt.Errorf("%s: %w", r.Role, err)}
				return
			}
			samples = append(samples, s)
		}
		id, err := report.Candidate.inspect(samples)
		done <- result{id, err}
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-done:
		if res.err != nil {
			return res.err
		}
		if !inventory {
			if err := report.qualify(res.id); err != nil {
				return err
			}
		}
		_, err := fmt.Fprintln(out, res.id)
		return err
	}
}
