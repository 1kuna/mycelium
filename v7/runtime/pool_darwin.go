package runtime

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const (
	darwinRoster = darwinRootDir + "/job-pool"
	darwinLeases = darwinRootDir + "/job-leases"
)

// A journal or marker write can fail on a full volume. Keep the refusal
// visible to check-in even when the filesystem can't record it.
var darwinSlotsUnavailable sync.Map // lease path -> contract.AttemptRef

// The roster is installed by the administrator. Only the worker can write
// leases, and one lease covers the whole account, including across exec and
// across runners with separate attempt roots.
type darwinJobPool struct {
	uids []uint32
	dir  string
}

type darwinJobLease struct {
	Key        string
	Ref        contract.AttemptRef
	Root       string
	Temp       string
	Worker     int
	WorkerBorn string
	Leader     int
	LeaderBorn string
}

func darwinPool() (*darwinJobPool, error) {
	if !darwinPlainJobs() {
		return nil, nil
	}
	uids, err := readDarwinRoster(darwinRoster)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	dir, err := os.Lstat(darwinLeases)
	if err != nil {
		return nil, err
	}
	if !dir.IsDir() || dir.Mode().Perm() != 0700 || dir.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
		return nil, errors.New("plain macOS job lease directory must be private to the worker")
	}
	return &darwinJobPool{dir: darwinLeases, uids: uids}, nil
}

// DarwinJobAccountRoster verifies the administrator's roster and returns its
// path so a local setup payload can check its UID against the live roster.
func DarwinJobAccountRoster() (string, error) {
	_, err := readDarwinRoster(darwinRoster)
	return darwinRoster, err
}

func readDarwinRoster(path string) ([]uint32, error) {
	roster, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !roster.Mode().IsRegular() || roster.Mode().Perm()&022 != 0 || roster.Sys().(*syscall.Stat_t).Uid != 0 {
		return nil, errors.New("plain macOS job pool roster must be owned by root")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var uids []uint32
	seen := map[uint32]bool{}
	for _, line := range strings.Fields(string(raw)) {
		uid, err := parseDarwinJobUID(line)
		if err != nil || seen[uid] {
			return nil, errors.New("invalid or duplicate UID in the plain macOS job pool")
		}
		seen[uid] = true
		uids = append(uids, uid)
	}
	if len(uids) == 0 {
		return nil, errors.New("plain macOS job pool roster is empty")
	}
	return uids, nil
}

func (r *Runner) DarwinJobSlots() (int, []contract.AttemptRef) {
	if !r.cfg.Installed {
		return 0, nil
	}
	pool, err := darwinPool()
	if err != nil || pool == nil {
		return 0, nil
	}
	return len(pool.uids), pool.unavailable()
}

func (pool *darwinJobPool) unavailable() []contract.AttemptRef {
	var unavailable []contract.AttemptRef
	for _, uid := range pool.uids {
		path := pool.leasePath(uid)
		if lease, err := readDarwinJobLease(path); err != nil || darwinJobUnavailable(path) {
			ref := lease.Ref
			if failed, ok := darwinSlotsUnavailable.Load(path); ok && ref == (contract.AttemptRef{}) {
				ref = failed.(contract.AttemptRef)
			}
			unavailable = append(unavailable, ref)
		}
	}
	return unavailable
}

// DarwinJobLeases names what has the accounts in use. Every worker on a Mac
// takes them from the same pool, a release being proven there among them.
func (r *Runner) DarwinJobLeases() []contract.AttemptRef {
	if !r.cfg.Installed {
		return nil
	}
	pool, err := darwinPool()
	if err != nil || pool == nil {
		return nil
	}
	return pool.leased()
}

func (pool *darwinJobPool) leased() (refs []contract.AttemptRef) {
	for _, uid := range pool.uids {
		path := pool.leasePath(uid)
		if lease, err := readDarwinJobLease(path); err == nil && lease.Key != "" && !darwinJobUnavailable(path) {
			refs = append(refs, lease.Ref)
		}
	}
	return refs
}

func (r *Runner) RepairDarwinJobSlots() error {
	if !r.cfg.Installed {
		return nil
	}
	pool, err := darwinPool()
	if err != nil || pool == nil {
		return err
	}
	var maintainErr error
	if _, err := os.Stat(darwinRotationLedgerPath); !errors.Is(err, os.ErrNotExist) {
		maintainErr = darwinJobHelperAction("maintain", pool.uids[0])
	}
	return errors.Join(maintainErr, pool.repair(resetDarwinAccount))
}

func (pool *darwinJobPool) repair(resetAccount func(uint32) error) error {
	var failures error
	for _, uid := range pool.uids {
		err := pool.tryLease(uid, func(path string, previous darwinJobLease) error {
			if previous.Key != "" {
				idle, err := previous.canReclaim()
				if err != nil || !idle {
					return err
				}
				return retireDarwinJobLease(path, uid, previous, resetAccount)
			}
			if !darwinJobUnavailable(path) {
				return nil
			}
			return setDarwinJobAvailability(path, resetAccount(uid))
		})
		if errors.Is(err, unix.EWOULDBLOCK) {
			continue
		}
		failures = errors.Join(failures, err)
	}
	return failures
}

func (pool *darwinJobPool) leasePath(uid uint32) string {
	return filepath.Join(pool.dir, strconv.FormatUint(uint64(uid), 10))
}

func darwinJobUnavailable(path string) bool {
	if _, failed := darwinSlotsUnavailable.Load(path); failed {
		return true
	}
	_, err := os.Stat(path + ".unavailable")
	return !errors.Is(err, os.ErrNotExist)
}

func setDarwinJobAvailability(path string, failure error) error {
	marker := path + ".unavailable"
	if failure != nil {
		darwinSlotsUnavailable.LoadOrStore(path, contract.AttemptRef{})
		return errors.Join(failure, os.WriteFile(marker, nil, 0600))
	}
	if err := os.Remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	darwinSlotsUnavailable.Delete(path)
	return nil
}

func readyDarwinJob(path string, uid uint32) (string, error) {
	if err := darwinJobIdle(uid); err != nil {
		return "", setDarwinJobAvailability(path, err)
	}
	account, err := darwinJobAccount(uid)
	if err != nil {
		return "", setDarwinJobAvailability(path, err)
	}
	return account.Username, setDarwinJobAvailability(path, nil)
}

func parseDarwinJobUID(raw string) (uint32, error) {
	id, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || id < 1<<30 || id >= 1<<31 {
		return 0, errors.New("invalid plain macOS job UID")
	}
	return uint32(id), nil
}

func (pool *darwinJobPool) acquire(p *plan) error {
	root, tmp := canonical(p.Dirs.Root), canonical(p.Dirs.Tmp)
	temp, err := filepath.Rel(root, tmp)
	if err != nil || root == tmp || !within(root, tmp) {
		return errors.New("plain macOS job temp must be inside its attempt root")
	}
	worker := os.Getpid()
	born, err := birthOf(worker)
	if err != nil {
		return err
	}
	if err := pool.reclaimAttempt(root); err != nil {
		return darwinAccountUnavailable(err)
	}
	var failures error
	for _, uid := range pool.uids {
		err := pool.tryLease(uid, func(path string, previous darwinJobLease) error {
			if previous.Key != "" || darwinJobUnavailable(path) {
				return nil
			}
			name, err := readyDarwinJob(path, uid)
			if err != nil {
				return err
			}
			lease := darwinJobLease{Key: rand.Text(), Ref: p.Ref, Root: root, Temp: temp, Worker: worker, WorkerBorn: born}
			if err := writeDarwinJobLease(path, lease); err != nil {
				return setDarwinJobAvailability(path, err)
			}
			p.Policy.JobUser, p.Policy.JobUID, p.Policy.JobLease = name, uid, lease.Key
			return nil
		})
		if p.Policy.JobLease != "" {
			return nil
		}
		if errors.Is(err, unix.EWOULDBLOCK) {
			continue
		}
		failures = errors.Join(failures, err)
	}
	return darwinAccountUnavailable(failures)
}

// Retrying custody for the same root must wait for its former lease. Cleanup
// for any other root belongs to the exiting process or maintenance.
func (pool *darwinJobPool) reclaimAttempt(root string) error {
	for _, uid := range pool.uids {
		previous, err := readDarwinJobLease(pool.leasePath(uid))
		if err != nil || previous.Root != root {
			continue
		}
		if err := pool.tryLease(uid, func(path string, lease darwinJobLease) error {
			if lease.Root != root {
				return nil
			}
			idle, err := lease.canReclaim()
			if err != nil {
				return err
			}
			if !idle {
				return errors.New("previous plain macOS job lease still owns this attempt")
			}
			return retireDarwinJobLease(path, uid, lease, resetDarwinAccount)
		}); err != nil {
			return err
		}
	}
	return nil
}

func darwinAccountUnavailable(failures error) error {
	return &contract.CauseError{
		Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDarwinJobAccountUnavailable},
		Err:   failures,
	}
}

func retireDarwinJobLease(path string, uid uint32, lease darwinJobLease, resetAccount func(uint32) error) error {
	err := resetDarwinJob(uid, lease, resetAccount)
	if err == nil {
		err = os.Remove(path)
	}
	if err != nil {
		darwinSlotsUnavailable.Store(path, lease.Ref)
	}
	return setDarwinJobAvailability(path, err)
}

// Before arming, the worker and lease lock are the launch fence. Once
// armed, the supervisor and its sudo monitor can still start a UID process
// even when a process census currently sees no job members.
func (lease darwinJobLease) canReclaim() (bool, error) {
	if lease.Leader == 0 {
		if _, err := os.Lstat(lease.Root); errors.Is(err, os.ErrNotExist) {
			return true, nil // its launch was given up: a supervisor reads its plan there
		}
		live, err := sameProcess(lease.Worker, lease.WorkerBorn)
		return !live, err
	}
	if live, err := sameProcess(lease.Leader, lease.LeaderBorn); err != nil || live {
		return false, err
	}
	raw, err := os.ReadFile(jobMonitorPath(lease.Root))
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	var monitor jobMonitor
	if err := json.Unmarshal(raw, &monitor); err != nil {
		return false, err
	}
	live, err := sameProcess(monitor.PID, monitor.Birth)
	return !live, err
}

func (pool *darwinJobPool) tryLease(uid uint32, fn func(string, darwinJobLease) error) error {
	return lockDarwinJobLease(pool.leasePath(uid), unix.LOCK_EX|unix.LOCK_NB, fn)
}

// The lock's inode is permanent. The journal can be atomically replaced
// while all operations on the UID, including old custody, hold this lock.
func withDarwinJobLease(dir string, uid uint32, fn func(string, darwinJobLease) error) error {
	path := filepath.Join(dir, strconv.FormatUint(uint64(uid), 10))
	return lockDarwinJobLease(path, unix.LOCK_EX, fn)
}

func lockDarwinJobLease(path string, flags int, fn func(string, darwinJobLease) error) error {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return setDarwinJobAvailability(path, err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), flags); err != nil {
		return err
	}
	lease, err := readDarwinJobLease(path)
	if err != nil {
		return setDarwinJobAvailability(path, err)
	}
	return fn(path, lease)
}

func readDarwinJobLease(path string) (darwinJobLease, error) {
	var lease darwinJobLease
	raw, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(raw, &lease); err != nil {
			return darwinJobLease{}, err
		}
		if lease.Key == "" || !filepath.IsAbs(lease.Root) || !filepath.IsLocal(lease.Temp) || lease.Temp == "." ||
			lease.Worker <= 0 || lease.WorkerBorn == "" || (lease.Leader == 0) != (lease.LeaderBorn == "") {
			return darwinJobLease{}, errors.New("plain macOS job lease is incomplete")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return darwinJobLease{}, err
	}
	return lease, nil
}

func writeDarwinJobLease(path string, lease darwinJobLease) error {
	raw, err := json.Marshal(lease)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, raw)
}

func armDarwinJobLease(p *plan) error {
	pid := os.Getpid()
	born, err := birthOf(pid)
	if err != nil {
		return err
	}
	return withDarwinJobLease(darwinLeases, p.Policy.JobUID, func(path string, lease darwinJobLease) error {
		if lease.Key != p.Policy.JobLease || lease.Root != canonical(p.Dirs.Root) || lease.Leader != 0 {
			return errors.New("plain macOS supervisor no longer owns its account lease")
		}
		lease.Leader, lease.LeaderBorn = pid, born
		return writeDarwinJobLease(path, lease)
	})
}

func darwinJobIdle(uid uint32) error {
	pids, pending, err := darwinJobMembers(uid)
	if err != nil {
		return err
	}
	if pending || len(pids) != 0 {
		return errors.New("plain macOS job account still has processes")
	}
	return nil
}

func darwinFenceAttempt(ctx context.Context, root string) error {
	info, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
		return errors.New("plain macOS attempt root is not a worker-owned directory")
	}
	if err := os.Chmod(root, 0700); err != nil {
		return err
	}
	return darwinChmodACLContext(ctx, root, false, "-N")
}

// A retired attempt may still be publishing or preserving output. Revoke
// job access to the workspace before replacing its UID.
func resetDarwinJob(uid uint32, lease darwinJobLease, resetAccount func(uint32) error) error {
	if err := darwinJobIdle(uid); err != nil {
		if stopErr := darwinJobHelperAction("bootout", uid); stopErr != nil {
			return errors.Join(err, stopErr)
		}
	}
	if err := darwinFenceAttempt(context.Background(), lease.Root); err != nil {
		return err
	}
	root, err := os.OpenRoot(lease.Root)
	if err == nil {
		defer root.Close()
		// A job can make files here that the worker may not delete. The
		// account's next UID can't reach them either, and the helper deletes
		// them with the attempt, so they don't hold the account back.
		_ = root.RemoveAll(lease.Temp)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return resetAccount(uid)
}

func resetDarwinAccount(uid uint32) error {
	if err := darwinJobHelperAction("reset", uid); err != nil {
		return err
	}
	return darwinJobIdle(uid)
}

func darwinJobHelperAction(action string, uid uint32) error {
	out, err := darwinSudo("", darwinJobHelper, childArg, "darwin-job-processes", action, strconv.FormatUint(uint64(uid), 10)).CombinedOutput()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 124 {
			return fmt.Errorf("%s plain macOS account: job helper exceeded its action deadline", action)
		}
		return fmt.Errorf("%s plain macOS account: %w: %s", action, err, strings.TrimSpace(string(out)))
	}
	return nil
}
