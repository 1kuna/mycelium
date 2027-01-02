package runtime

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const (
	darwinRotationLedgerPath = darwinRootDir + "/job-retirements"
	darwinRotationStatusPath = darwinRootDir + "/job-retirement-status"
	darwinSchedulerPolicy    = darwinRootDir + "/job-scheduler-policy"
	darwinStagingGroup       = "nobody" // built-in macOS group, GID -2
	darwinStagingGID         = "-2"     // Directory Service's signed representation
)

type darwinResidue struct {
	Parent     string
	Name       string
	Bytes      uint64
	Unmeasured int
	Device     int32
	Inode      uint64
}

type darwinRetiredAccount struct {
	UID          uint32
	Replacement  uint32          `json:",omitempty"`
	Name         string          `json:",omitempty"`
	Residue      []darwinResidue `json:",omitempty"`
	RetryCleanup int64           `json:",omitempty"`
	ResolveUntil int64           `json:",omitempty"`
}

// Record a replacement before importing its account. Keep retired UIDs even
// after the OS removes their last files so the allocator never releases them.
type darwinRotationLedger struct {
	Next               uint32
	Sweep              uint64 `json:",omitempty"`
	Fault              string `json:",omitempty"`
	KeptRecordsIndexed bool   `json:",omitempty"`
	Pending            *darwinRetiredAccount
	Retired            []darwinRetiredAccount
}

func (r *Runner) DarwinJobRetirement() contract.DarwinJobRetirement {
	if !r.cfg.Installed {
		return contract.DarwinJobRetirement{}
	}
	return readDarwinRetirementStatus(darwinRotationStatusPath)
}

func readDarwinRetirementStatus(path string) contract.DarwinJobRetirement {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return contract.DarwinJobRetirement{}
	}
	if err != nil {
		return contract.DarwinJobRetirement{Fault: "macOS job retirement status could not be read"}
	}
	var status *contract.DarwinJobRetirement
	if err := json.Unmarshal(data, &status); err != nil || status == nil {
		return contract.DarwinJobRetirement{Fault: "macOS job retirement status could not be decoded"}
	}
	return *status
}

func (ledger *darwinRotationLedger) status() contract.DarwinJobRetirement {
	status := contract.DarwinJobRetirement{Retired: len(ledger.Retired), Fault: ledger.Fault}
	for _, account := range ledger.Retired {
		if account.ResolveUntil != 0 {
			status.KeptAccounts++
		}
		for _, residue := range account.Residue {
			if residue.Name == "C" || residue.Name == "T" {
				status.PendingCleanup++
			}
			status.KnownBytes += residue.Bytes
			status.Unmeasured += residue.Unmeasured
			class := filepath.Base(residue.Parent)
			if relative, err := filepath.Rel(darwinUserFolders, residue.Parent); err == nil && strings.Count(relative, "/") == 1 {
				class = residue.Name
			}
			switch class {
			case "T":
				status.UnmeasuredByClass.Temp += residue.Unmeasured
			case "C":
				status.UnmeasuredByClass.Cache += residue.Unmeasured
			default:
				status.UnmeasuredByClass.UserDir += residue.Unmeasured
			}
		}
	}
	return status
}

func runDarwinRotationAction(timeout time.Duration, action func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// Commands get the context deadline first. Exit the helper itself if a
	// synchronous system call still has not returned, releasing its flock.
	watchdog := time.AfterFunc(timeout+2*time.Second, func() { os.Exit(124) })
	defer watchdog.Stop()
	return action(ctx)
}

func withDarwinRotation(ctx context.Context, fn func(*darwinRotationLedger) error) error {
	lock, err := os.OpenFile(darwinRotationLedgerPath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err == nil {
			break
		} else if !errors.Is(err, unix.EWOULDBLOCK) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var ledger darwinRotationLedger
	if data, err := os.ReadFile(darwinRotationLedgerPath); err == nil {
		if err := json.Unmarshal(data, &ledger); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if !ledger.KeptRecordsIndexed {
		if len(ledger.Retired) > 0 {
			if err := ledger.indexKeptAccounts(ctx); err != nil {
				return err
			}
			ledger.Sweep++
			if err := errors.Join(ledger.save(), writeDarwinRotationStatus(ledger.status())); err != nil {
				return err
			}
		} else {
			ledger.KeptRecordsIndexed = true
		}
	}
	return fn(&ledger)
}

// Maintenance can finish a ledger write for a roster already published. An
// unpublished replacement still needs the old UID's lease lock to proceed.
func maintainDarwinRotations(ctx context.Context) error {
	// Retired UIDs are permanently reserved. Work on a snapshot so old
	// caches never hold up a job waiting for the rotation lock.
	var batch darwinRotationLedger
	var roster []uint32
	if err := withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		if err := ledger.finishPublishedReplacement(ctx); err != nil {
			return err
		}
		batch = *ledger
		var err error
		roster, err = readDarwinRoster(darwinRoster)
		return err
	}); err != nil {
		return err
	}
	sweep, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	publicTemp, stopTemp := context.WithTimeout(sweep, 10*time.Second)
	batch.cleanPublicTemp(publicTemp, roster)
	stopTemp()
	reap, stopReap := context.WithTimeout(sweep, 8*time.Second)
	pruned, pruneErr := batch.pruneRetiredAccounts(reap, roster, false)
	stopReap()
	if !batch.refreshRetiredResidue(sweep, roster, verifyDarwinRetiredUID, measureDarwinRetiredResidue) && !pruned {
		return errors.Join(pruneErr, batch.repairRetiredAudio(ctx))
	}
	saveErr := withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		// Rotations only append. Ignore a superseded maintenance pass.
		if ledger.Sweep != batch.Sweep || len(ledger.Retired) < len(batch.Retired) {
			return nil
		}
		for i, account := range batch.Retired {
			if ledger.Retired[i].UID != account.UID {
				return errors.New("retired macOS accounts changed during maintenance")
			}
			ledger.Retired[i] = account
		}
		ledger.Sweep++
		if err := ledger.save(); err != nil {
			return err
		}
		return writeDarwinRotationStatus(ledger.status())
	})
	return errors.Join(pruneErr, saveErr, batch.repairRetiredAudio(ctx))
}

// An interrupted reset can reach here even when the old directory-service
// record is already gone. A completed rotation is also a completed reset.
func resumeDarwinRotation(ctx context.Context, uid uint32) (bool, error) {
	if _, err := os.Stat(darwinRotationLedgerPath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	var recovered bool
	err := withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		if ledger.Pending != nil && ledger.Pending.UID == uid {
			if err := ledger.publishReplacement(ctx); err != nil {
				return err
			}
		} else if err := ledger.finishPublishedReplacement(ctx); err != nil {
			return err
		}
		recovered = slices.ContainsFunc(ledger.Retired, func(old darwinRetiredAccount) bool { return old.UID == uid })
		return nil
	})
	return recovered, err
}

func (ledger *darwinRotationLedger) finishPublishedReplacement(ctx context.Context) error {
	if ledger.Pending == nil {
		return nil
	}
	roster, err := readDarwinRoster(darwinRoster)
	if err != nil {
		return err
	}
	idx, err := darwinRotationIndex(roster, *ledger.Pending)
	if err != nil || idx >= 0 {
		return err
	}
	if err := finishDarwinReplacement(ctx, *ledger.Pending); err != nil {
		return err
	}
	return ledger.recordPublishedReplacement()
}

func rotateDarwinJob(ctx context.Context, uid uint32, dir string) error {
	return withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		roster, err := readDarwinRoster(darwinRoster)
		slot := slices.Index(roster, uid)
		if err != nil || slot < 0 {
			return errors.Join(errors.New("only a provisioned slot can rotate"), err)
		}
		if ledger.Pending != nil {
			if ledger.Pending.UID != uid {
				return errors.New("another macOS job rotation needs recovery")
			}
			return ledger.publishReplacement(ctx)
		}
		if ledger.keptAccounts() >= darwinRetiredAccountLimit {
			return ledger.block("macOS job rotation is waiting for expired accounts to be removed")
		}
		u, err := darwinJobAccount(uid)
		if err != nil {
			return err
		}
		name := darwinReplacementName(slot, u.Username)
		if err := checkDarwinSchedulerPolicy(name); err != nil {
			return err
		}
		// The disk floor is the only limit on retained data. statfs already
		// includes every retained directory and vault in actual free bytes,
		// even when the vault refuses a file-by-file sum.
		free, total, err := localfs.Usage(darwinUserFolders)
		if err != nil {
			return err
		}
		if free <= localfs.DiskFloor(total) {
			return ledger.block("macOS job rotation stopped at the free disk floor")
		}
		next, err := ledger.allocate(roster)
		if err != nil {
			return err
		}
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return err
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		defer root.Close()
		residue, err := auditDarwinRoot(root, dir, uid, func(probe darwinResidueProbe) error {
			return probeDarwinResidue(ctx, next, probe)
		})
		if err != nil {
			return err
		}
		// Persist the isolation audit and replacement UID before touching the
		// old account or the roster. A recovered transaction can finish it.
		ledger.Pending = &darwinRetiredAccount{UID: uid, Replacement: next, Name: name, Residue: residue}
		if err := ledger.save(); err != nil {
			return err
		}
		return ledger.publishReplacement(ctx)
	})
}

func (ledger *darwinRotationLedger) allocate(roster []uint32) (uint32, error) {
	for uid := max(ledger.Next, 1<<30); uid < 1<<31; uid++ {
		if slices.Contains(roster, uid) || slices.ContainsFunc(ledger.Retired, func(old darwinRetiredAccount) bool { return old.UID == uid }) {
			continue
		}
		if _, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); err == nil {
			continue
		} else if !errors.As(err, new(user.UnknownUserIdError)) {
			return 0, err
		}
		ledger.Next = uid + 1
		return uid, nil
	}
	return 0, errors.New("the managed macOS job UID range is exhausted")
}

func (ledger *darwinRotationLedger) publishReplacement(ctx context.Context) error {
	old := *ledger.Pending
	roster, err := readDarwinRoster(darwinRoster)
	if err != nil {
		return err
	}
	idx, err := darwinRotationIndex(roster, old)
	if err != nil {
		return err
	}
	if idx < 0 {
		if err := finishDarwinReplacement(ctx, old); err != nil {
			return err
		}
		return ledger.recordPublishedReplacement()
	}
	name := old.replacementName()
	if err := checkDarwinSchedulerPolicy(name); err != nil {
		return err
	}
	roster[idx] = old.Replacement
	if err := runDarwinReplacement(
		func() error { return stageDarwinReplacement(ctx, old.Replacement, name) },
		func() error { return retireDarwinAccount(ctx, old.UID) },
		func() error { return commitDarwinRoster(roster) },
		func() error { return activateDarwinReplacement(ctx, old.Replacement, name) },
	); err != nil {
		return err
	}
	return ledger.recordPublishedReplacement()
}

func runDarwinReplacement(stage, retire, publish, activate func() error) error {
	// Lease acquisition requires both the roster and the job group. Publish
	// the roster first so an interruption before activation leaves sudo access
	// disabled. The final Directory Service change makes the UID usable.
	for _, step := range []func() error{stage, retire, publish, activate} {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func commitDarwinRoster(roster []uint32) error {
	var lines strings.Builder
	for _, uid := range roster {
		fmt.Fprintln(&lines, uid)
	}
	return commitDarwinPoolFile(darwinRoster, []byte(lines.String()), 0644)
}

func (ledger *darwinRotationLedger) recordPublishedReplacement() error {
	// Keep account rotation independent of I/O in retired caches. Maintenance
	// will verify the retired UID and use the durable audit to reopen its folders.
	old := *ledger.Pending
	old.Name, old.Replacement = "", 0
	old.ResolveUntil = time.Now().Add(darwinRetiredAccountGrace).Unix()
	ledger.Retired = append(ledger.Retired, old)
	ledger.Pending = nil
	ledger.Fault = ""
	if err := ledger.save(); err != nil {
		return err
	}
	return writeDarwinRotationStatus(ledger.status())
}

// A pending rotation can find the old roster or its already committed
// replacement after a restart. Never publish a duplicate or guess a slot.
func darwinRotationIndex(roster []uint32, pending darwinRetiredAccount) (int, error) {
	old := slices.Index(roster, pending.UID)
	new := slices.Index(roster, pending.Replacement)
	if (old >= 0) == (new >= 0) {
		return -1, errors.New("the macOS job roster changed during rotation")
	}
	return old, nil
}

// Rank only folders we can clean. A protected or busy account gets one turn
// before other candidates can use the pass, even if it has the most bytes.
func (ledger *darwinRotationLedger) refreshRetiredResidue(ctx context.Context, roster []uint32, verify func(uint32) error, measure func(context.Context, uint32, darwinResidue) (darwinResidue, bool)) bool {
	now := time.Now()
	type candidate struct {
		index int
		bytes uint64
	}
	var ready []candidate
	for i := len(ledger.Retired) - 1; i >= 0; i-- {
		account := &ledger.Retired[i]
		uid := account.UID
		if account.RetryCleanup > now.Unix() || slices.Contains(roster, uid) ||
			ledger.Pending != nil && (ledger.Pending.UID == uid || ledger.Pending.Replacement == uid) {
			continue
		}
		var bytes uint64
		var pending bool
		for _, dir := range account.Residue {
			if darwinCacheResidue(dir) {
				pending = true
				bytes += dir.Bytes
			}
		}
		if pending {
			ready = append(ready, candidate{i, bytes})
		}
	}
	slices.SortStableFunc(ready, func(a, b candidate) int { return cmp.Compare(b.bytes, a.bytes) })
	changed := false
	for _, item := range ready {
		if ctx.Err() != nil {
			break
		}
		account := &ledger.Retired[item.index]
		account.Name, account.Replacement = "", 0
		account.RetryCleanup = now.Add(2 * time.Minute).Unix()
		if verify(account.UID) == nil {
			cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
			account.refresh(cleanup, measure)
			finished := cleanup.Err() == nil
			cancel()
			switch {
			case !slices.ContainsFunc(account.Residue, darwinCacheResidue):
				account.RetryCleanup = 0
			case finished && verify(account.UID) == nil:
				account.RetryCleanup = now.Add(time.Hour).Unix()
			}
		}
		changed = true
	}
	return changed
}

func darwinCacheResidue(dir darwinResidue) bool { return dir.Name == "C" || dir.Name == "T" }

func (account *darwinRetiredAccount) refresh(ctx context.Context, measure func(context.Context, uint32, darwinResidue) (darwinResidue, bool)) {
	slices.SortStableFunc(account.Residue, func(a, b darwinResidue) int {
		return cmp.Compare(b.Bytes, a.Bytes)
	})
	left := account.Residue[:0]
	for _, dir := range account.Residue {
		if ctx.Err() == nil && darwinCacheResidue(dir) {
			var present bool
			dir, present = measure(ctx, account.UID, dir)
			if !present {
				continue
			}
		}
		left = append(left, dir)
	}
	account.Residue = left
}

func verifyDarwinRetiredUID(uid uint32) error {
	if uid < 1<<30 || uid >= 1<<31 {
		return errors.New("retired macOS UID is outside the managed range")
	}
	id := strconv.FormatUint(uint64(uid), 10)
	if account, err := user.LookupId(id); err == nil {
		group, err := user.LookupGroup(darwinStagingGroup)
		if err != nil {
			return err
		}
		if account.Username != darwinRetiredName(id) || account.Gid != group.Gid || account.HomeDir != "/var/empty" {
			return errors.New("retired macOS UID resolves to an unexpected account")
		}
	} else if !errors.As(err, new(user.UnknownUserIdError)) {
		return err
	}
	// A process can have a different effective and real UID.
	if pids, err := listPids(procUIDOnly, uid); err != nil || len(pids) != 0 {
		return errors.Join(errors.New("retired macOS UID still in use"), err)
	}
	return darwinJobIdle(uid)
}

func measureDarwinRetiredResidue(ctx context.Context, uid uint32, dir darwinResidue) (darwinResidue, bool) {
	if ctx.Err() != nil || dir.Inode == 0 || !filepath.IsLocal(dir.Name) || filepath.Base(dir.Name) != dir.Name {
		return dir, true
	}
	if err := checkDarwinAccountDir(dir.Parent, uid); err != nil {
		return dir, !errors.Is(err, os.ErrNotExist)
	}
	root, err := os.OpenRoot(dir.Parent)
	if err != nil {
		return dir, true
	}
	defer root.Close()
	info, err := root.Stat(".")
	if err != nil || !info.IsDir() {
		return dir, true
	}
	st := info.Sys().(*syscall.Stat_t)
	base, err := os.Stat(darwinUserFolders)
	if err != nil || !sameDarwinRetiredContainer(st, uid, dir, base.Sys().(*syscall.Stat_t).Dev) {
		return dir, true
	}
	rel, err := filepath.Rel(darwinUserFolders, dir.Parent)
	if err != nil || strings.Count(rel, "/") != 1 || !darwinCacheResidue(dir) {
		return dir, true
	}
	// Mount device numbers can change on reboot. The pathname, system pin,
	// owner and recorded inode identify the container. Use the current
	// system volume for every descent from this reopened handle.
	dir.Device = st.Dev
	return clearDarwinCache(ctx, root, uid, dir)
}

func sameDarwinRetiredContainer(st *syscall.Stat_t, uid uint32, dir darwinResidue, device int32) bool {
	return st.Uid == uid && st.Ino == dir.Inode && st.Dev == device && st.Flags&unix.SF_NOUNLINK != 0
}

func (ledger *darwinRotationLedger) block(reason string) error {
	ledger.Fault = reason
	return errors.Join(errors.New(reason), ledger.save(), writeDarwinRotationStatus(ledger.status()))
}

func (ledger *darwinRotationLedger) save() error {
	data, err := json.Marshal(ledger)
	if err != nil {
		return err
	}
	return commitDarwinPoolFile(darwinRotationLedgerPath, data, 0600)
}

func writeDarwinRotationStatus(status contract.DarwinJobRetirement) error {
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	return commitDarwinPoolFile(darwinRotationStatusPath, data, 0644)
}

func commitDarwinPoolFile(path string, data []byte, mode os.FileMode) error {
	return localfs.PublishTemp(path, ".job-pool-*", func(f *os.File) error {
		_, err := f.Write(data)
		return errors.Join(err, f.Chmod(mode), f.Sync())
	}, localfs.RenameDurable)
}

// Two scheduler-denied names per slot let the replacement be staged while
// the old record still exists. Every import gets a new UID and GeneratedUID.
func darwinReplacementName(slot int, oldName string) string {
	prefix := "_myce_job_rotate_" + strconv.Itoa(slot+1) + "_"
	if oldName == prefix+"a" {
		return prefix + "b"
	}
	return prefix + "a"
}

func (account darwinRetiredAccount) replacementName() string {
	if account.Name != "" {
		return account.Name
	}
	// Older ledgers already reserved a UID and may have imported this name.
	return "_myce_job_slot_" + strconv.FormatUint(uint64(account.Replacement), 10)
}

func checkDarwinSchedulerPolicy(name string) error {
	info, err := os.Lstat(darwinSchedulerPolicy)
	if err != nil {
		return fmt.Errorf("read installed macOS job scheduler policy: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&022 != 0 || info.Sys().(*syscall.Stat_t).Uid != 0 {
		return errors.New("macOS job scheduler policy must be a root-owned regular file")
	}
	policy, err := os.ReadFile(darwinSchedulerPolicy)
	if err != nil {
		return err
	}
	if !slices.Contains(strings.Fields(string(policy)), name) {
		return errors.New("replacement macOS job account lacks installed scheduler policy")
	}
	return nil
}

func darwinDirectoryCommand(ctx context.Context, path string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = []string{"LC_ALL=C"}
	cmd.WaitDelay = time.Second
	return cmd
}

func stageDarwinReplacement(ctx context.Context, uid uint32, name string) error {
	id := strconv.FormatUint(uint64(uid), 10)
	staging, err := user.LookupGroup(darwinStagingGroup)
	if err != nil {
		return err
	}
	existing, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil {
		return err
	}
	if existing == "" {
		if err := importDarwinReplacement(ctx, id, name, darwinStagingGID); err != nil {
			return err
		}
	} else if existing != name {
		return errors.New("existing replacement UID belongs to another macOS account")
	}
	// A resumed import has never been eligible for a job. Revalidate the
	// existing locked record without deleting and reimporting the same UID.
	if err := checkDarwinLocalJobRecord(ctx, id, name, darwinStagingGID); err != nil {
		return err
	}
	u, err := user.LookupId(id)
	if err != nil || u.Username != name || u.Gid != staging.Gid || u.Uid != id || u.HomeDir != "/var/empty" {
		return errors.Join(errors.New("replacement UID does not resolve to its locked staging account"), err)
	}
	admin, err := user.LookupGroup("admin")
	if err != nil {
		return err
	}
	jobs, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	groups, err := u.GroupIds()
	if err != nil || slices.Contains(groups, admin.Gid) || slices.Contains(groups, jobs.Gid) {
		return errors.Join(errors.New("replacement account could have administrator or job-group access"), err)
	}
	token := darwinDirectoryCommand(ctx, "/usr/sbin/sysadminctl", "-secureTokenStatus", name)
	if out, err := token.CombinedOutput(); err != nil || !strings.HasSuffix(strings.TrimSpace(string(out)), "Secure token is DISABLED for user "+name) {
		return errors.Join(errors.New("could not verify the replacement account lacks a secure token"), err)
	}
	return darwinJobIdle(uid)
}

func checkDarwinLocalJobRecord(ctx context.Context, id, name, gid string) error {
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-read", "/Users/"+name)
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("read macOS job directory-service record: %w", err)
	}
	lines := strings.Split(string(out), "\n")
	for _, expected := range []string{"RecordName: " + name, "UniqueID: " + id, "PrimaryGroupID: " + gid,
		"NFSHomeDirectory: /var/empty", "UserShell: /usr/bin/false", "Password: *"} {
		if !slices.Contains(lines, expected) {
			return errors.New("macOS job account does not have the expected locked directory-service record")
		}
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "AuthenticationAuthority:") }) {
		return errors.New("macOS job account has directory-service login authority")
	}
	return nil
}

func activateDarwinReplacement(ctx context.Context, uid uint32, name string) error {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-change", "/Users/"+name, "PrimaryGroupID", darwinStagingGID, group.Gid)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("authorize validated macOS job account: %w", err)
	}
	return checkDarwinLocalJobRecord(ctx, strconv.FormatUint(uint64(uid), 10), name, group.Gid)
}

// A published roster entry has passed scheduler policy and the isolation
// audit. It may still be outside the job group if activation was interrupted.
func finishDarwinReplacement(ctx context.Context, account darwinRetiredAccount) error {
	uid, name := account.Replacement, account.replacementName()
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	if err := checkDarwinLocalJobRecord(ctx, strconv.FormatUint(uint64(uid), 10), name, group.Gid); err == nil {
		return nil
	}
	if err := stageDarwinReplacement(ctx, uid, name); err != nil {
		return err
	}
	return activateDarwinReplacement(ctx, uid, name)
}

func importDarwinReplacement(ctx context.Context, id, name, gid string) error {
	f, err := os.CreateTemp(darwinRootDir, ".job-import-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	const format = "0x0A 0x5C 0x3A 0x2C dsRecTypeStandard:Users 8 dsAttrTypeStandard:RecordName dsAttrTypeStandard:Password dsAttrTypeStandard:UniqueID dsAttrTypeStandard:PrimaryGroupID dsAttrTypeStandard:RealName dsAttrTypeStandard:NFSHomeDirectory dsAttrTypeStandard:UserShell dsAttrTypeNative:IsHidden"
	_, err = fmt.Fprintf(f, "%s\n%s:*:%s:%s:%s:/var/empty:/usr/bin/false:1\n", format, name, id, gid, name)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dsimport", f.Name(), "/Local/Default", "I")
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("import replacement macOS job account: %w", err)
	}
	return nil
}

func lookupDarwinLocalUID(ctx context.Context, uid uint32) (string, error) {
	id := strconv.FormatUint(uint64(uid), 10)
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-search", "/Users", "UniqueID", id)
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("search local directory service for macOS UID: %w", err)
	}
	return parseDarwinLocalUID(out, id)
}

func parseDarwinLocalUID(out []byte, id string) (string, error) {
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return "", nil
	}
	if len(fields) != 6 || filepath.Base(fields[0]) != fields[0] ||
		!slices.Equal(fields[1:], []string{"UniqueID", "=", "(", id, ")"}) {
		return "", errors.New("unexpected or ambiguous local directory-service UID search result")
	}
	return fields[0], nil
}

func darwinRetiredName(id string) string { return "_myce_retired_" + id }

func retireDarwinAccount(ctx context.Context, uid uint32) error {
	id := strconv.FormatUint(uint64(uid), 10)
	retired := darwinRetiredName(id)
	name, err := lookupDarwinLocalUID(ctx, uid)
	switch {
	case err != nil:
		return err
	case name == "":
		// An older helper may have deleted this UID before publishing.
		return darwinJobIdle(uid)
	case name == retired:
		return checkDarwinLocalJobRecord(ctx, id, retired, darwinStagingGID)
	case !strings.HasPrefix(name, "_myce_job_"):
		return errors.New("local account differs from the managed macOS job UID")
	}
	if err := darwinJobIdle(uid); err != nil {
		if stopErr := bootoutDarwinJob(ctx, uid); stopErr != nil {
			return errors.Join(err, stopErr)
		}
	}
	record := "/Users/" + name
	// Keep the UID resolvable for late requests by macOS system daemons.
	// Revoke the job group before freeing the scheduler-denied slot name.
	// A retry can find either the demoted record or the final retired name.
	if err := checkDarwinLocalJobRecord(ctx, id, name, darwinStagingGID); err != nil {
		jobs, err := user.LookupGroup(darwinJobGroup)
		if err != nil {
			return err
		}
		if err := checkDarwinLocalJobRecord(ctx, id, name, jobs.Gid); err != nil {
			return err
		}
		cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-change", record, "PrimaryGroupID", jobs.Gid, darwinStagingGID)
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("revoke retired macOS job group: %w", err)
		}
	}
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-change", record, "RecordName", name, retired)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("rename retired macOS job account: %w", err)
	}
	return checkDarwinLocalJobRecord(ctx, id, retired, darwinStagingGID)
}
