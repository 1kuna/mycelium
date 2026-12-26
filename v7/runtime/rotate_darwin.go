package runtime

import (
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
	UID         uint32
	Replacement uint32
	Name        string `json:",omitempty"`
	Residue     []darwinResidue
}

// Record a replacement before importing its account. Keep retired UIDs even
// after the OS removes their last files so the allocator never releases them.
type darwinRotationLedger struct {
	Next    uint32
	Fault   string `json:",omitempty"`
	Pending *darwinRetiredAccount
	Retired []darwinRetiredAccount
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
		for _, residue := range account.Residue {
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
	return fn(&ledger)
}

// Maintenance can finish a ledger write for a roster already published. An
// unpublished replacement still needs the old UID's lease lock to proceed.
func maintainDarwinRotations(ctx context.Context) error {
	if err := withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		if err := ledger.finishPublishedReplacement(ctx); err != nil {
			return err
		}
		return writeDarwinRotationStatus(ledger.status())
	}); err != nil {
		return err
	}
	// Retake the lock for each short batch, so that finished jobs can rotate
	// their accounts meanwhile. What is left waits for the next maintenance.
	tried := map[uint32]bool{}
	for end := time.Now().Add(25 * time.Second); time.Now().Before(end); {
		var more bool
		if err := withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
			roster, err := readDarwinRoster(darwinRoster)
			if err != nil {
				return err
			}
			batch := time.Now().Add(2 * time.Second)
			var changed bool
			changed, more = ledger.reclaimRetired(roster, tried, func() bool { return time.Now().After(batch) },
				verifyDarwinRetiredUID, func(uid uint32, residue []darwinResidue) []darwinResidue {
					return reclaimDarwinAccount(ctx, uid, residue)
				})
			if !changed {
				return nil
			}
			return errors.Join(ledger.save(), writeDarwinRotationStatus(ledger.status()))
		}); err != nil || !more {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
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
		u, err := darwinJobAccount(uid)
		if err != nil {
			return err
		}
		name := darwinReplacementName(slot, u.Username)
		if err := checkDarwinSchedulerPolicy(name); err != nil {
			return err
		}
		next, err := ledger.allocate(roster)
		if err != nil {
			return err
		}
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return err
		}
		residue, err := auditDarwinAccountContainer(dir, uid, func(probe darwinResidueProbe) error {
			return probeDarwinResidue(ctx, next, probe)
		})
		if err != nil {
			return err
		}
		// Delete before looking at free space, so that a full disk can recover.
		// Whatever macOS refuses stays behind with the retired UID.
		if err := darwinJobIdle(uid); err != nil {
			return err
		}
		residue = reclaimDarwinAccount(ctx, uid, residue)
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
	if err := darwinJobIdle(old.UID); err != nil {
		return err
	}
	name := old.replacementName()
	if err := checkDarwinSchedulerPolicy(name); err != nil {
		return err
	}
	roster[idx] = old.Replacement
	if err := runDarwinReplacement(
		func() error { return stageDarwinReplacement(ctx, old.Replacement, name) },
		func() error { return removeDarwinRetiredAccount(ctx, old.UID) },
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
	ledger.Retired = append(ledger.Retired, *ledger.Pending)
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

// reclaimRetired deletes what retired accounts still have on disk, including
// what earlier versions left. It keeps every UID reserved. tried holds the
// accounts already visited; more reports that it stopped before the last one.
func (ledger *darwinRotationLedger) reclaimRetired(roster []uint32, tried map[uint32]bool, stop func() bool, verify func(uint32) error, reclaim func(uint32, []darwinResidue) []darwinResidue) (changed, more bool) {
	for i := range ledger.Retired {
		account := &ledger.Retired[i]
		uid := account.UID
		if tried[uid] || slices.Contains(roster, uid) || ledger.Pending != nil && (ledger.Pending.UID == uid || ledger.Pending.Replacement == uid) ||
			!slices.ContainsFunc(account.Residue, func(dir darwinResidue) bool { return dir.Bytes > 0 }) {
			continue
		}
		if stop() {
			return changed, true
		}
		tried[uid] = true
		if err := verify(uid); err != nil {
			continue
		}
		left := reclaim(uid, account.Residue)
		changed = changed || !slices.Equal(left, account.Residue)
		account.Residue = left
	}
	return changed, false
}

// reclaimDarwinAccount deletes a finished account's data and returns what is
// still worth recording: data that could not be deleted or measured, but not
// the empty folders macOS keeps.
func reclaimDarwinAccount(ctx context.Context, uid uint32, residue []darwinResidue) []darwinResidue {
	// Leave the rest of a huge account to maintenance, so that the slot is
	// free again within the helper's own deadline.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var left []darwinResidue
	for _, dir := range residue {
		if dir, present := reclaimDarwinResidue(ctx, uid, dir); present && (dir.Bytes > 0 || dir.Unmeasured > 0) {
			left = append(left, dir)
		}
	}
	return left
}

func verifyDarwinRetiredUID(uid uint32) error {
	id := strconv.FormatUint(uint64(uid), 10)
	if _, err := user.LookupId(id); !errors.As(err, new(user.UnknownUserIdError)) {
		return errors.Join(errors.New("retired macOS UID still has an account"), err)
	}
	return darwinJobIdle(uid)
}

// reclaimDarwinResidue deletes one entry of a finished account's per-user
// folder and measures what is left. An entry it cannot identify stays as is.
func reclaimDarwinResidue(ctx context.Context, uid uint32, dir darwinResidue) (darwinResidue, bool) {
	unknown := dir
	unknown.Unmeasured = max(1, dir.Unmeasured)
	if dir.Inode == 0 || !filepath.IsLocal(dir.Name) || filepath.Base(dir.Name) != dir.Name || dir.Name == "." {
		return unknown, true
	}
	if err := checkDarwinAccountDir(dir.Parent, uid); err != nil {
		return unknown, !errors.Is(err, os.ErrNotExist)
	}
	root, err := os.OpenRoot(dir.Parent)
	if err != nil {
		return unknown, true
	}
	defer root.Close()
	parent, err := root.Open(".")
	if err != nil {
		return unknown, true
	}
	defer parent.Close()
	info, err := parent.Stat()
	if err != nil {
		return unknown, true
	}
	st := info.Sys().(*syscall.Stat_t)
	if st.Uid != uid || st.Dev != dir.Device || st.Ino != dir.Inode {
		return unknown, true
	}
	return clearDarwinResidue(ctx, root, parent, dir)
}

func clearDarwinResidue(ctx context.Context, root *os.Root, parent *os.File, dir darwinResidue) (darwinResidue, bool) {
	// This fails whenever macOS keeps the folder itself, so measure the result.
	_ = removeDarwinTree(ctx, parent, dir.Name)
	if _, err := root.Lstat(dir.Name); errors.Is(err, os.ErrNotExist) {
		return dir, false
	}
	dir.Bytes, dir.Unmeasured = darwinResidueBytes(root, dir.Name)
	return dir, true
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
		return fmt.Errorf("read replacement directory-service record: %w", err)
	}
	lines := strings.Split(string(out), "\n")
	for _, expected := range []string{"RecordName: " + name, "UniqueID: " + id, "PrimaryGroupID: " + gid,
		"NFSHomeDirectory: /var/empty", "UserShell: /usr/bin/false", "Password: *"} {
		if !slices.Contains(lines, expected) {
			return errors.New("replacement account does not have the expected locked directory-service record")
		}
	}
	if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "AuthenticationAuthority:") }) {
		return errors.New("replacement account has directory-service login authority")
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

func removeDarwinRetiredAccount(ctx context.Context, uid uint32) error {
	return retireDarwinLocalUID(func() (string, error) { return lookupDarwinLocalUID(ctx, uid) }, func(name string) error {
		u, err := darwinJobAccount(uid)
		if err != nil || u.Username != name {
			return errors.Join(errors.New("local account differs from the managed macOS job UID"), err)
		}
		if err := darwinJobIdle(uid); err != nil {
			return err
		}
		cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-delete", "/Users/"+name)
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("retire macOS job account: %w", err)
		}
		return nil
	})
}

func retireDarwinLocalUID(lookup func() (string, error), remove func(string) error) error {
	name, err := lookup()
	if err != nil || name == "" {
		return err
	}
	if err := remove(name); err != nil {
		return err
	}
	// Verify deletion against the node we changed. getpwuid can continue to
	// return the deleted record from the name-service cache.
	if name, err := lookup(); err != nil || name != "" {
		return errors.Join(errors.New("could not confirm UID retirement in local directory service"), err)
	}
	return nil
}
