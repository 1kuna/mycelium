package runtime

import (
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

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const (
	darwinRotationLedgerPath = darwinRootDir + "/job-retirements"
	darwinRotationStatusPath = darwinRootDir + "/job-retirement-status"
	darwinRetirementOpaque   = 1000
	darwinRetirementBytes    = 1 << 30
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
	Residue     []darwinResidue
}

// Record a replacement before importing its account. Keep retired UIDs even
// after the OS removes their last files so the allocator never releases them.
type darwinRotationLedger struct {
	Next    uint32
	Boot    int64
	Fault   string `json:",omitempty"`
	Pending *darwinRetiredAccount
	Retired []darwinRetiredAccount
}

func (r *Runner) DarwinJobRetirement() contract.DarwinJobRetirement {
	var status contract.DarwinJobRetirement
	if r.cfg.Installed {
		if data, err := os.ReadFile(darwinRotationStatusPath); err == nil {
			_ = json.Unmarshal(data, &status)
		}
	}
	return status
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

func (ledger *darwinRotationLedger) reserve(residue []darwinResidue) string {
	status := ledger.status()
	for _, dir := range residue {
		if dir.Bytes > darwinRetirementBytes || status.KnownBytes > darwinRetirementBytes-dir.Bytes {
			return "macOS job rotation stopped at the 1 GiB retired storage limit"
		}
		status.KnownBytes += dir.Bytes
		status.Unmeasured += dir.Unmeasured
	}
	if status.Unmeasured > darwinRetirementOpaque {
		return "macOS job rotation stopped at the limit of 1,000 unmeasurable entries"
	}
	return ""
}

func withDarwinRotation(fn func(*darwinRotationLedger) error) error {
	lock, err := os.OpenFile(darwinRotationLedgerPath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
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
func maintainDarwinRotations() error {
	return withDarwinRotation(func(ledger *darwinRotationLedger) error {
		if err := ledger.finishPublishedReplacement(); err != nil {
			return err
		}
		if err := ledger.refreshResidueAfterBoot(); err != nil {
			return err
		}
		return writeDarwinRotationStatus(ledger.status())
	})
}

// An interrupted reset can reach here even when the old directory-service
// record is already gone. A completed rotation is also a completed reset.
func resumeDarwinRotation(uid uint32) (bool, error) {
	if _, err := os.Stat(darwinRotationLedgerPath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	var recovered bool
	err := withDarwinRotation(func(ledger *darwinRotationLedger) error {
		if ledger.Pending != nil && ledger.Pending.UID == uid {
			if err := ledger.publishReplacement(); err != nil {
				return err
			}
		} else if err := ledger.finishPublishedReplacement(); err != nil {
			return err
		}
		recovered = slices.ContainsFunc(ledger.Retired, func(old darwinRetiredAccount) bool { return old.UID == uid })
		return nil
	})
	return recovered, err
}

func (ledger *darwinRotationLedger) finishPublishedReplacement() error {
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
	if err := finishDarwinReplacement(ledger.Pending.Replacement); err != nil {
		return err
	}
	return ledger.recordPublishedReplacement()
}

func rotateDarwinJob(uid uint32, dir string) error {
	return withDarwinRotation(func(ledger *darwinRotationLedger) error {
		roster, err := readDarwinRoster(darwinRoster)
		if err != nil || !slices.Contains(roster, uid) {
			return errors.Join(errors.New("only a provisioned slot can rotate"), err)
		}
		if ledger.Pending != nil {
			if ledger.Pending.UID != uid {
				return errors.New("another macOS job rotation needs recovery")
			}
			return ledger.publishReplacement()
		}
		// statfs already includes every retained directory and vault in
		// actual free bytes, even when the vault refuses a file-by-file sum.
		free, _, err := localfs.Usage(darwinUserFolders)
		if err != nil {
			return err
		}
		if free <= 40<<30 {
			return ledger.block("macOS job rotation stopped at the 40 GiB free disk floor")
		}
		boot, err := unix.SysctlTimeval("kern.boottime")
		if err != nil {
			return err
		}
		if ledger.Boot == 0 {
			ledger.Boot = boot.Sec
		}
		next, err := ledger.allocate(roster)
		if err != nil {
			return err
		}
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return err
		}
		residue, err := auditDarwinAccountContainer(dir, uid, func(probe darwinResidueProbe) error {
			return probeDarwinResidue(next, probe)
		})
		if err != nil {
			return err
		}
		if reason := ledger.reserve(residue); reason != "" {
			return ledger.block(reason)
		}
		// Persist the isolation audit and replacement UID before touching the
		// old account or the roster. A recovered transaction can finish it.
		ledger.Pending = &darwinRetiredAccount{UID: uid, Replacement: next, Residue: residue}
		if err := ledger.save(); err != nil {
			return err
		}
		return ledger.publishReplacement()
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

func (ledger *darwinRotationLedger) publishReplacement() error {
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
		if err := finishDarwinReplacement(old.Replacement); err != nil {
			return err
		}
		return ledger.recordPublishedReplacement()
	}
	if err := darwinJobIdle(old.UID); err != nil {
		return err
	}
	roster[idx] = old.Replacement
	if err := runDarwinReplacement(
		func() error { return stageDarwinReplacement(old.Replacement) },
		func() error { return removeDarwinRetiredAccount(old.UID) },
		func() error { return commitDarwinRoster(roster) },
		func() error { return activateDarwinReplacement(old.Replacement) },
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
	ledger.Fault = ledger.reserve(nil)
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

func (ledger *darwinRotationLedger) refreshResidueAfterBoot() error {
	boot, err := unix.SysctlTimeval("kern.boottime")
	if err != nil || ledger.Boot == 0 || boot.Sec == ledger.Boot {
		return err
	}
	roster, err := readDarwinRoster(darwinRoster)
	if err != nil {
		return err
	}
	previous := ledger.status()
	ledger.refreshRetiredResidue(roster, verifyDarwinRetiredUID, measureDarwinRetiredResidue)
	current := ledger.status()
	if previous.KnownBytes != current.KnownBytes || previous.Unmeasured != current.Unmeasured {
		ledger.Fault = ledger.reserve(nil)
	}
	ledger.Boot = boot.Sec
	if err := ledger.save(); err != nil {
		return err
	}
	return writeDarwinRotationStatus(ledger.status())
}

// Recount residue after macOS has had a chance to reclaim it. Preserve the
// permanent UID reservation even if the directories have disappeared.
func (ledger *darwinRotationLedger) refreshRetiredResidue(roster []uint32, verify func(uint32) error, measure func(uint32, darwinResidue) (darwinResidue, bool)) {
	for i := range ledger.Retired {
		account := &ledger.Retired[i]
		uid := account.UID
		if slices.Contains(roster, uid) || ledger.Pending != nil && (ledger.Pending.UID == uid || ledger.Pending.Replacement == uid) {
			continue
		}
		if err := verify(uid); err != nil {
			continue
		}
		left := account.Residue[:0]
		for _, dir := range account.Residue {
			if measured, present := measure(uid, dir); present {
				left = append(left, measured)
			}
		}
		account.Residue = left
	}
}

func verifyDarwinRetiredUID(uid uint32) error {
	id := strconv.FormatUint(uint64(uid), 10)
	if _, err := user.LookupId(id); !errors.As(err, new(user.UnknownUserIdError)) {
		return errors.Join(errors.New("retired macOS UID still has an account"), err)
	}
	return darwinJobIdle(uid)
}

func measureDarwinRetiredResidue(uid uint32, dir darwinResidue) (darwinResidue, bool) {
	if dir.Inode == 0 || !filepath.IsLocal(dir.Name) || filepath.Base(dir.Name) != dir.Name {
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
	if st.Uid != uid || st.Dev != dir.Device || st.Ino != dir.Inode {
		return dir, true
	}
	if _, err := root.Lstat(dir.Name); errors.Is(err, os.ErrNotExist) {
		return dir, false
	}
	dir.Bytes, dir.Unmeasured = darwinResidueBytes(root.FS(), dir.Name)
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
	parent := filepath.Dir(path)
	f, err := os.CreateTemp(parent, ".job-pool-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(data)
	if err := errors.Join(writeErr, f.Chmod(mode), f.Sync(), f.Close()); err != nil {
		return err
	}
	return localfs.RenameDurable(f.Name(), path)
}

func stageDarwinReplacement(uid uint32) error {
	id := strconv.FormatUint(uint64(uid), 10)
	name := "_myce_job_slot_" + id
	staging, err := user.LookupGroup(darwinStagingGroup)
	if err != nil {
		return err
	}
	if u, err := user.LookupId(id); err == nil {
		if u.Username != name || u.Gid != staging.Gid {
			return errors.New("existing replacement UID is not a staged macOS job account")
		}
		// Discard an interrupted import outside the job group before trying
		// again. The staging identity has never been eligible for a job.
		if err := deleteDarwinJobRecord(uid, name); err != nil {
			return err
		}
	} else if !errors.As(err, new(user.UnknownUserIdError)) {
		return err
	}
	if err := importDarwinReplacement(id, name, darwinStagingGID); err != nil {
		return err
	}
	u, err := user.LookupId(id)
	if err != nil || u.Username != name || u.Gid != staging.Gid || u.Uid != id || u.HomeDir != "/var/empty" {
		return errors.Join(errors.New("replacement UID does not resolve to its locked staging account"), err)
	}
	cmd := exec.Command("/usr/bin/dscl", ".", "-read", "/Users/"+name)
	cmd.Env = []string{}
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("read replacement directory-service record: %w", err)
	}
	lines := strings.Split(string(out), "\n")
	if !slices.Contains(lines, "UserShell: /usr/bin/false") || !slices.Contains(lines, "Password: *") ||
		slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "AuthenticationAuthority:") }) {
		return errors.New("replacement account does not have a locked directory-service record")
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
	token := exec.Command("/usr/sbin/sysadminctl", "-secureTokenStatus", name)
	token.Env = []string{"LC_ALL=C"}
	if out, err := token.CombinedOutput(); err != nil || !strings.HasSuffix(strings.TrimSpace(string(out)), "Secure token is DISABLED for user "+name) {
		return errors.Join(errors.New("could not verify the replacement account lacks a secure token"), err)
	}
	if err := denyDarwinScheduledWork("cron", name); err != nil {
		return err
	}
	if err := denyDarwinScheduledWork("at", name); err != nil {
		return err
	}
	return darwinJobIdle(uid)
}

func activateDarwinReplacement(uid uint32) error {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	name := "_myce_job_slot_" + strconv.FormatUint(uint64(uid), 10)
	cmd := exec.Command("/usr/bin/dscl", ".", "-change", "/Users/"+name, "PrimaryGroupID", darwinStagingGID, group.Gid)
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("authorize validated macOS job account: %w", err)
	}
	if u, err := darwinJobAccount(uid); err != nil || u.Username != name {
		return errors.Join(errors.New("replacement UID did not join the macOS job group"), err)
	}
	return nil
}

// A published roster entry may still be outside the group if the helper
// stopped before activation. Discard that staged account and validate again.
// A UID already in the group was validated and may have become a live slot.
func finishDarwinReplacement(uid uint32) error {
	if u, err := darwinJobAccount(uid); err == nil {
		if u.Username != "_myce_job_slot_"+strconv.FormatUint(uint64(uid), 10) {
			return errors.New("published replacement UID has an unexpected account")
		}
		return nil
	}
	if err := stageDarwinReplacement(uid); err != nil {
		return err
	}
	return activateDarwinReplacement(uid)
}

func importDarwinReplacement(id, name, gid string) error {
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
	cmd := exec.Command("/usr/bin/dsimport", f.Name(), "/Local/Default", "I")
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("import replacement macOS job account: %w", err)
	}
	return nil
}

func denyDarwinScheduledWork(kind, name string) error {
	prefix := "/private/var/at/" + kind
	if allow, err := os.ReadFile(prefix + ".allow"); err == nil {
		if slices.Contains(strings.Fields(string(allow)), name) {
			return fmt.Errorf("replacement account is on the %s allow list", kind)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	deny, err := os.ReadFile(prefix + ".deny")
	if errors.Is(err, os.ErrNotExist) {
		if kind == "at" {
			return nil // the OS already restricts at to root without either list
		}
	} else if err != nil {
		return err
	}
	if slices.Contains(strings.Fields(string(deny)), name) {
		return nil
	}
	file, err := os.OpenFile(prefix+".deny", os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0644)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(file, "\n%s\n", name)
	return errors.Join(err, file.Sync(), file.Close())
}

func removeDarwinRetiredAccount(uid uint32) error {
	u, err := darwinJobAccount(uid)
	if errors.As(err, new(user.UnknownUserIdError)) {
		return nil
	}
	if err != nil {
		return err
	}
	return deleteDarwinJobRecord(uid, u.Username)
}

func deleteDarwinJobRecord(uid uint32, name string) error {
	if err := darwinJobIdle(uid); err != nil {
		return err
	}
	cmd := exec.Command("/usr/bin/dscl", ".", "-delete", "/Users/"+name)
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("retire macOS job account: %w", err)
	}
	if _, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); !errors.As(err, new(user.UnknownUserIdError)) {
		return errors.Join(errors.New("retired UID still has a directory-service record"), err)
	}
	return nil
}
