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
	darwinRetirementCount    = 1000
	darwinRetirementBytes    = 1 << 30
)

type darwinResidue struct {
	Parent   string
	Name     string
	Bytes    uint64
	Measured bool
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
			if !residue.Measured {
				status.Unmeasured++
			}
		}
	}
	return status
}

func (ledger *darwinRotationLedger) reserve(residue []darwinResidue) string {
	status := ledger.status()
	if status.Retired >= darwinRetirementCount {
		return "macOS job rotation stopped at the 1,000 retired UID limit"
	}
	for _, dir := range residue {
		if dir.Bytes > darwinRetirementBytes || status.KnownBytes > darwinRetirementBytes-dir.Bytes {
			return "macOS job rotation stopped at the 1 GiB retired storage limit"
		}
		status.KnownBytes += dir.Bytes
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
		if err := ledger.cleanupAfterBoot(); err != nil {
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
		if err := ledger.cleanupAfterBoot(); err != nil {
			return err
		}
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
	return ledger.recordPublishedReplacement()
}

func rotateDarwinJob(uid uint32, residue []darwinResidue) error {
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
		if reason := ledger.reserve(residue); reason != "" {
			return ledger.block(reason)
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
	if idx >= 0 {
		if err := darwinJobIdle(old.UID); err != nil {
			return err
		}
		if err := provisionDarwinReplacement(old.Replacement); err != nil {
			return err
		}
		// A worker holding a stale snapshot of the roster cannot claim an
		// old slot once its account is gone. Keep its UID in the ledger.
		if err := removeDarwinRetiredAccount(old.UID); err != nil {
			return err
		}
		roster[idx] = old.Replacement
		var lines strings.Builder
		for _, uid := range roster {
			fmt.Fprintln(&lines, uid)
		}
		if err := commitDarwinPoolFile(darwinRoster, []byte(lines.String()), 0644); err != nil {
			return err
		}
	}
	return ledger.recordPublishedReplacement()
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

func (ledger *darwinRotationLedger) cleanupAfterBoot() error {
	boot, err := unix.SysctlTimeval("kern.boottime")
	if err != nil || ledger.Boot == 0 || boot.Sec == ledger.Boot {
		return err
	}
	previous := ledger.status()
	for i := range ledger.Retired {
		account := &ledger.Retired[i]
		if err := darwinJobIdle(account.UID); err != nil {
			continue
		}
		account.Residue = slices.DeleteFunc(account.Residue, func(dir darwinResidue) bool {
			if !darwinProtectedResidue(dir.Parent, dir.Name) {
				return false
			}
			if err := checkDarwinAccountDir(dir.Parent, account.UID); err != nil {
				return errors.Is(err, os.ErrNotExist)
			}
			root, err := os.OpenRoot(dir.Parent)
			if err != nil {
				return false
			}
			defer root.Close()
			return root.RemoveAll(dir.Name) == nil
		})
	}
	current := ledger.status()
	if previous.KnownBytes != current.KnownBytes {
		ledger.Fault = ledger.reserve(nil)
	}
	ledger.Boot = boot.Sec
	if err := ledger.save(); err != nil {
		return err
	}
	return writeDarwinRotationStatus(ledger.status())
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

func provisionDarwinReplacement(uid uint32) error {
	id := strconv.FormatUint(uint64(uid), 10)
	name := "_myce_job_slot_" + id
	if _, err := user.LookupId(id); errors.As(err, new(user.UnknownUserIdError)) {
		group, err := user.LookupGroup(darwinJobGroup)
		if err != nil {
			return err
		}
		if err := importDarwinReplacement(id, name, group.Gid); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	u, err := darwinJobAccount(uid)
	if err != nil || u.Username != name {
		return errors.Join(errors.New("replacement UID does not resolve to its managed account"), err)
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
	groups, err := u.GroupIds()
	if err != nil || slices.Contains(groups, admin.Gid) {
		return errors.Join(errors.New("replacement account could have administrator access"), err)
	}
	if err := denyDarwinScheduledWork("cron", name); err != nil {
		return err
	}
	if err := denyDarwinScheduledWork("at", name); err != nil {
		return err
	}
	return darwinJobIdle(uid)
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
	if err := darwinJobIdle(uid); err != nil {
		return err
	}
	cmd := exec.Command("/usr/bin/dscl", ".", "-delete", "/Users/"+u.Username)
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("retire macOS job account: %w", err)
	}
	if _, err := user.LookupId(u.Uid); !errors.As(err, new(user.UnknownUserIdError)) {
		return errors.Join(errors.New("retired UID still has a directory-service record"), err)
	}
	return nil
}
