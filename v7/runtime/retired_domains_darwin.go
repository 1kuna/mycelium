package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	darwinRetiredAccountGrace = 30 * time.Minute
	darwinRetiredAccountLimit = 256
)

// An older helper can rewrite the ledger without the expiry fields. Discover
// the locked records it left behind once, then persist the recovered index.
func (ledger *darwinRotationLedger) indexKeptAccounts(ctx context.Context) error {
	out, err := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-list", "/Users", "UniqueID").Output()
	if err != nil {
		return fmt.Errorf("find locked macOS retirement records: %w", err)
	}
	present := make(map[uint32]bool)
	for line := range strings.SplitSeq(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == darwinRetiredName(fields[1]) {
			if uid, err := parseDarwinJobUID(fields[1]); err == nil {
				present[uid] = true
			}
		}
	}
	until := time.Now().Add(darwinRetiredAccountGrace).Unix()
	for i := range ledger.Retired {
		account := &ledger.Retired[i]
		if present[account.UID] && account.ResolveUntil == 0 {
			account.ResolveUntil = until
		}
	}
	ledger.KeptRecordsIndexed = true
	return nil
}

func (ledger *darwinRotationLedger) keptAccounts() int {
	count := 0
	for _, account := range ledger.Retired {
		if account.ResolveUntil != 0 {
			count++
		}
	}
	return count
}

func (ledger *darwinRotationLedger) pruneRetiredAccounts(ctx context.Context, roster []uint32, all bool) (bool, error) {
	now := time.Now().Unix()
	var changed bool
	var failures error
	for i := range ledger.Retired {
		if ctx.Err() != nil {
			break
		}
		account := &ledger.Retired[i]
		if account.ResolveUntil == 0 || (!all && account.ResolveUntil > now) || slices.Contains(roster, account.UID) ||
			ledger.Pending != nil && (account.UID == ledger.Pending.UID || account.UID == ledger.Pending.Replacement) {
			continue
		}
		removed, err := pruneDarwinAccount(ctx, account.UID)
		if removed {
			account.ResolveUntil = 0
			changed = true
		}
		if ctx.Err() == nil {
			failures = errors.Join(failures, err)
		}
	}
	if all && ledger.keptAccounts() != 0 {
		failures = errors.Join(failures, errors.New("some retired macOS job accounts are still in use"))
	}
	return changed, failures
}

func pruneDarwinAccount(ctx context.Context, uid uint32) (bool, error) {
	name, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil || name == "" {
		return err == nil, err
	}
	id := strconv.FormatUint(uint64(uid), 10)
	if name != darwinRetiredName(id) {
		return false, errors.New("retired macOS UID belongs to another account")
	}
	if err := checkDarwinLocalJobRecord(ctx, id, name, darwinStagingGID); err != nil {
		return false, err
	}
	domains, err := darwinLaunchDomains(ctx)
	if err != nil {
		return false, err
	}
	if domains[uid] {
		// Let launchd finish with the account while its UID still resolves.
		if checkDarwinJobServices(uid) != nil {
			return false, nil
		}
		if err := bootoutDarwinJob(ctx, uid); err != nil {
			return false, err
		}
		domains, err = darwinLaunchDomains(ctx)
		if err != nil {
			return false, err
		}
	}
	if domains[uid] || verifyDarwinRetiredUID(uid) != nil {
		return false, nil
	}
	cmd := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-delete", "/Users/"+name)
	if err := cmd.Run(); err != nil {
		return false, fmt.Errorf("delete expired macOS job record: %w", err)
	}
	left, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil || left != "" {
		return false, errors.Join(errors.New("could not confirm expired macOS record deletion"), err)
	}
	return true, nil
}

// Printing an individual user target can create it. The system listing
// observes existing subdomains without activating any of them.
func darwinLaunchDomains(ctx context.Context) (map[uint32]bool, error) {
	out, err := darwinDirectoryCommand(ctx, "/bin/launchctl", "print", "system").Output()
	if err != nil {
		return nil, err
	}
	return parseDarwinLaunchDomains(string(out))
}

func parseDarwinLaunchDomains(out string) (map[uint32]bool, error) {
	domains := make(map[uint32]bool)
	var inside bool
	for line := range strings.SplitSeq(out, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case !inside:
			inside = line == "subdomains = {"
		case line == "}":
			return domains, nil
		default:
			kind, id, ok := strings.Cut(line, "/")
			if ok && (kind == "user" || kind == "gui") {
				if uid, err := parseDarwinJobUID(id); err == nil {
					domains[uid] = true
				}
			}
		}
	}
	return nil, errors.New("launchctl did not list macOS subdomains")
}

func (ledger *darwinRotationLedger) orphanedDomains(ctx context.Context) ([]uint32, error) {
	domains, err := darwinLaunchDomains(ctx)
	if err != nil {
		return nil, err
	}
	var orphaned []uint32
	for _, account := range ledger.Retired {
		uid := account.UID
		if !domains[uid] {
			continue
		}
		if _, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); errors.As(err, new(user.UnknownUserIdError)) &&
			verifyDarwinRetiredUID(uid) == nil {
			orphaned = append(orphaned, uid)
		}
	}
	return orphaned, nil
}

// A late Apple request can recreate a domain even after a quiet check and
// deletion. Recover only when the sound query stalled and the ledger proves
// that Mycelium retired an account whose domain now has no owner.
func (ledger *darwinRotationLedger) repairRetiredAudio(ctx context.Context) error {
	if len(ledger.Retired) == 0 {
		return nil
	}
	orphaned, err := ledger.orphanedDomains(ctx)
	if err != nil || len(orphaned) == 0 {
		return err
	}
	for attempt := 0; attempt < 3; attempt++ {
		probe, cancel := context.WithTimeout(ctx, 6*time.Second)
		probeErr := darwinDirectoryCommand(probe, "/usr/bin/osascript", "-e", "get volume settings").Run()
		timedOut := probe.Err() == context.DeadlineExceeded
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !timedOut {
			// These domains cannot host a valid account even when audio is
			// still responsive. Clear them before another request uses one.
			return errors.Join(probeErr, bootoutDarwinOrphans(ctx, orphaned))
		}
		if attempt == 2 {
			break
		}
		orphaned, err = ledger.orphanedDomains(ctx)
		if err != nil {
			return err
		}
		if len(orphaned) == 0 {
			break
		}
		const service = "system/com.apple.cmio.registerassistantservice"
		killErr := darwinDirectoryCommand(ctx, "/bin/launchctl", "kill", "SIGKILL", service).Run()
		if err := errors.Join(killErr, bootoutDarwinOrphans(ctx, orphaned)); err != nil {
			return fmt.Errorf("recover macOS audio after job retirement: %w", err)
		}
	}
	return errors.New("macOS audio still stalls after clearing retired job domains")
}

func bootoutDarwinOrphans(ctx context.Context, uids []uint32) error {
	var result error
	for _, uid := range uids {
		// Recheck after the audio probe. A directory administrator could
		// have assigned the UID while the probe was waiting.
		if _, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); errors.As(err, new(user.UnknownUserIdError)) &&
			verifyDarwinRetiredUID(uid) == nil {
			result = errors.Join(result, bootoutDarwinDomain(ctx, uid))
		}
	}
	return result
}

// PurgeDarwinRetiredAccounts removes locked retirement records when their
// worker leaves. It preserves the UID ledger for a later installation.
func PurgeDarwinRetiredAccounts(ctx context.Context) error {
	if _, err := os.Stat(darwinRotationLedgerPath); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return withDarwinRotation(ctx, func(ledger *darwinRotationLedger) error {
		roster, err := readDarwinRoster(darwinRoster)
		if err != nil {
			return err
		}
		if ledger.Pending != nil {
			if err := ledger.publishReplacement(ctx); err != nil {
				return err
			}
		}
		changed, err := ledger.pruneRetiredAccounts(ctx, roster, true)
		if !changed {
			return err
		}
		ledger.Sweep++
		return errors.Join(err, ledger.save(), writeDarwinRotationStatus(ledger.status()))
	})
}

func (*Runner) RemoveDarwinRetiredAccounts() error {
	if !darwinPlainJobs() {
		return nil
	}
	err := darwinJobHelperAction("purge-retired", 1<<30)
	if err != nil && strings.HasSuffix(err.Error(), "invalid Darwin job process action") &&
		readDarwinRetirementStatus(darwinRotationStatusPath).KeptAccounts == 0 {
		// Earlier helpers never create temporary retirement records.
		return nil
	}
	return err
}
