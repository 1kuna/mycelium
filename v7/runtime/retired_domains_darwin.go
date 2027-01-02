package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const darwinRetiredAccountLimit = 256

func darwinLockedRecords(ctx context.Context) (map[uint32]bool, error) {
	out, err := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-list", "/Users", "UniqueID").Output()
	if err != nil {
		return nil, fmt.Errorf("list macOS retirement records: %w", err)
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
	return present, nil
}

func (ledger *darwinRotationLedger) pruneRetiredAccounts(ctx context.Context, roster []uint32, limit int) (bool, error) {
	present, err := darwinLockedRecords(ctx)
	if err != nil {
		return false, err
	}
	candidates := ledger.retiredPruneCandidates(present, roster, limit)
	if len(candidates) == 0 {
		return false, nil
	}
	return true, pruneDarwinRecords(ctx, candidates, ledger.Sweep, pruneDarwinAccount)
}

func (ledger *darwinRotationLedger) retiredPruneCandidates(present map[uint32]bool, roster []uint32, limit int) []uint32 {
	var ordered []uint32
	for _, account := range ledger.Retired {
		uid := account.UID
		if present[uid] && !slices.Contains(roster, uid) &&
			(ledger.Pending == nil || (uid != ledger.Pending.UID && uid != ledger.Pending.Replacement)) {
			ordered = append(ordered, uid)
		}
	}
	return ordered[:max(0, len(ordered)-limit)]
}

// Every record gets its own budget. Rotate the start of bounded passes so
// even several stuck records cannot repeatedly consume the whole pass.
func pruneDarwinRecords(ctx context.Context, uids []uint32, sweep uint64, prune func(context.Context, uint32) error) error {
	var failures error
	start := int(sweep % uint64(len(uids)))
	for i := range uids {
		if ctx.Err() != nil {
			return errors.Join(failures, ctx.Err())
		}
		uid := uids[(start+i)%len(uids)]
		record, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := prune(record, uid)
		cancel()
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("prune retired macOS job UID %d: %w", uid, err))
		}
	}
	return failures
}

func pruneDarwinAccount(ctx context.Context, uid uint32) error {
	name, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil || name == "" {
		return err
	}
	id := strconv.FormatUint(uint64(uid), 10)
	if name != darwinRetiredName(id) {
		return errors.New("retired macOS UID belongs to another account")
	}
	if err := checkDarwinLocalJobRecord(ctx, id, name, darwinStagingGID); err != nil {
		return err
	}
	// Stop launchd services while their UID still resolves.
	if err := bootoutDarwinJob(ctx, uid); err != nil {
		return err
	}
	domains, err := darwinLaunchDomains(ctx)
	if err != nil {
		return err
	}
	if domains[uid] {
		return errors.New("retired macOS job domain is still in use")
	}
	if err := checkDarwinRetiredProcesses(uid); err != nil {
		return err
	}
	return darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-delete", "/Users/"+name).Run()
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

func (ledger *darwinRotationLedger) clearOrphanedDomains(ctx context.Context) (bool, error) {
	domains, err := darwinLaunchDomains(ctx)
	if err != nil {
		return false, err
	}
	var cleared []uint32
	var failures error
	for _, account := range ledger.Retired {
		uid := account.UID
		if !domains[uid] {
			continue
		}
		// Query the search path so a UID reassigned outside the local node
		// is also excluded. A failed query is not evidence of a missing user.
		out, err := darwinDirectoryCommand(ctx, "/usr/bin/dscacheutil", "-q", "user", "-a", "uid", strconv.FormatUint(uint64(uid), 10)).Output()
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		if len(out) != 0 {
			continue
		}
		if err = checkDarwinRetiredProcesses(uid); err == nil {
			err = bootoutDarwinDomain(ctx, uid)
		}
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		cleared = append(cleared, uid)
	}
	if len(cleared) == 0 || failures != nil {
		return false, failures
	}
	remaining, err := darwinLaunchDomains(ctx)
	if err != nil {
		return false, err
	}
	if slices.ContainsFunc(cleared, func(uid uint32) bool { return remaining[uid] }) {
		return false, errors.New("retired macOS job domain reappeared during audio recovery")
	}
	return true, nil
}

func (ledger *darwinRotationLedger) repairRetiredAudio(ctx context.Context) error {
	if len(ledger.Retired) == 0 {
		return nil
	}
	clear, cancel := context.WithTimeout(ctx, 5*time.Second)
	cleared, err := ledger.clearOrphanedDomains(clear)
	cancel()
	if err != nil || !cleared {
		return err
	}
	return probeDarwinAudio(ctx, 12*time.Second,
		func(probe context.Context) error {
			return darwinDirectoryCommand(probe, "/usr/bin/osascript", "-e", "get volume settings").Run()
		},
		func() error {
			const service = "system/com.apple.cmio.registerassistantservice"
			return darwinDirectoryCommand(ctx, "/bin/launchctl", "kill", "SIGKILL", service).Run()
		})
}

func probeDarwinAudio(ctx context.Context, timeout time.Duration, query func(context.Context) error, restart func() error) error {
	probe, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := query(probe)
	if err != nil && probe.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		return restart()
	}
	return err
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
		roster, err := readDarwinPurgeRoster(ledger.Pending != nil, func() error {
			return ledger.publishReplacement(ctx)
		}, func() ([]uint32, error) {
			return readDarwinRoster(darwinRoster)
		})
		if err != nil {
			return err
		}
		_, err = ledger.pruneRetiredAccounts(ctx, roster, 0)
		return err
	})
}

func readDarwinPurgeRoster(pending bool, publish func() error, read func() ([]uint32, error)) ([]uint32, error) {
	if pending {
		if err := publish(); err != nil {
			return nil, err
		}
	}
	return read()
}

func (*Runner) RemoveDarwinRetiredAccounts() error {
	if !darwinPlainJobs() {
		return nil
	}
	err := darwinJobHelperAction("purge-retired", 1<<30)
	if err != nil && strings.HasSuffix(err.Error(), "invalid Darwin job process action") {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		records, readErr := darwinLockedRecords(ctx)
		if readErr == nil && len(records) == 0 {
			return nil
		}
		return errors.Join(errors.New("refresh the macOS job helper before removing retained accounts"), readErr)
	}
	return err
}
