package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

const darwinRetiredAccountLimit = 256

func (ledger *darwinRotationLedger) pruneRetiredAccounts(ctx context.Context, roster []uint32) (bool, error) {
	out, err := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-list", "/Users", "UniqueID").Output()
	if err != nil {
		return false, fmt.Errorf("list macOS retirement records: %w", err)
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
	candidates := ledger.retiredPruneCandidates(present, roster)
	if len(candidates) == 0 {
		return false, nil
	}
	return true, pruneDarwinRecords(ctx, candidates, ledger.Sweep, pruneDarwinAccount)
}

func (ledger *darwinRotationLedger) retiredPruneCandidates(present map[uint32]bool, roster []uint32) []uint32 {
	var ordered []uint32
	for _, account := range ledger.Retired {
		uid := account.UID
		if present[uid] && !slices.Contains(roster, uid) &&
			(ledger.Pending == nil || (uid != ledger.Pending.UID && uid != ledger.Pending.Replacement)) {
			ordered = append(ordered, uid)
		}
	}
	return ordered[:max(0, len(ordered)-darwinRetiredAccountLimit)]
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
	id := strconv.FormatUint(uint64(uid), 10)
	name := darwinRetiredName(id)
	if err := checkDarwinLocalJobRecord(ctx, id, name, darwinStagingGID); err != nil {
		return err
	}
	// Bootout can instantiate a missing domain while resolving its target.
	present, err := darwinRetiredDomainPresent(ctx, id)
	if err != nil {
		return err
	}
	if present {
		if err := bootoutDarwinResolvedUID(ctx, uid, name); err != nil {
			return err
		}
		if present, err := darwinRetiredDomainPresent(ctx, id); err != nil || present {
			return errors.Join(errors.New("retired macOS job domain still in use or its exit could not be confirmed"), err)
		}
	}
	if err := checkDarwinRetiredProcesses(uid); err != nil {
		return err
	}
	if err := darwinDirectoryCommand(ctx, "/usr/bin/dscl", "/Local/Default", "-delete", "/Users/"+name).Run(); err != nil {
		return err
	}
	if remaining, err := lookupDarwinLocalUID(ctx, uid); err != nil || remaining != "" {
		return errors.Join(errors.New("could not confirm retired macOS account deletion"), err)
	}
	return nil
}

// Stop services while the expected account still resolves on the search path.
func bootoutDarwinResolvedUID(ctx context.Context, uid uint32, name string) error {
	if resolved, err := lookupDarwinDirectoryUID(ctx, "/Search", uid); err != nil || resolved != name {
		return errors.Join(errors.New("search path does not uniquely resolve the expected macOS account"), err)
	}
	return bootoutDarwinJob(ctx, uid)
}

// Printing an individual target can activate it. Read the system's list instead.
func darwinRetiredDomainPresent(ctx context.Context, id string) (bool, error) {
	out, err := darwinDirectoryCommand(ctx, "/bin/launchctl", "print", "system").Output()
	if err != nil {
		return false, err
	}
	_, subdomains, ok := strings.Cut(string(out), "subdomains = {\n")
	if ok {
		for raw := range strings.SplitSeq(subdomains, "\n") {
			switch strings.TrimSpace(raw) {
			case "user/" + id, "gui/" + id:
				return false, errors.New("retired macOS job domain is still in use")
			case "}":
				return false, nil
			}
		}
	}
	return false, errors.New("launchctl did not list macOS subdomains")
}
