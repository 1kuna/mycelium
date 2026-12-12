package runtime

import (
	"context"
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
)

const (
	darwinJobGroup  = "_mycelium_jobs"
	darwinRootDir   = "/Library/Application Support/Mycelium"
	darwinJobHelper = darwinRootDir + "/job-helper"
	sudoPath        = "/usr/bin/sudo"
)

// darwinPlainJobs is enabled by the host administrator for a dedicated
// worker. An installed runner can adopt either kind of existing plan.
func darwinPlainJobs() bool {
	dir, err := os.Lstat(darwinRootDir)
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&022 != 0 || dir.Sys().(*syscall.Stat_t).Uid != 0 {
		return false
	}
	info, err := os.Lstat(darwinJobHelper)
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm()&022 == 0 &&
		info.Mode().Perm()&0111 != 0 && info.Sys().(*syscall.Stat_t).Uid == 0
}

func darwinSudo(user string, argv ...string) *exec.Cmd {
	return darwinSudoContext(context.Background(), user, argv...)
}

func darwinSudoContext(ctx context.Context, user string, argv ...string) *exec.Cmd {
	args := []string{"-n", "-k"}
	if user != "" {
		args = append(args, "-u", user)
	}
	args = append(args, "--")
	cmd := exec.CommandContext(ctx, sudoPath, append(args, argv...)...)
	cmd.Env = []string{}
	cmd.Dir = "/"
	return cmd
}

func darwinJobAccount(uid uint32) (*user.User, error) {
	id := strconv.FormatUint(uint64(uid), 10)
	u, err := user.LookupId(id)
	if err != nil {
		return nil, err
	}
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return nil, err
	}
	if uid < 1<<30 || uid >= 1<<31 || !strings.HasPrefix(u.Username, "_myce_job_") || u.Uid != id || u.Gid != group.Gid || u.HomeDir != "/var/empty" {
		return nil, errors.New("plain macOS job UID is not a managed standard account")
	}
	return u, nil
}

func darwinACL(path, entry string, recursive bool) error {
	return darwinChmodACL(path, recursive, "+a", entry)
}

func darwinChmodACL(path string, recursive bool, change ...string) error {
	return darwinChmodACLContext(context.Background(), path, recursive, change...)
}

func darwinChmodACLContext(ctx context.Context, path string, recursive bool, change ...string) error {
	cmd := exec.CommandContext(ctx, "/bin/chmod", append(change, path)...)
	if recursive {
		// chmod -R -P visits symlinks without walking into them, but still
		// changes their targets. Skip the links before invoking chmod so a
		// writable work tree cannot grant access to the read-only cache.
		args := []string{"-P", path, "!", "-type", "l", "-exec", "/bin/chmod"}
		args = append(args, change...)
		cmd = exec.CommandContext(ctx, "/usr/bin/find", append(args, "{}", "+")...)
	}
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("configure plain macOS job ACL for %s: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func darwinDirectoryACL(path, entry string) error {
	// Put the directory-only rights in a separate ACE so chmod does not
	// combine them with the worker ACE that files inherit.
	cmd := exec.Command("/usr/bin/find", "-P", path, "-type", "d", "-exec", "/bin/chmod", "+a#", "0", entry, "{}", "+")
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("configure plain macOS directory ACL for %s: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// Darwin volumes may resolve differently spelled paths to the same inode.
// Check ancestry on disk as well as paths that do not exist yet.
func darwinContains(root, path string) bool {
	if within(root, path) {
		return true
	}
	target, err := os.Stat(root)
	if err != nil {
		return false
	}
	for dir := path; ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(dir); err == nil && os.SameFile(target, info) {
			return true
		}
		if dir == filepath.Dir(dir) {
			return false
		}
	}
}

type darwinSearchGrant struct {
	path string
	info os.FileInfo
}

type darwinUnsafeSearchGrant struct {
	parent, protected string
}

func (err *darwinUnsafeSearchGrant) Error() string {
	if err.parent == "" {
		return "plain macOS job lacks a private barrier for protected worker storage"
	}
	return "plain macOS job search grant could expose protected worker storage"
}

func darwinSearchGrants(paths []string) ([]darwinSearchGrant, error) {
	seen := map[string]bool{}
	var grants []darwinSearchGrant
	for _, path := range paths {
		for parent := filepath.Dir(path); parent != "/" && !seen[parent]; parent = filepath.Dir(parent) {
			seen[parent] = true
			info, err := os.Stat(parent)
			if err != nil {
				return nil, err
			}
			if info.Mode().Perm()&01 == 0 {
				grants = append(grants, darwinSearchGrant{path: parent, info: info})
			}
		}
	}
	return grants, nil
}

// Every protected path needs a private node even when its ancestors require
// no new search grants. An ACL on that node may deny additional rights.
func darwinCheckSearchGrants(grants []darwinSearchGrant, hidden []string) error {
protectedPaths:
	for _, protected := range hidden {
		for path := protected; path != "/"; path = filepath.Dir(path) {
			info, err := os.Stat(path)
			if errors.Is(err, os.ErrNotExist) {
				continue protectedPaths // no credential at the configured path
			}
			if err != nil {
				return err
			}
			for _, grant := range grants {
				if os.SameFile(grant.info, info) {
					return &darwinUnsafeSearchGrant{parent: grant.path, protected: protected}
				}
			}
			if info.Mode().Perm()&0077 == 0 && info.Sys().(*syscall.Stat_t).Uid < 1<<30 && darwinACLCannotGrant(path, info) {
				continue protectedPaths
			}
		}
		return &darwinUnsafeSearchGrant{protected: protected}
	}
	return nil
}

func darwinCheckJobGrants(p *plan, read []string) error {
	for _, path := range append(slices.Concat(p.Policy.Write, read, p.Policy.ReadOnly), canonical(planPath(p.Dirs.Root))) {
		for _, hidden := range p.Policy.Hide {
			if darwinContains(path, hidden) || darwinContains(hidden, path) {
				return errors.New("plain macOS job grant overlaps protected worker storage")
			}
		}
	}
	for _, dir := range p.Policy.Write {
		if darwinContains(dir, canonical(p.Dirs.Root)) {
			return errors.New("plain macOS job write grant overlaps the attempt's control files")
		}
	}
	return nil
}

func (h darwinHost) prepJobDirectories(p *plan, pool *darwinJobPool) error {
	shared := "group:" + darwinJobGroup
	read := " allow read,execute,readattr,readextattr,readsecurity"
	paths := append(slices.Clone(p.Policy.InputPaths), canonical(p.Exe))
	for _, path := range p.Policy.Read {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			continue // optional toolchains and operator read roots
		}
		paths = append(paths, path)
	}
	readPaths := compact(paths)
	if err := darwinCheckJobGrants(p, readPaths); err != nil {
		return err
	}
	search, err := darwinSearchGrants(append(slices.Clone(readPaths), canonical(planPath(p.Dirs.Root))))
	if err != nil {
		return err
	}
	if err := darwinCheckSearchGrants(search, p.Policy.Hide); err != nil {
		var unsafe *darwinUnsafeSearchGrant
		if !errors.As(err, &unsafe) {
			return err
		}
		code := contract.CauseDarwinJobSearchGrant
		// Every launch needs the supervisor and the path to the attempt.
		// An input-specific grant only rules out this job's route.
		if unsafe.parent == "" || darwinContains(unsafe.parent, filepath.Dir(canonical(p.Dirs.Root))) ||
			darwinContains(unsafe.parent, filepath.Dir(canonical(p.Exe))) {
			code = contract.CauseDarwinPlainJobIsolation
		}
		cause := contract.Cause{
			Operation: "launch", Class: "host", Code: code, Reason: unsafe.Error(),
		}
		if h.preflight != nil {
			h.preflight.refused(&cause, unsafe)
		}
		return &contract.CauseError{Cause: cause, Err: unsafe}
	}
	if err := pool.acquire(p); err != nil {
		return err
	}
	// Reclaiming an interrupted lease for this root can clear the temp
	// directory Start prepared before the account was selected.
	if err := os.MkdirAll(p.Dirs.Tmp, 0700); err != nil {
		return err
	}

	job := "user:" + p.Policy.JobUser
	edit := "read,write,append,execute,readattr,writeattr,readextattr,writeextattr,readsecurity"
	write := edit + ",delete,delete_child"
	service, err := user.LookupId(strconv.Itoa(os.Getuid()))
	if err != nil {
		return err
	}
	worker := "user:" + service.Username + " allow "
	workerRead := worker + "read,readattr,readextattr,readsecurity,file_inherit,directory_inherit"
	workerDirectory := worker + "search,delete_child,directory_inherit"
	grantWritableTree := func(path string) error {
		// The slot needs access to worker-owned staged nodes. Its own
		// files use POSIX owner bits, including after chmod removes write.
		if err := darwinChmodACL(path, true, "+a#", "0", job+" allow "+write); err != nil {
			return err
		}
		if err := darwinACL(path, workerRead, true); err != nil {
			return err
		}
		return darwinDirectoryACL(path, workerDirectory)
	}
	root := canonical(p.Dirs.Root)
	// The recycled UID only gains search through this worker-owned gate.
	// Do not rely on an inherited ACL or a preexisting mode at this path.
	if err := darwinFenceAttempt(root); err != nil {
		return err
	}
	if err := darwinACL(root, job+" allow search", false); err != nil {
		return err
	}
	for _, path := range p.Policy.ReadOnly {
		if within(root, path) {
			if err := darwinChmodACL(path, true, "+a#", "0", darwinCacheDeny); err != nil {
				return err
			}
		}
	}
	scratch := canonical(p.Dirs.Scratch)
	privateInputs := filepath.Join(scratch, "inputs")
	hasPrivateInputs := slices.ContainsFunc(p.Policy.InputPaths, func(path string) bool {
		return within(privateInputs, path)
	})
	for _, dir := range p.Policy.Write {
		if dir == scratch && hasPrivateInputs {
			// The stager puts ephemeral inputs under scratch. A deny on
			// the inputs directory takes precedence over delete_child on
			// scratch, which the slot needs to remove its own files there.
			entries, err := os.ReadDir(dir)
			if err != nil {
				return err
			}
			if err := darwinACL(privateInputs, job+" deny delete", false); err != nil {
				return err
			}
			if err := darwinACL(dir, job+" allow "+edit+",delete_child", false); err != nil {
				return err
			}
			if err := darwinACL(dir, workerRead, false); err != nil {
				return err
			}
			if err := darwinChmodACL(dir, false, "+a#", "0", workerDirectory); err != nil {
				return err
			}
			for _, entry := range entries {
				if entry.Name() == "inputs" || entry.Type()&os.ModeSymlink != 0 {
					continue
				}
				if err := grantWritableTree(filepath.Join(dir, entry.Name())); err != nil {
					return err
				}
			}
		} else if err := grantWritableTree(dir); err != nil {
			return err
		}
	}
	for _, path := range readPaths {
		if h.publishedCacheRead(path) {
			continue // the cache grants reads when it publishes the environment
		}
		principal := shared
		if within(root, path) {
			principal = job
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
			continue // system-managed toolchain paths keep their installed permissions
		}
		if err := darwinACL(path, principal+read, info.IsDir()); err != nil {
			return err
		}
	}
	for _, grant := range search {
		if grant.path == root {
			continue // the per-attempt gate was installed above
		}
		principal := shared
		if within(root, grant.path) {
			principal = job
		}
		if err := darwinACL(grant.path, principal+" allow search", false); err != nil {
			return err
		}
	}
	return nil
}

func darwinAdjustJobEnvironment(p *plan, home string) {
	for i := range p.Members {
		env := p.Members[i].Env
		hasHome := false
		for j := range env {
			if strings.HasPrefix(env[j], "HOME=") {
				hasHome = true
				if env[j] == "HOME="+home {
					env[j] = "HOME=" + p.Dirs.Tmp
				}
			}
			if env[j] == "MYCE_PROGRESS_FILE="+filepath.Join(p.Dirs.Root, "progress.json") {
				env[j] = "MYCE_PROGRESS_FILE=" + filepath.Join(p.Dirs.Tmp, "progress.json")
			}
		}
		if !hasHome {
			p.Members[i].Env = append(env, "HOME="+p.Dirs.Tmp)
		}
	}
}

func grantLaunchPlan(p *plan) error {
	read := "user:" + p.Policy.JobUser + " allow read,readattr,readextattr,readsecurity"
	return darwinACL(planPath(p.Dirs.Root), read, false)
}

func checkDarwinJobIdentity(p *plan) error {
	uid := uint32(os.Getuid())
	if uid < 1<<30 || p.Policy.JobUID != uid || uint32(os.Geteuid()) != uid {
		return errors.New("plain macOS launcher is outside its job identity")
	}
	sudo := exec.Command(sudoPath, "-n", "-k", "-l")
	sudo.Env = []string{}
	if sudo.Run() == nil {
		return errors.New("plain macOS job identity has sudo access")
	}
	for _, path := range p.Policy.Hide {
		switch err := unix.Access(path, unix.R_OK); err {
		case syscall.EACCES, syscall.EPERM, syscall.ENOENT:
		case nil:
			return errors.New("plain macOS job identity can read protected worker storage")
		default:
			return fmt.Errorf("cannot check plain macOS credential access: %w", err)
		}
	}
	return nil
}
