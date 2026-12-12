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

type darwinUnsafeJobGrant struct {
	path   string
	direct bool
}

func (err *darwinUnsafeJobGrant) Error() string {
	if err.direct {
		return "plain macOS job grant overlaps protected worker storage"
	}
	if err.path == "" {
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
			if errors.Is(err, os.ErrNotExist) {
				continue // a prospective attempt has no directory to grant yet
			}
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
					return &darwinUnsafeJobGrant{path: grant.path}
				}
			}
			if info.Mode().Perm()&0077 == 0 && info.Sys().(*syscall.Stat_t).Uid < 1<<30 && darwinACLCannotGrant(path, info) {
				continue protectedPaths
			}
		}
		return &darwinUnsafeJobGrant{}
	}
	return nil
}

func darwinCheckPlainJobGrants(hidden, direct, searchPaths []string) ([]darwinSearchGrant, error) {
	for _, path := range direct {
		for _, protected := range hidden {
			if darwinContains(path, protected) || darwinContains(protected, path) {
				return nil, &darwinUnsafeJobGrant{path: path, direct: true}
			}
		}
	}
	search, err := darwinSearchGrants(searchPaths)
	if err != nil {
		return nil, err
	}
	if err := darwinCheckSearchGrants(search, hidden); err != nil {
		return nil, err
	}
	return search, nil
}

// plainJobGrants calculates and validates the read and search grants before
// either the self-check or a launch can declare the layout safe.
func (h darwinHost) plainJobGrants(p *plan) ([]string, []darwinSearchGrant, error) {
	attemptRoot, exe := canonical(p.Dirs.Root), canonical(p.Exe)
	planFile := canonical(planPath(attemptRoot))
	paths := append(slices.Clone(p.Policy.InputPaths), exe)
	sharedPaths := []string{exe, planFile}
	for _, path := range p.Policy.Read {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			continue // optional toolchains and operator read roots
		}
		paths = append(paths, path)
		if !within(attemptRoot, path) {
			sharedPaths = append(sharedPaths, path)
		}
	}
	sharedDirect := slices.Clone(sharedPaths)
	for _, path := range p.Policy.ReadOnly {
		if !within(attemptRoot, path) {
			sharedDirect = append(sharedDirect, path)
		}
	}
	// The common cache ancestry belongs to the host. A deeper search
	// grant used solely by this input remains job-specific.
	sharedPaths = append(sharedPaths, canonicalAll(darwinInputGrantPaths(h.inputCache))...)
	readPaths := compact(paths)
	direct := append(slices.Concat(sharedDirect, p.Policy.Write, readPaths, p.Policy.ReadOnly), planFile)
	search, err := darwinCheckPlainJobGrants(p.Policy.Hide, direct, append(slices.Clone(readPaths), planFile))
	if err != nil {
		return nil, nil, classifyDarwinPlainJobGrant(err, sharedDirect, sharedPaths)
	}
	for _, path := range p.Policy.Write {
		if darwinContains(path, attemptRoot) {
			return nil, nil, errors.New("plain macOS job write grant overlaps the attempt's control files")
		}
	}
	return readPaths, search, nil
}

func (h darwinHost) prepJobDirectories(p *plan, pool *darwinJobPool) error {
	readPaths, search, err := h.plainJobGrants(p)
	if err != nil {
		return err
	}
	shared := "group:" + darwinJobGroup
	read := " allow read,execute,readattr,readextattr,readsecurity"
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
