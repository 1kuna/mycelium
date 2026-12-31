package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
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
	"mycelium/v7/procenv"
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

func darwinACL(ctx context.Context, path, entry string, recursive bool) error {
	return darwinChmodACLContext(ctx, path, recursive, "+a", entry)
}

func darwinACLCommand(ctx context.Context, path string, recursive bool, change ...string) *exec.Cmd {
	if recursive {
		// chmod -R -P visits symlinks without walking into them, but still
		// changes their targets. Skip the links before invoking chmod so a
		// writable work tree cannot grant access to the read-only cache.
		args := []string{"-P", path, "!", "-type", "l", "-exec", "/bin/chmod"}
		args = append(args, change...)
		return procenv.CommandContext(ctx, "/usr/bin/find", append(args, "{}", "+")...)
	}
	return procenv.CommandContext(ctx, "/bin/chmod", append(change, path)...)
}

func darwinChmodACLContext(ctx context.Context, path string, recursive bool, change ...string) error {
	cmd := darwinACLCommand(ctx, path, recursive, change...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("configure plain macOS job ACL for %s: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// An interrupted launch can leave grants behind. Keep the additive path
// whenever replacing an ACL could remove an existing entry.
func darwinFreshClone(ctx context.Context, scratch, view string) bool {
	if view != filepath.Join(scratch, "environment-views", "main") && view != filepath.Join(scratch, "environment-view") {
		return false
	}
	if info, err := os.Lstat(view); err != nil || !info.IsDir() || canonical(view) != view {
		return false
	}
	cmd := procenv.CommandContext(ctx, "/usr/bin/find", "-P", view, "!", "-type", "l", "-acl", "-print", "-quit")
	cmd.Env = []string{}
	out, err := cmd.Output()
	return err == nil && len(out) == 0
}

// A fresh clone has no source ACLs. Set the final grants together, before
// the account runs, without following links to the shared image.
func darwinCloneACL(ctx context.Context, root, job, workerRead, workerDirectory string) error {
	type batch struct {
		acl   string
		paths []string
		size  int
	}
	files := batch{acl: strings.TrimSuffix(workerRead, ",file_inherit,directory_inherit") + "\n" + job + "\n"}
	dirs := batch{acl: workerDirectory + "\n" + workerRead + "\n" + job + "\n"}
	flush := func(b *batch) error {
		if len(b.paths) == 0 {
			return nil
		}
		cmd := procenv.CommandContext(ctx, "/bin/chmod", append([]string{"-E"}, b.paths...)...)
		cmd.Stdin = strings.NewReader(b.acl)
		cmd.Env = []string{}
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("set private environment ACL under %s: %w: %s", root, err, strings.TrimSpace(string(out)))
		}
		b.paths, b.size = b.paths[:0], 0
		return nil
	}
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return nil
		}
		b := &files
		if entry.IsDir() {
			b = &dirs
		}
		// Leave room under macOS ARG_MAX for pointers and the command.
		if b.size+len(path)+16 > 128<<10 {
			if err := flush(b); err != nil {
				return err
			}
		}
		b.paths = append(b.paths, path)
		b.size += len(path) + 16
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(&files); err != nil {
		return err
	}
	return flush(&dirs)
}

func darwinDirectoryACL(ctx context.Context, path, entry string) error {
	// Put the directory-only rights in a separate ACE so chmod does not
	// combine them with the worker ACE that files inherit.
	cmd := procenv.CommandContext(ctx, "/usr/bin/find", "-P", path, "-type", "d", "-exec", "/bin/chmod", "+a#", "0", entry, "{}", "+")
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

// Search permission can expose a sibling whose own mode allows access.
// Before changing any ACL, require a private node below the nearest parent
// we would open. The node's mode and ACL must both prevent access.
func darwinCheckSearchGrants(grants []darwinSearchGrant, hidden []string) error {
	for _, protected := range hidden {
		if !slices.ContainsFunc(grants, func(g darwinSearchGrant) bool { return darwinContains(g.path, protected) }) {
			continue
		}
		for path := protected; path != "/"; path = filepath.Dir(path) {
			info, err := os.Stat(path)
			if errors.Is(err, os.ErrNotExist) {
				break // no credential at the configured path
			}
			if err != nil {
				return err
			}
			if i := slices.IndexFunc(grants, func(g darwinSearchGrant) bool { return os.SameFile(g.info, info) }); i >= 0 {
				return darwinJobLayoutRefusal(fmt.Sprintf("plain macOS job search grant could expose protected worker storage %q through %q. Make the protected path owner-only and remove ACLs that grant access, or move it to a private directory", protected, grants[i].path))
			}
			if info.Mode().Perm()&0077 == 0 && info.Sys().(*syscall.Stat_t).Uid < 1<<30 && darwinACLCannotGrant(path, info) {
				break
			}
		}
	}
	return nil
}

func darwinCheckJobGrants(p *plan, read []string) error {
	for _, path := range append(slices.Concat(p.Policy.Write, read, p.Policy.ReadOnly), canonical(planPath(p.Dirs.Root))) {
		for _, hidden := range p.Policy.Hide {
			if darwinContains(path, hidden) || darwinContains(hidden, path) {
				return darwinJobLayoutRefusal(fmt.Sprintf("plain macOS job grant %q overlaps protected worker storage %q. Move one of the paths so they no longer overlap", path, hidden))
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

func darwinJobLayoutRefusal(reason string) error {
	return fmt.Errorf("%s: %w", reason, &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "host", Code: contract.CauseDarwinPlainJobIsolation, Reason: reason,
	}})
}

func (h darwinHost) prepJobDirectories(p *plan, pool *darwinJobPool) error {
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
	if err := h.protectWorkerFiles(); err != nil {
		return err
	}
	if err := darwinCheckSearchGrants(search, p.Policy.Hide); err != nil {
		return err
	}
	if err := pool.acquire(p); err != nil {
		return err
	}
	// Reclaiming an interrupted lease for this root can clear the temp
	// directory Start prepared before the account was selected.
	if err := os.MkdirAll(p.Dirs.Tmp, 0700); err != nil {
		return err
	}

	ctx := procenv.WithBackground(context.Background(), p.Background)
	shared := "group:" + darwinJobGroup
	read := " allow read,execute,readattr,readextattr,readsecurity"
	job := "user:" + p.Policy.JobUser
	edit := "read,write,append,execute,readattr,writeattr,readextattr,writeextattr,readsecurity"
	write := edit + ",delete,delete_child"
	service, err := user.LookupId(strconv.Itoa(os.Getuid()))
	if err != nil {
		return err
	}
	worker := "user:" + service.Username + " allow "
	workerRead := worker + "read,readattr,readextattr,readsecurity,file_inherit,directory_inherit"
	// Moving a folder the job owns also needs add_subdirectory on it.
	workerDirectory := worker + "search,delete_child,add_subdirectory,directory_inherit"
	grantWritableTree := func(path string) error {
		// The slot needs access to worker-owned staged nodes. Its own
		// files use POSIX owner bits, including after chmod removes write.
		if err := darwinChmodACLContext(ctx, path, true, "+a#", "0", job+" allow "+write); err != nil {
			return err
		}
		if err := darwinACL(ctx, path, workerRead, true); err != nil {
			return err
		}
		return darwinDirectoryACL(ctx, path, workerDirectory)
	}
	root := canonical(p.Dirs.Root)
	// An earlier launch of this attempt gave the work folder to its account.
	info, err := os.Stat(p.Dirs.Work)
	if err != nil {
		return err
	}
	if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
		if err := darwinOwnWork(ctx, p, ""); err != nil {
			return err
		}
	}
	// The recycled UID only gains search through this worker-owned gate.
	// Do not rely on an inherited ACL or a preexisting mode at this path.
	if err := darwinFenceAttempt(ctx, root); err != nil {
		return err
	}
	if err := darwinACL(ctx, root, job+" allow search", false); err != nil {
		return err
	}
	for _, path := range p.Policy.ReadOnly {
		if within(root, path) {
			if err := darwinChmodACLContext(ctx, path, true, "+a#", "0", darwinCacheDeny); err != nil {
				return err
			}
		}
	}
	scratch := canonical(p.Dirs.Scratch)
	privateInputs := filepath.Join(scratch, "inputs")
	hasPrivateInputs := slices.ContainsFunc(p.Policy.InputPaths, func(path string) bool {
		return within(privateInputs, path)
	})
	// Only consider the two standard view locations among this launch's
	// actual read roots. All other trees retain their existing ACLs.
	view := ""
	for _, path := range readPaths {
		if darwinFreshClone(ctx, scratch, path) {
			view = path
			break
		}
	}
	var grant func(string) error
	grant = func(dir string) error {
		if view != "" && dir == view {
			if err := darwinCloneACL(ctx, dir, job+" allow "+write, workerRead, workerDirectory); err != nil {
				return err
			}
			log.Printf("worker: %s attempt %d applied batched environment permissions", p.Ref.Job, p.Ref.Attempt)
			return nil
		}
		protectInputs := dir == scratch && hasPrivateInputs
		if !protectInputs && (view == "" || !within(dir, view)) {
			return grantWritableTree(dir)
		}
		// Grant only this directory, then handle its children separately.
		// The job may remove its own files but not the input directory.
		if protectInputs {
			if err := darwinACL(ctx, privateInputs, job+" deny delete", false); err != nil {
				return err
			}
			if err := darwinACL(ctx, dir, job+" allow "+edit+",delete_child", false); err != nil {
				return err
			}
		} else if err := darwinChmodACLContext(ctx, dir, false, "+a#", "0", job+" allow "+write); err != nil {
			return err
		}
		if err := darwinACL(ctx, dir, workerRead, false); err != nil {
			return err
		}
		if err := darwinChmodACLContext(ctx, dir, false, "+a#", "0", workerDirectory); err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if (protectInputs && entry.Name() == "inputs") || entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			if err := grant(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	for _, dir := range p.Policy.Write {
		if err := grant(dir); err != nil {
			return err
		}
	}
	for _, path := range readPaths {
		if view != "" && path == view {
			continue // already included in the job grant
		}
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
		if err := darwinACL(ctx, path, principal+read, info.IsDir()); err != nil {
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
		if err := darwinACL(ctx, grant.path, principal+" allow search", false); err != nil {
			return err
		}
	}
	return darwinOwnWork(ctx, p, p.Policy.JobUser)
}

// darwinOwnWork gives account the work folder, or takes it back for the worker
// when account is empty. An ACL lets a job write staged files, but only their
// owner can change modes or times, and git refuses a repository that belongs
// to someone else. Only root can change an owner, so the account clones the
// folder and the clone takes its place.
func darwinOwnWork(ctx context.Context, p *plan, account string) error {
	clone := filepath.Join(p.Dirs.Tmp, ".myce-work")
	argv := []string{"/bin/cp", "-cRp", p.Dirs.Work, clone}
	cmd := procenv.CommandContext(ctx, argv[0], argv[1:]...)
	if account != "" {
		cmd = darwinSudoContext(ctx, account, argv...)
	}
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("hand over the macOS job work folder: %w: %s", err, strings.TrimSpace(string(out)))
	}
	if err := unix.RenamexNp(clone, p.Dirs.Work, unix.RENAME_SWAP); err != nil {
		return fmt.Errorf("hand over the macOS job work folder: %w", err)
	}
	return os.RemoveAll(clone)
}

// Job accounts have the locked /var/empty home in Directory Service. System
// frameworks resolve the user's home through CoreFoundation, which ignores
// HOME, so per-user caches such as compiled ML models could not be created.
// CFFIXED_USER_HOME points CoreFoundation at the job's own home as well.
func darwinAdjustJobEnvironment(p *plan, home string) {
	for i := range p.Members {
		env := p.Members[i].Env
		jobHome, hasHome, fixed := p.Dirs.Tmp, false, false
		for j := range env {
			if value, ok := strings.CutPrefix(env[j], "HOME="); ok {
				hasHome = true
				if value == home {
					env[j] = "HOME=" + p.Dirs.Tmp
				} else {
					jobHome = value
				}
			}
			fixed = fixed || strings.HasPrefix(env[j], "CFFIXED_USER_HOME=")
			if env[j] == "MYCE_PROGRESS_FILE="+filepath.Join(p.Dirs.Root, "progress.json") {
				env[j] = "MYCE_PROGRESS_FILE=" + filepath.Join(p.Dirs.Tmp, "progress.json")
			}
		}
		if !hasHome {
			env = append(env, "HOME="+jobHome)
		}
		if !fixed {
			env = append(env, "CFFIXED_USER_HOME="+jobHome)
		}
		p.Members[i].Env = env
	}
}

func grantLaunchPlan(p *plan) error {
	read := "user:" + p.Policy.JobUser + " allow read,readattr,readextattr,readsecurity"
	ctx := procenv.WithBackground(context.Background(), p.Background)
	return darwinACL(ctx, planPath(p.Dirs.Root), read, false)
}

func prepareDarwinJobLaunch(p *plan, before *time.Duration) error {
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
			return fmt.Errorf("plain macOS job identity can read protected worker storage %q. Remove its read permission", path)
		default:
			return fmt.Errorf("cannot check plain macOS credential access at %q: %w", path, err)
		}
	}
	seedDarwinGoCache(p)
	// Use the supervisor's existing start fence for the launchd call and
	// any wait for the old service to exit.
	ctx := context.Background()
	if before != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *before-contract.SinceBoot(contract.SystemClock{}))
		defer cancel()
	}
	if err := installDarwinSimulatorTools(p, func(dir string) error {
		return runDarwinSimulatorHome(ctx, dir, simulatorHome)
	}); err != nil {
		return darwinServiceHomeError{err}
	}
	return nil
}

// Clone as the job account so it owns its writes. Never update the
// environment from a job, even when the job exits successfully.
func seedDarwinGoCache(p *plan) {
	if p.Production || p.PrivateData || len(p.Members) == 0 {
		return
	}
	main := &p.Members[len(p.Members)-1]
	var dir string
	for _, s := range main.Env {
		if strings.HasPrefix(s, "GOCACHE=") || strings.HasPrefix(s, "GOCACHEPROG=") {
			return
		}
		if v, ok := strings.CutPrefix(s, contract.EnvEnvironmentDir+"="); ok {
			dir = v
		}
	}
	if !filepath.IsAbs(dir) || p.Dirs.Tmp == "" || !slices.Contains(main.Env, "GOFLAGS=-trimpath -count=1") {
		return
	}
	seed := filepath.Join(dir, localfs.GoCacheSeed)
	info, err := os.Lstat(seed + ".sum")
	if err != nil || !info.Mode().IsRegular() || info.Size() != 47 { // h1: and a base64 SHA-256
		return
	}
	sum, err := os.ReadFile(seed + ".sum")
	if err != nil || len(sum) == 0 {
		return
	}
	root, err := os.MkdirTemp(p.Dirs.Tmp, "go-")
	if err != nil {
		return
	}
	cache := filepath.Join(root, "build")
	if localfs.Clone(seed, cache) != nil || localfs.GoCacheSum(cache) != string(sum) {
		os.RemoveAll(root)
		return
	}
	main.Env = append(main.Env, "GOCACHE="+cache)
	p.goCacheSeeded = true
}
