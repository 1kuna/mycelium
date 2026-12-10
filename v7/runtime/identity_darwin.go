package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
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
	args := []string{"-n", "-k"}
	if user != "" {
		args = append(args, "-u", user)
	}
	args = append(args, "--")
	cmd := exec.Command(sudoPath, append(args, argv...)...)
	cmd.Env = []string{}
	cmd.Dir = "/"
	return cmd
}

// A unique real UID makes membership independent of parent, process group
// and session. No other attempt gets this identity.
func newDarwinJobIdentity(p *plan) error {
	out, err := darwinSudo("", darwinJobHelper, childArg, "darwin-job-processes", "create").Output()
	if err != nil {
		if reason := strings.TrimSpace(string(out)); reason != "" {
			return fmt.Errorf("allocate plain macOS job identity: %w: %s", err, reason)
		}
		return fmt.Errorf("allocate plain macOS job identity: %w", err)
	}
	var identity darwinIdentity
	if err := json.Unmarshal(out, &identity); err != nil {
		return err
	}
	p.Policy.JobUser, p.Policy.JobUID = identity.Name, identity.UID
	return nil
}

type darwinIdentity struct {
	Name string
	UID  uint32
}

func createDarwinJobIdentity() error {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return fmt.Errorf("plain macOS jobs require the %s group: %w", darwinJobGroup, err)
	}
	var suffix [10]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return err
	}
	name := "_myce_job_" + hex.EncodeToString(suffix[:])
	// Use directory-service import's collision check, even if an unrelated
	// account is added concurrently. Stay clear of the usual local UID range.
	id, err := rand.Int(rand.Reader, big.NewInt(1<<30))
	if err != nil {
		return err
	}
	uid := uint32(id.Int64()) + 1<<30
	f, err := os.CreateTemp("/private/var/tmp", "myce-job-account-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	const format = "0x0A 0x5C 0x3A 0x2C dsRecTypeStandard:Users 8 dsAttrTypeStandard:RecordName dsAttrTypeStandard:Password dsAttrTypeStandard:UniqueID dsAttrTypeStandard:PrimaryGroupID dsAttrTypeStandard:RealName dsAttrTypeStandard:NFSHomeDirectory dsAttrTypeStandard:UserShell dsAttrTypeNative:IsHidden"
	_, writeErr := fmt.Fprintf(f, "%s\n%s:*:%d:%s:%s:/var/empty:/usr/bin/false:1\n", format, name, uid, group.Gid, name)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	cmd := exec.Command("/usr/bin/dsimport", f.Name(), "/Local/Default", "I")
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("create plain macOS job identity: %w", err)
	}
	u, err := user.Lookup(name)
	if err != nil {
		return fmt.Errorf("look up imported plain macOS job identity: %w", err)
	}
	if u.Uid != strconv.FormatUint(uint64(uid), 10) || u.Gid != group.Gid {
		return errors.New("imported plain macOS job identity has a different UID or group")
	}
	return json.NewEncoder(os.Stdout).Encode(darwinIdentity{Name: name, UID: uid})
}

func removeDarwinJobIdentity(uid uint32) error {
	u, err := darwinJobAccount(uid)
	var missing user.UnknownUserIdError
	if errors.As(err, &missing) {
		return nil
	}
	if err != nil {
		return err
	}
	pids, pending, err := darwinJobMembers(uid)
	if err != nil || pending || len(pids) != 0 {
		return errors.New("plain macOS job identity still has processes")
	}
	cmd := exec.Command("/usr/bin/dscl", ".", "-delete", "/Users/"+u.Username)
	cmd.Env = []string{}
	return cmd.Run()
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
	if uid < 1<<30 || uid >= 1<<31 || !strings.HasPrefix(u.Username, "_myce_job_") || u.Uid != id || u.Gid != group.Gid {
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
	args := append(change, path)
	if recursive {
		args = append([]string{"-R", "-P"}, args...)
	}
	cmd := exec.CommandContext(ctx, "/bin/chmod", args...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("configure plain macOS job ACL for %s: %w: %s", path, err, strings.TrimSpace(string(out)))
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
// we would open. A mode alone doesn't tell us whether an existing ACL grants
// access. ls -e lists ACL metadata without opening the file's data.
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
			if slices.ContainsFunc(grants, func(g darwinSearchGrant) bool { return os.SameFile(g.info, info) }) {
				return errors.New("plain macOS job search grant could expose protected worker storage")
			}
			if info.Mode().Perm()&0077 == 0 && info.Sys().(*syscall.Stat_t).Uid < 1<<30 {
				cmd := exec.Command("/bin/ls", "-dblne", path)
				cmd.Env = []string{}
				out, err := cmd.Output()
				if err != nil {
					return fmt.Errorf("check macOS credential ACL metadata: %w", err)
				}
				if strings.Count(string(out), "\n") == 1 {
					break // ls prints each ACL entry on its own line
				}
			}
		}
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

func darwinPrepJobDirectories(p *plan, cacheRoot string) error {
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
		return err
	}
	if err := newDarwinJobIdentity(p); err != nil {
		return err
	}

	job := "user:" + p.Policy.JobUser
	inherit := ",file_inherit,directory_inherit"
	edit := "read,write,append,execute,readattr,writeattr,readextattr,writeextattr,readsecurity"
	write := edit + ",delete,delete_child"
	service, err := user.LookupId(strconv.Itoa(os.Getuid()))
	if err != nil {
		return err
	}
	worker := "user:" + service.Username + " allow " + write + ",writesecurity" + inherit
	grantWritableTree := func(path string) error {
		// Files created inside a previously staged directory need to
		// inherit worker access even when the job sets an owner-only mode.
		if err := darwinACL(path, worker, true); err != nil {
			return err
		}
		// APFS views can copy an image's ACL. Only the attempt's own
		// writable directories put the job's allow before that denial.
		return darwinChmodACL(path, true, "+a#", "0", job+" allow "+write+inherit)
	}
	root := canonical(p.Dirs.Root)
	scratch := canonical(p.Dirs.Scratch)
	privateInputs := filepath.Join(scratch, "inputs")
	hasPrivateInputs := slices.ContainsFunc(p.Policy.InputPaths, func(path string) bool {
		return within(privateInputs, path)
	})
	for _, dir := range p.Policy.Write {
		if dir == scratch && hasPrivateInputs {
			// The stager puts ephemeral inputs under scratch. Keep the
			// existing cache outside the write grant, including unlink
			// rights on its parent. Scratch still accepts new job files.
			entries, err := os.ReadDir(dir)
			if err != nil {
				return err
			}
			if err := darwinACL(dir, job+" allow "+edit, false); err != nil {
				return err
			}
			if err := darwinACL(dir, job+" allow "+write+inherit+",only_inherit", false); err != nil {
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
			if err := darwinACL(dir, worker, false); err != nil {
				return err
			}
		} else if err := grantWritableTree(dir); err != nil {
			return err
		}
	}
	for _, path := range readPaths {
		if cacheRoot != "" && within(cacheRoot, path) {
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
