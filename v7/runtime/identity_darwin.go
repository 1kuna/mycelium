package runtime

import (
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
	_, writeErr := fmt.Fprintf(f, "%s\n%s:*:%d:%s:Mycelium job:/var/empty:/usr/bin/false:1\n", format, name, uid, group.Gid)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	cmd := exec.Command("/usr/bin/dsimport", f.Name(), "/Local/Default", "I")
	cmd.Env = []string{}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("create plain macOS job identity: %w", err)
	}
	u, err := user.Lookup(name)
	if err != nil || u.Uid != strconv.FormatUint(uint64(uid), 10) || u.Gid != group.Gid {
		return errors.New("plain macOS job identity was not imported")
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
	args := []string{"+a", entry, path}
	if recursive {
		args = append([]string{"-R", "-P"}, args...)
	}
	cmd := exec.Command("/bin/chmod", args...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("grant plain macOS job access to %s: %w: %s", path, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func darwinSearchParents(path string) error {
	for parent := filepath.Dir(path); parent != "/"; parent = filepath.Dir(parent) {
		info, err := os.Stat(parent)
		if err != nil {
			return err
		}
		if info.Mode().Perm()&01 == 0 {
			if err := darwinACL(parent, "group:"+darwinJobGroup+" allow search", false); err != nil {
				return err
			}
		}
	}
	return nil
}

func darwinPrepJobDirectories(p *plan) error {
	read := "group:" + darwinJobGroup + " allow read,execute,readattr,readextattr,readsecurity"
	own := "user:" + p.Policy.JobUser + " allow "
	inherit := ",file_inherit,directory_inherit"
	write := "read,write,append,execute,delete,delete_child,readattr,writeattr,readextattr,writeextattr,readsecurity"
	service, err := user.LookupId(strconv.Itoa(os.Getuid()))
	if err != nil {
		return err
	}
	worker := "user:" + service.Username + " allow " + write + ",writesecurity" + inherit
	for _, dir := range p.Policy.Write {
		if dir == canonical(p.Dirs.Root) || slices.ContainsFunc(p.Policy.Hide, func(h string) bool {
			return within(dir, h) || within(h, dir)
		}) {
			return errors.New("plain macOS job write grant overlaps worker storage")
		}
		if err := darwinACL(dir, own+write+inherit, true); err != nil {
			return err
		}
		if err := darwinACL(dir, worker, false); err != nil {
			return err
		}
	}
	for _, path := range compact(append(p.Policy.Read, p.Exe)) {
		if err := darwinSearchParents(path); err != nil {
			return err
		}
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
			continue // system-managed toolchain paths keep their installed permissions
		}
		for _, hidden := range p.Policy.Hide {
			if within(path, hidden) || within(hidden, path) {
				return errors.New("plain macOS job read grant overlaps protected storage")
			}
		}
		if err := darwinACL(path, read, info.IsDir()); err != nil {
			return err
		}
	}
	return darwinSearchParents(planPath(p.Dirs.Root))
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
