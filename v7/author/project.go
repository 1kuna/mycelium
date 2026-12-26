package author

import (
	"cmp"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// projectName is the project that work in the checkout at root belongs to: the
// one its adapter declares, or the repository it was cloned from, or its folder,
// in lowercase, as projects declare theirs. A temporary folder's own name says
// nothing, so without either of the first two, work there belongs to the project
// it was sent from, and note says so.
func projectName(root string) (name, note string) {
	home, repo := repository(root)
	if name = cmp.Or(adapterProject(root), adapterProject(home)); name != "" {
		return name, ""
	}
	if repo != "" || !temporary(mainCheckout(home)) {
		return strings.ToLower(inferredProject(home)), ""
	}
	// A sender may be in a folder on a network share that stalled, and then
	// nothing that looks there can be stopped, only left behind.
	sender := make(chan string, 1)
	go func() { sender <- senderProject() }()
	select {
	case name = <-sender:
	case <-time.After(senderWait):
	}
	if name != "" {
		return name, "this temporary folder names no project, so the work is filed under " + name + ", which it was sent from; --project NAME changes that"
	}
	return "default", "this temporary folder names no project, so the work is filed under default; --project NAME files it under yours"
}

// senderWait is far longer than the lookup takes on working disks.
const senderWait = 2 * time.Second

// senderProject is the project of the nearest sender that is in one, or "".
func senderProject() string {
	own, _ := os.UserHomeDir()
	for _, dir := range senders() {
		top, err := exec.Command("git", "-C", dir, "rev-parse", "--show-toplevel").Output()
		from := filepath.FromSlash(strings.TrimRight(string(top), "\r\n"))
		if err != nil || from == "" || from == own || temporary(from) {
			continue
		}
		name, _ := projectName(from)
		return name
	}
	return ""
}

// repository follows clones of folders on this computer to the first repository
// here, and gives the name of the remote that one was cloned from, if any.
func repository(dir string) (home, name string) {
	for range 10 { // clones can name each other
		remote := "origin"
		if out, err := exec.Command("git", "-C", dir, "remote").Output(); err == nil {
			if all := strings.Fields(string(out)); len(all) == 1 {
				remote = all[0]
			}
		}
		out, err := exec.Command("git", "-C", dir, "config", "--get", "remote."+remote+".url").Output()
		url := strings.TrimRight(strings.TrimSpace(string(out)), "/")
		if err != nil || url == "" {
			return dir, ""
		}
		local, file := strings.CutPrefix(url, "file://")
		host, _, scp := strings.Cut(url, ":")
		if !file && scp && len(host) > 1 && !strings.ContainsAny(host, `/\`) { // a drive letter is no host
			name = url[strings.LastIndexAny(url, ":/")+1:]
			return dir, strings.TrimSuffix(name, ".git")
		}
		local = strings.TrimSuffix(filepath.ToSlash(local), "/.git")
		if !filepath.IsAbs(local) {
			local = filepath.Join(mainCheckout(dir), local)
		}
		if info, err := os.Stat(local); err != nil || !info.IsDir() {
			return dir, ""
		}
		dir = local
	}
	return dir, ""
}

// mainCheckout is the folder a linked worktree belongs to, or dir itself. A
// worktree's own folder is named for one task, and the project's share and
// policy go by the project's name.
func mainCheckout(dir string) string {
	out, err := exec.Command("git", "-C", dir, "rev-parse", "--path-format=absolute", "--git-dir", "--git-common-dir").Output()
	own, common, two := strings.Cut(strings.ReplaceAll(strings.TrimSpace(string(out)), "\r\n", "\n"), "\n")
	if err != nil || !two || own == common {
		return dir
	}
	if filepath.Base(common) == ".git" {
		return filepath.Dir(common)
	}
	return strings.TrimSuffix(common, ".git") // a bare repository
}

// temporaryFolders are where systems keep files nobody means to keep.
var temporaryFolders = []string{os.TempDir(), "/tmp", "/var/tmp", "/var/folders"}

func temporary(dir string) bool {
	real := func(dir string) string {
		if to, err := filepath.EvalSymlinks(dir); err == nil {
			return to
		}
		return dir
	}
	dir = real(dir)
	return slices.ContainsFunc(temporaryFolders, func(root string) bool {
		rel, err := filepath.Rel(real(root), dir)
		return err == nil && filepath.IsLocal(rel)
	})
}

// senders lists the folders of the programs that started this one, nearest
// first: a shell, and then the agent or terminal session that runs it.
var senders = func() []string {
	out, err := exec.Command("ps", "-axo", "pid=,ppid=").Output()
	if err != nil {
		return nil
	}
	parent := map[string]string{}
	for line := range strings.Lines(string(out)) {
		if f := strings.Fields(line); len(f) == 2 {
			parent[f[0]] = f[1]
		}
	}
	var pids, dirs []string
	for pid := strconv.Itoa(os.Getppid()); pid != "" && pid != "0" && pid != "1" && len(pids) < 32; pid = parent[pid] {
		pids = append(pids, pid)
	}
	folder := map[string]string{}
	if runtime.GOOS == "darwin" && len(pids) > 0 {
		// It exits 1 when it may not read one of them. Without -b it looks at
		// every mounted share first.
		out, _ := exec.Command("/usr/sbin/lsof", "-b", "-w", "-a", "-d", "cwd", "-Fn", "-p", strings.Join(pids, ",")).Output()
		pid := ""
		for line := range strings.Lines(string(out)) {
			switch line = strings.TrimRight(line, "\n"); line[:min(1, len(line))] {
			case "p":
				pid = line[1:]
			case "n":
				folder[pid] = line[1:]
			}
		}
	}
	for _, pid := range pids {
		if runtime.GOOS == "linux" {
			folder[pid], _ = os.Readlink("/proc/" + pid + "/cwd")
		}
		if folder[pid] != "" {
			dirs = append(dirs, folder[pid])
		}
	}
	return dirs
}
