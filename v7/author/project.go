package author

import (
	"cmp"
	"errors"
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
	name, note, _, _ = commandProject(root, false)
	return name, note
}

func knownSender() string {
	// A sender may be in a folder on a network share that stalled, and then
	// nothing that looks there can be stopped, only left behind.
	sender := make(chan string, 1)
	go func() { sender <- senderProject() }()
	select {
	case name := <-sender:
		return name
	case <-time.After(senderWait):
		return ""
	}
}

// senderWait is far longer than the lookup takes on working disks.
const senderWait = 2 * time.Second

// senderProject is the project of the nearest sender that is in one, or "".
func senderProject() string {
	own, _ := os.UserHomeDir()
	for _, dir := range senders() {
		top, err := exec.Command("git", "-C", dir, "rev-parse", "--show-toplevel").Output()
		from := filepath.FromSlash(strings.TrimRight(string(top), "\r\n"))
		if err != nil || from == "" || from == own || temporary(from) && adapterProject(from) == "" {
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

// Keep evidence separate from the chosen name. A renamed checkout, an
// edited adapter or an explicit override must not shed another data rule.
func commandProject(root string, loose bool) (string, string, []string, error) {
	name, hints, err := knownProject(root, loose)
	if err != nil {
		return "", "", nil, err
	}
	var note string
	if name == "" {
		name, note = "default", "no project found. Using default. For project data run from its checkout"
	}
	return name, note, append(hints, name), nil
}

// knownProject uses the same checkout and sender evidence as submission. The
// caller decides whether to use a default when there is no project evidence.
func knownProject(root string, loose bool) (string, []string, error) {
	name, hints, err := localProject(root, loose)
	if err == nil && name == "" {
		name = knownSender()
	}
	return name, hints, err
}

func localProject(root string, loose bool) (string, []string, error) {
	var name string
	var folders []string
	var inferred string
	if loose {
		if owner := adapterAncestor(root); owner != "" {
			folders = append(folders, owner)
		}
	} else {
		home, repo := repository(root)
		main := mainCheckout(home)
		folders = append(folders, main, home)
		if home != root {
			folders = append(folders, mainCheckout(root))
		}
		inferred = normalizeProject(cmp.Or(repo, filepath.Base(main)))
		if repo != "" || !temporary(main) {
			name = strings.ToLower(inferred)
		}
	}
	folders = append(folders, root)
	var declared string
	var hints []string
	seen := map[string]bool{}
	for _, dir := range folders {
		if seen[dir] {
			continue
		}
		seen[dir] = true
		hints = append(hints, filepath.Base(dir), normalizeProject(filepath.Base(dir)))
		file := filepath.Join(dir, ".mycelium", "adapter.yaml")
		if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
			a, err := readProjectSettings(dir)
			if err != nil {
				return "", nil, err
			}
			if a == nil || a.Project == "" {
				return "", nil, refusal(64, "cannot identify the project. Check .mycelium/adapter.yaml before sending files")
			}
			declared = cmp.Or(declared, a.Project)
			hints = append(hints, a.Project)
		}
	}
	if inferred != "" {
		hints = append(hints, inferred)
	}
	return cmp.Or(declared, name), hints, nil
}

func adapterAncestor(dir string) string {
	for {
		if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
			return ""
		}
		if _, err := os.Lstat(filepath.Join(dir, ".mycelium", "adapter.yaml")); !errors.Is(err, os.ErrNotExist) {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}
