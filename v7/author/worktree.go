package author

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const UnstagedNote = "Unstaged new files stay here. Use git add FILE or --input FILE=FILE to send them."

// Sent describes how a job's files differ from the last commit, in names
// only. Left names files the job doesn't get, with the reason.
type Sent struct {
	Homes   map[string]string `json:"homes,omitempty"` // file or folder in the job -> where it belongs here, if elsewhere
	Tree    string            `json:"tree,omitempty"`
	Base    string            `json:"base_commit,omitempty"` // empty before the first commit
	Changed []string          `json:"changed,omitempty"`
	Added   []string          `json:"added,omitempty"`
	Deleted []string          `json:"deleted,omitempty"`
	Left    []string          `json:"left_out,omitempty"`

	unstaged       []string
	credentialNote string
}

// Uncommitted reports that the job's files aren't those of the base commit.
func (s *Sent) Uncommitted() bool {
	return s != nil && len(s.Changed)+len(s.Added)+len(s.Deleted) > 0
}

// worktree writes the files as they are on disk to a Git tree: every tracked
// file with its edits, and new files Git doesn't ignore. It works on a copy
// of the index, so the caller's staging area, branch and stash don't change.
// Like git add, it leaves unreferenced objects for Git to collect.
//
// Production needs committed source, so that a customer's result can be
// traced to exact code.
func worktree(ctx context.Context, root string, s source, production bool) (string, *Sent, error) {
	sent := &Sent{}
	paths, err := cleanPaths(s.Paths)
	if err != nil {
		return "", nil, err
	}
	for i := range paths {
		paths[i] = ":(literal)" + paths[i]
	}
	if len(paths) == 0 {
		paths = []string{"."}
	}
	excludes := []string{":(exclude).mycelium/receipts"}
	if s.AdapterFile != "" {
		excludes = append(excludes, ":(exclude,literal)"+s.AdapterFile)
	}
	paths = append(paths, excludes...)
	dir, err := os.MkdirTemp("", "myce-index-")
	if err != nil {
		return "", nil, err
	}
	defer os.RemoveAll(dir)
	index := filepath.Join(dir, "index")
	run := func(stdin string, args ...string) (string, error) {
		cmd := git(ctx, root, args...)
		cmd.Env = append(cmd.Environ(), "GIT_INDEX_FILE="+index)
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.Output()
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			err = errors.New("git " + args[0] + ": " + strings.TrimSpace(string(exit.Stderr)))
		}
		return strings.TrimRight(string(out), "\r\n"), err
	}
	// The real index carries file timestamps, so Git only rereads edits.
	current, err := git(ctx, root, "rev-parse", "--git-path", "index").Output()
	if err != nil {
		return "", nil, errors.New("this isn't a Git checkout")
	}
	real, err := os.Open(under(root, strings.TrimRight(string(current), "\r\n")))
	if err == nil {
		// Git rechecks same-size edits when the file is as new as the index.
		// A freshly timestamped copy would make those entries look clean.
		info, statErr := real.Stat()
		data, readErr := io.ReadAll(real)
		if err := errors.Join(statErr, readErr, real.Close()); err != nil {
			return "", nil, err
		}
		if err := os.WriteFile(index, data, 0600); err != nil {
			return "", nil, err
		}
		if err := os.Chtimes(index, info.ModTime(), info.ModTime()); err != nil {
			return "", nil, err
		}
		if s.trackedOnly {
			// git add -N marks a path without staging it. add -u would add it.
			pending, err := run("", "diff", "--name-only", "--diff-filter=A", "--ita-invisible-in-index", "-z", "--")
			if err != nil {
				return "", nil, err
			}
			if pending != "" {
				if _, err := run(pending, "update-index", "--force-remove", "-z", "--stdin"); err != nil {
					return "", nil, err
				}
			}
		}
		if _, err := run("", "add", "-u"); err != nil {
			return "", nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) { // nothing was ever added
		return "", nil, err
	}
	untracked, err := run("", append([]string{"ls-files", "--others", "--exclude-standard", "-z", "--"}, paths...)...)
	if err != nil {
		return "", nil, err
	}
	if s.trackedOnly && len(s.Paths) > 0 {
		var exact []string
		for _, name := range s.Paths {
			if info, err := os.Lstat(filepath.Join(root, name)); err == nil && info.Mode().IsRegular() {
				exact = append(exact, ":(literal)"+name)
			}
		}
		if len(exact) > 0 {
			list := []string{"ls-files", "--others", "--ignored", "--exclude-standard", "-z", "--"}
			ignored, err := run("", append(list, append(exact, excludes...)...)...)
			if err != nil {
				return "", nil, err
			}
			untracked += ignored
		}
	}
	var add, credentials, localCredentials []string
	for _, name := range strings.Split(untracked, "\x00") {
		switch {
		case name == "":
		case s.trackedOnly && !slices.Contains(s.Paths, name):
			local := filepath.Join(root, name)
			if holdsCredential(name, local) || privateKey(local) {
				localCredentials = append(localCredentials, name)
			} else {
				sent.unstaged = append(sent.unstaged, name)
			}
		case strings.HasSuffix(name, "/"):
			sent.Left = append(sent.Left, name+" (a separate Git repository)")
		case holdsCredential(name, filepath.Join(root, name)) || privateKey(filepath.Join(root, name)):
			credentials = append(credentials, name)
		default:
			add = append(add, name)
		}
	}
	if len(credentials) > 0 {
		return "", nil, refusal(64, "nothing was sent: "+strings.Join(credentials, ", ")+" is new and looks like a credential. Add it to .gitignore, and it stays on this machine")
	}
	if len(localCredentials) > 0 {
		sent.credentialNote = fmt.Sprintf("Unstaged files %q stay here because they look like credentials.", localCredentials)
	}
	if len(add) > 0 {
		args := []string{"--literal-pathspecs", "add", "--pathspec-from-file=-", "--pathspec-file-nul"}
		names := strings.Join(add, "\x00")
		if s.trackedOnly {
			// Add exact files without recursing if one became a directory.
			args = []string{"update-index", "--add", "-z", "--stdin"}
			names += "\x00"
		}
		if _, err = run(names, args...); err != nil {
			return "", nil, err
		}
	}
	tree, err := run("", "write-tree")
	if err != nil {
		return "", nil, err
	}
	sent.Tree = tree
	base := "HEAD"
	if sent.Base, err = run("", "rev-parse", "--verify", "-q", "HEAD"); err != nil {
		if base, err = run("", "hash-object", "-t", "tree", "--stdin"); err != nil {
			return "", nil, err
		}
	}
	changes, err := run("", append([]string{"diff-tree", "-r", "-z", "--relative", "--no-renames", "--name-status", base, tree, "--"}, paths...)...)
	if err != nil {
		return "", nil, err
	}
	fields := strings.Split(changes, "\x00")
	for i := 0; i+1 < len(fields); i += 2 {
		switch fields[i] {
		case "A":
			sent.Added = append(sent.Added, fields[i+1])
		case "D":
			sent.Deleted = append(sent.Deleted, fields[i+1])
		default:
			sent.Changed = append(sent.Changed, fields[i+1])
		}
	}
	if production && sent.Uncommitted() {
		names := slices.Concat(sent.Changed, sent.Added, sent.Deleted)
		return "", nil, refusal(64, fmt.Sprintf("a production job needs committed source, so its result can be traced to exact code. Commit or remove %s first, or run without production priority", strings.Join(names[:min(5, len(names))], ", ")))
	}
	return tree, sent, nil
}

// JobSource finds what this checkout sent for a job, or nil when another
// checkout submitted it.
func JobSource(id string) *Sent {
	if r := jobReceipt(id); r != nil {
		return r.Source
	}
	return nil
}

// JobReturns reports that this checkout sent the job and gets its files back.
func JobReturns(id string) bool {
	r := jobReceipt(id)
	return r != nil && r.Spec.Outputs[WrittenFiles] != ""
}

// JobSourceInfo is the local source and return policy for a submitted job.
type JobSourceInfo struct {
	Source  *Sent
	Returns bool
}

// JobSources reads the checkout's source information for a batch of job IDs.
func JobSources(ids []string) map[string]JobSourceInfo {
	found := make(map[string]JobSourceInfo, len(ids))
	for id, r := range jobReceipts(ids) {
		found[id] = JobSourceInfo{Source: r.Source, Returns: r.Spec.Outputs[WrittenFiles] != ""}
	}
	return found
}

// ReceiptSource is what a submission about to be uploaded sends.
func ReceiptSource(receiptPath string) *Sent {
	var r receipt
	if receiptPath == "" || readJSON(receiptPath, &r) != nil {
		return nil
	}
	return r.Source
}

func jobReceipt(id string) *receipt {
	return jobReceipts([]string{id})[id]
}

func jobReceipts(ids []string) map[string]*receipt {
	found := make(map[string]*receipt, len(ids))
	for _, id := range ids {
		found[id] = nil
	}
	remaining := len(found)
	root := receiptRoot()
	names, _ := filepath.Glob(filepath.Join(root, ".mycelium", "receipts", "*", "receipt.json"))
	for _, name := range names {
		var r receipt
		if readJSON(name, &r) != nil || r.Source == nil {
			continue
		}
		if current, wanted := found[r.JobID]; !wanted || current != nil {
			continue
		}
		if info, err := os.Stat(name); err == nil {
			r.asked = info.ModTime()
		}
		r.dir, r.root = filepath.Dir(name), root
		found[r.JobID] = &r
		remaining--
		if remaining == 0 {
			break
		}
	}
	for id, r := range found {
		if r == nil {
			delete(found, id)
		}
	}
	return found
}

// privateKey reports a new file that opens with a PEM private key, whatever
// its name. Tracked files are the project's own decision.
func privateKey(name string) bool {
	f, err := openRegular(name)
	if err != nil {
		return errors.Is(err, errMyceConfig)
	}
	defer f.Close()
	head, _ := io.ReadAll(io.LimitReader(f, 4096))
	return bytes.Contains(head, []byte("-----BEGIN ")) && bytes.Contains(head, []byte("PRIVATE KEY-----"))
}

// Unsent lists files a failed command named that exist in this checkout but
// weren't part of the job, such as an ignored test fixture.
func Unsent(ctx context.Context, root, id string, names []string) []string {
	var found []string
	r := jobReceipt(id)
	for _, name := range names {
		if !inputName(name) || credentialFile(name) || slices.Contains(found, name) {
			continue
		}
		if info, err := os.Lstat(filepath.Join(root, name)); err != nil || !info.Mode().IsRegular() {
			continue
		}
		if r != nil && r.Spec.Files[name].SHA256 != "" {
			continue // it was sent
		}
		if git(ctx, root, "check-ignore", "-q", "--", name).Run() == nil {
			found = append(found, name)
		}
	}
	return found
}

func receiptRoot() string {
	root := checkoutRoot(context.Background())
	if root == "" {
		return "."
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "."
	}
	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return "."
	}
	up, err := filepath.Rel(cwd, root)
	if err != nil {
		return "."
	}
	return up
}

// JobCommand reads the local submission. Queue status omits the command.
func JobCommand(id string) ([]string, string) {
	if r := jobReceipt(id); r != nil {
		return r.Spec.Run.Command, r.Spec.Environment.LockFile
	}
	return nil, ""
}
