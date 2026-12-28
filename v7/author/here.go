package author

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

// A bare program still gets PATH precedence. A path names the script itself.
func scriptCommand(command []string) []string {
	file := command[0]
	interpreter := interpreters[filepath.Ext(file)]
	if interpreter == "" {
		return command
	}
	if !strings.ContainsAny(file, "/\\") {
		if _, err := exec.LookPath(file); err == nil {
			return command
		}
	}
	info, err := os.Stat(file)
	if err != nil || !info.Mode().IsRegular() {
		return command
	}
	head := fileHead(file)
	if tool := scriptTool([]byte(head)); tool != "" {
		// Keep executable paths intact, including shebang arguments and
		// the existing checks for absolute interpreters bypassing locks.
		if info.Mode()&0111 != 0 && strings.ContainsAny(file, "/\\") {
			return command
		}
		interpreter = filepath.Base(tool)
	}
	if interpreter == "python3" && slices.Contains(strings.Split(strings.ReplaceAll(head, "\r\n", "\n"), "\n"), "# /// script") {
		return append([]string{"uv", "run", "--script"}, command...)
	}
	return append([]string{interpreter}, command...)
}

func checkoutRoot(ctx context.Context) string {
	out, err := git(ctx, ".", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return ""
	}
	root := strings.TrimSuffix(string(out), "\n")
	if broadRoot(root) {
		return ""
	}
	return root
}

// Never treat a collection of unrelated files as a project, even after git init.
func broadRoot(root string) bool {
	home, _ := os.UserHomeDir()
	for _, dir := range []string{home, filepath.Join(home, "Downloads"), os.TempDir(), "/tmp", "/var/tmp", filepath.Dir(root)} {
		if real, err := filepath.EvalSymlinks(dir); err == nil && root == real {
			return true
		}
	}
	return false
}

// Outside a project the source tree is empty. Only named regular files are
// staged as inputs. Use Git's own ignore rules against the original directory.
func (n *named) checkLoose(name, abs string) error {
	rel, in := n.inside(abs)
	if strings.HasPrefix(rel, ".") && !strings.HasPrefix(rel, "../") || strings.Contains(rel, "/.") {
		return errors.New("hidden files stay here because they often hold passwords. Use a project service for credentials")
	}
	if !in || n.link(rel) != rel {
		return fmt.Errorf("nothing sent. %q is a link or outside this folder", name)
	}
	// A path under a loose folder can belong to a nested project.
	for dir := filepath.Dir(abs); dir != n.root; dir = filepath.Dir(dir) {
		for _, marker := range []string{".git", ".mycelium/adapter.yaml"} {
			if _, err := os.Lstat(filepath.Join(dir, marker)); !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("nothing sent. %q belongs to another project. Run from its folder", rel)
			}
		}
	}
	info, err := os.Lstat(abs)
	if err != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("nothing sent. Use a regular file for %q", name)
	}
	n.bytes += info.Size()
	if n.bytes > ExtraMiB<<20 {
		return fmt.Errorf("nothing sent. Named files exceed %d MiB. Use a smaller input", ExtraMiB)
	}
	err = git(n.ctx, n.root, "--git-dir="+filepath.Join(n.empty, ".git"), "--work-tree="+n.root, "check-ignore", "-q", "--", rel).Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return fmt.Errorf("nothing sent. Git may ignore %q. Check with git check-ignore -v -- %q in a checkout", rel, rel)
	}
	return nil
}

var interpreters = map[string]string{".py": "python3", ".sh": "sh", ".bash": "bash", ".js": "node", ".cjs": "node", ".mjs": "node", ".ts": "node"}

// Check before choosing between a project run and an empty worker directory.
func CheckScript(command []string) error {
	_, args, _ := leadingVariables(command)
	if len(args) == 0 {
		return nil
	}
	file := args[0]
	if interpreters[filepath.Ext(file)] == "" || filepath.Base(file) != file {
		return nil
	}
	if _, err := exec.LookPath(file); err == nil {
		return nil
	}
	if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	msg := file + " isn't in this folder."
	// A single substitution, insertion or deletion is usually a typo.
	entries, _ := os.ReadDir(".")
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || strings.HasPrefix(name, ".") || filepath.Ext(name) != filepath.Ext(file) {
			continue
		}
		a, b := strings.ToLower(file), strings.ToLower(name)
		for len(a) > 0 && len(b) > 0 && a[0] == b[0] {
			a, b = a[1:], b[1:]
		}
		if a[min(1, len(a)):] == b || a == b[min(1, len(b)):] || a[min(1, len(a)):] == b[min(1, len(b)):] {
			msg += " Did you mean " + name + "?"
			break
		}
	}
	return refusal(64, msg)
}

// RetryInput applies the same loose-file checks to a path reported by a
// failed command. A log alone never authorizes an upload.
func RetryInput(ctx context.Context, name string) bool {
	if !filepath.IsLocal(name) || filepath.Clean(name) != name || strings.ContainsAny(name, "=\r\n") || strings.HasPrefix(name, "-") || InCheckout(ctx) {
		return false
	}
	root, err := os.Getwd()
	if err != nil {
		return false
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	file := filepath.Join(root, name)
	if info, err := os.Lstat(file); err != nil || !info.Mode().IsRegular() {
		return false
	}
	dir, err := emptyTree(ctx)
	if err != nil {
		return false
	}
	defer os.RemoveAll(dir)
	n := named{ctx: ctx, root: root, empty: dir, inputs: map[string]string{}}
	return n.add(name, file, false) == nil
}

func emptyTree(ctx context.Context) (string, error) {
	if os.Getenv("GIT_DIR") != "" || os.Getenv("GIT_WORK_TREE") != "" || os.Getenv("GIT_INDEX_FILE") != "" {
		return "", refusal(64, "nothing sent. Run unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE and retry")
	}
	dir, err := os.MkdirTemp("", "myce-source-")
	if err != nil {
		return "", err
	}
	if err = git(ctx, dir, "init", "-q", "--template=").Run(); err != nil {
		os.RemoveAll(dir)
		return "", err
	}
	return dir, nil
}
