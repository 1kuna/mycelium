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
	interpreter := map[string]string{".py": "python3", ".sh": "sh", ".bash": "bash", ".js": "node", ".cjs": "node", ".mjs": "node", ".ts": "node"}[filepath.Ext(file)]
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
	if !in || n.link(rel) != rel || strings.HasPrefix(rel, ".") || strings.Contains(rel, "/.") {
		return fmt.Errorf("nothing sent. Copy %q to a regular, visible file in this folder first", name)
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
