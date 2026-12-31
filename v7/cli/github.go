package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/contract"
)

// GitHub reporting stays on the submitting computer.
type githubReport struct {
	out                            io.Writer
	explicit                       bool
	name                           string
	redact                         func(string) string
	gh, repo, commit, tree, frozen string
}

var githubOrigin = regexp.MustCompile(`^(?:https://github\.com/|git@github\.com:|ssh://git@github\.com/)([a-zA-Z0-9-]+/[a-zA-Z0-9_][a-zA-Z0-9._-]*)/?$`)
var githubName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$`)

func (g *githubReport) skip(reason string) {
	if g.explicit {
		fmt.Fprintln(g.out, "GitHub status skipped: "+reason+".")
		g.explicit = false
	}
}

func (g *githubReport) prepare(ctx context.Context, name, adapter string, data []byte) func(contract.Submission) error {
	if g.explicit {
		name = g.name
	} else if name == "" {
		return nil
	}
	if !githubName.MatchString(name) || g.redact != nil && g.redact(name) != name {
		g.skip("use a short, public suite name")
		return nil
	}
	gh, err := exec.LookPath("gh")
	if err != nil {
		g.skip("install the GitHub CLI (gh)")
		return nil
	}
	git := func(args ...string) ([]byte, error) {
		return exec.CommandContext(ctx, "git", args...).Output()
	}
	origin, err := git("remote", "get-url", "origin")
	match := githubOrigin.FindStringSubmatch(strings.TrimSpace(string(origin)))
	if err != nil || match == nil {
		g.skip("origin must point to github.com")
		return nil
	}
	if !standardGitSource(ctx) {
		g.skip("local Git replacements or archive attributes can change the snapshot")
		return nil
	}
	head, err := git("rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		g.skip("commit the checkout first")
		return nil
	}
	commit := strings.TrimSpace(string(head))
	status, err := git("status", "--porcelain", "--untracked-files=normal", "--ignore-submodules=none")
	if err != nil || len(status) != 0 {
		g.skip("the checkout must be clean")
		return nil
	}
	tree, err := git("rev-parse", "--verify", commit+"^{tree}")
	if err != nil {
		g.skip("could not read the commit tree")
		return nil
	}
	if adapter != "" {
		blob, err := git("cat-file", "blob", commit+":./"+filepath.ToSlash(adapter))
		if err != nil || !bytes.Equal(blob, data) {
			g.skip("the adapter must match the committed file")
			return nil
		}
	}
	g.gh, g.repo, g.name = gh, strings.TrimSuffix(match[1], ".git"), name
	g.commit, g.tree = commit, strings.TrimSpace(string(tree))
	return func(sub contract.Submission) error {
		if g.matchesSnapshot(ctx, sub, adapter != "") {
			g.frozen = contract.SubmissionFingerprint(sub.Spec)
		}
		return nil
	}
}

func standardGitSource(ctx context.Context) bool {
	refs, err := exec.CommandContext(ctx, "git", "replace", "-l").Output()
	if err != nil || len(refs) != 0 {
		return false
	}
	attrs, err := exec.CommandContext(ctx, "git", "rev-parse", "--git-path", "info/attributes").Output()
	if err != nil {
		return false
	}
	_, err = os.Lstat(strings.TrimSpace(string(attrs)))
	return os.IsNotExist(err)
}

func (g *githubReport) matchesSnapshot(ctx context.Context, sub contract.Submission, entry bool) bool {
	sent := author.ReceiptSource(sub.Receipt)
	s := sub.Spec
	if sent == nil || sent.Base != g.commit || sent.Tree != g.tree || sent.Uncommitted() ||
		!standardGitSource(ctx) || len(s.SharedInputs) != 0 || s.Extension != "" || s.After != nil {
		return false
	}
	for name, ref := range s.Files {
		if contract.SourcePart(name) {
			continue
		}
		// Saved entries may re-send committed files, including the adapter.
		// Compare the frozen digest, since the local path may have changed.
		if !entry || !g.committedFile(ctx, name, ref.SHA256) {
			return false
		}
	}
	for name, data := range s.Environment.Files {
		if !g.committedFile(ctx, filepath.Join(filepath.Dir(s.Environment.LockFile), name), fmt.Sprintf("%x", sha256.Sum256(data))) {
			return false
		}
	}
	return true
}

func (g *githubReport) committedFile(ctx context.Context, name, digest string) bool {
	if !filepath.IsLocal(name) {
		return false
	}
	cmd := exec.CommandContext(ctx, "git", "cat-file", "blob", g.commit+":./"+filepath.ToSlash(name))
	hash := sha256.New()
	cmd.Stdout = hash
	return cmd.Run() == nil && fmt.Sprintf("%x", hash.Sum(nil)) == digest
}

func (g *githubReport) verify(spec contract.Spec) *githubReport {
	if g == nil {
		return nil
	}
	if g.frozen != "" && g.frozen == contract.SubmissionFingerprint(spec) {
		return g
	}
	g.skip("could not verify a fresh snapshot of HEAD")
	return nil
}

func (g *githubReport) finish(ctx context.Context, state contract.JobState) {
	if !state.Terminal() {
		g.skip("no completed result was received")
		return
	}
	status := "error"
	switch state {
	case contract.StateSucceeded:
		status = "success"
	case contract.StateFailed:
		status = "failure"
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	api := func(args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, g.gh, append([]string{"api", "--hostname", "github.com"}, args...)...)
	}
	// Match only open, same-repository PRs whose head is exactly the tested SHA.
	heads, err := api("repos/"+g.repo+"/commits/"+g.commit+"/pulls", "--paginate", "--jq",
		`.[] | select(.state == "open" and .head.repo.full_name == .base.repo.full_name) | .head.sha`).Output()
	if err != nil {
		g.skip("could not check the pushed commit with gh")
		return
	}
	if !slices.Contains(strings.Fields(string(heads)), g.commit) {
		g.skip("the commit must be the head of an open PR from this repository")
		return
	}
	if err := api("--method", "POST", "--silent", "repos/"+g.repo+"/statuses/"+g.commit,
		"-f", "state="+status, "-f", "context=mycelium/"+g.name).Run(); err != nil {
		g.skip("gh could not write the commit status")
	}
}
