package bytestore

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Source selects a snapshot, directory, or scoped Git tree to send with a job.
type Source struct {
	AdapterFile string   `json:"-" yaml:"-"`
	Paths       []string `json:"paths,omitempty" yaml:"paths,omitempty"`
	AllowDirty  bool     `json:"allow_dirty,omitempty" yaml:"allow_dirty,omitempty"`
	Git         string   `json:"git,omitempty" yaml:"git,omitempty"`
	Directory   string   `json:"directory,omitempty" yaml:"directory,omitempty"`
	Snapshot    string   `json:"snapshot,omitempty" yaml:"snapshot,omitempty"`
}

type localGitKey struct{}

type localGit struct{ argv, env []string }

// WithLocalSourceGit runs source Git through a caller-supplied offline
// launcher with transports disabled, so a partial clone stays local.
func WithLocalSourceGit(ctx context.Context, argv, env []string) context.Context {
	return context.WithValue(ctx, localGitKey{}, localGit{argv, env})
}

func git(ctx context.Context, args ...string) *exec.Cmd {
	local, ok := ctx.Value(localGitKey{}).(localGit)
	if !ok {
		return exec.CommandContext(ctx, "git", args...)
	}
	argv := append(slices.Clone(local.argv), "-c", "protocol.allow=never", "-c", "core.fsmonitor=false")
	cmd := exec.CommandContext(ctx, argv[0], append(argv[1:], args...)...)
	cmd.Env = local.env
	return cmd
}

// SourceInputName is a portable name that does not collide with the names
// a staged source reserves.
func SourceInputName(name string) bool {
	return PortablePath(name) && name != ".myce-source.tar" && name != ".myce-inputs" && !strings.HasPrefix(name, ".myce-inputs/")
}

func (s Source) valid() bool {
	modes := 0
	for _, mode := range []string{s.Git, s.Directory, s.Snapshot} {
		if mode != "" {
			modes++
		}
	}
	return modes == 1 && (s.Paths == nil || len(s.Paths) > 0 && s.Git != "")
}

func (s Source) adapter(root, name string) bool {
	return s.AdapterFile != "" && filepath.Clean(name) == filepath.Clean(filepath.Join(root, s.AdapterFile))
}

func (s Source) snapshotPath(root string) string {
	if filepath.IsAbs(s.Snapshot) {
		return s.Snapshot
	}
	return filepath.Join(root, s.Snapshot)
}

// FreezeSource writes the source's bytes as a canonical tar at dest. Git and
// tar sources keep relative symlinks that resolve inside the source, as a
// checkout would; directory walks, hardlinks and devices are refused.
func FreezeSource(ctx context.Context, root string, source Source, dest string) (Ref, error) {
	if !source.valid() {
		return Ref{}, errors.New("source requires exactly one of git, directory or snapshot (uncompressed tar)")
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return Ref{}, err
	}
	w := sourceWriter{tar: tar.NewWriter(out), names: map[string]bool{}, links: map[string]string{}}
	switch {
	case source.Git != "" && len(source.Paths) > 0:
		var entries []gitEntry
		if entries, err = gitEntries(ctx, root, source); err == nil {
			err = catGitBlobs(ctx, root, entries, w.file, w.link)
		}
	case source.Directory != "":
		err = WalkSourceDirectory(ctx, root, source.Directory, func(name, path string, info os.FileInfo) error {
			if source.adapter(root, path) {
				return nil
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			return w.file(name, int64(info.Mode().Perm()), info.Size(), f)
		})
	case source.Git != "":
		var tree []byte
		if tree, err = git(ctx, "-C", root, "rev-parse", "--verify", "--end-of-options", source.Git+"^{tree}").Output(); err == nil {
			cmd := git(ctx, "-C", root, "archive", "--format=tar", strings.TrimSpace(string(tree)))
			var archive io.ReadCloser
			if archive, err = cmd.StdoutPipe(); err == nil {
				if err = cmd.Start(); err == nil {
					// Close the pipe before waiting, so Git cannot block on a
					// reader that stopped early.
					err = errors.Join(w.copyTar(archive, source.AdapterFile), archive.Close(), cmd.Wait())
				}
			}
		}
	default:
		var archive *os.File
		if archive, err = os.Open(source.snapshotPath(root)); err == nil {
			err = errors.Join(w.copyTar(archive, source.AdapterFile), archive.Close())
		}
	}
	if err == nil {
		err = ValidateSourceNames(w.names, w.links)
	}
	if err = errors.Join(err, w.tar.Close(), out.Sync(), out.Close()); err != nil {
		return Ref{}, err
	}
	return IdentifyPath(ctx, dest)
}

type sourceWriter struct {
	tar   *tar.Writer
	names map[string]bool
	links map[string]string
}

func (w sourceWriter) name(name string) (string, error) {
	name = strings.TrimPrefix(name, "./")
	if !SourceInputName(name) {
		return "", errors.New("source requires clean relative file names")
	}
	if w.names[name] {
		return "", errors.New("source repeats a file name")
	}
	w.names[name] = true
	return name, nil
}

func (w sourceWriter) file(name string, mode, size int64, r io.Reader) error {
	name, err := w.name(name)
	if err == nil {
		err = w.tar.WriteHeader(&tar.Header{Name: name, Mode: mode & 0777, Size: size, Typeflag: tar.TypeReg})
	}
	if err == nil {
		_, err = io.CopyN(w.tar, r, size)
	}
	return err
}

func (w sourceWriter) link(name, target string) error {
	name, err := w.name(name)
	if err != nil {
		return err
	}
	if target == "" || filepath.IsAbs(target) || strings.ContainsAny(target, "\\\x00\r\n") {
		return errors.New("source symlink target must be relative")
	}
	w.links[name] = target
	return w.tar.WriteHeader(&tar.Header{Name: name, Mode: 0777, Linkname: target, Typeflag: tar.TypeSymlink})
}

func (w sourceWriter) copyTar(input io.Reader, adapter string) error {
	r := tar.NewReader(input)
	for {
		h, err := r.Next()
		switch {
		case err == io.EOF:
			_, err = io.Copy(io.Discard, input)
			return err
		case err != nil:
			return err
		case h.Typeflag == tar.TypeDir || h.Typeflag == tar.TypeXGlobalHeader ||
			adapter != "" && strings.TrimPrefix(h.Name, "./") == adapter:
		case h.Typeflag == tar.TypeSymlink:
			err = w.link(h.Name, h.Linkname)
		case h.Typeflag == tar.TypeReg || h.Typeflag == tar.TypeRegA:
			err = w.file(h.Name, h.Mode, h.Size, r)
		default:
			err = errors.New("source snapshot cannot contain hardlinks or special files")
		}
		if err != nil {
			return err
		}
	}
}

// IdentifySource resolves and hashes a source in place, before any staging
// space is allocated, and returns its identity key.
func IdentifySource(ctx context.Context, root string, source Source) (Source, string, error) {
	if !source.valid() {
		return source, "", errors.New("declare exactly one source")
	}
	switch {
	case source.Git != "":
		if source.Git == "HEAD" && !source.AllowDirty {
			paths := []string{"."}
			if len(source.Paths) > 0 {
				var err error
				if paths, err = cleanPaths(source.Paths); err != nil {
					return source, "", err
				}
				for i := range paths {
					paths[i] = ":(literal)" + paths[i]
				}
			}
			args := append([]string{"-C", root, "status", "--porcelain", "--untracked-files=normal", "--"}, paths...)
			args = append(args, ":(exclude).mycelium/receipts")
			if source.AdapterFile != "" {
				args = append(args, ":(exclude,literal)"+source.AdapterFile)
			}
			dirty, err := git(ctx, args...).Output()
			if err != nil {
				return source, "", err
			}
			if len(dirty) != 0 {
				return source, "", errors.New("git HEAD source is dirty; commit it or explicitly allow_dirty")
			}
		}
		tree, err := git(ctx, "-C", root, "rev-parse", "--verify", "--end-of-options", source.Git+"^{tree}").Output()
		source.Git = strings.TrimSpace(string(tree))
		if err != nil {
			return source, "", err
		}
		if len(source.Paths) == 0 && source.AdapterFile == "" {
			return source, "git:" + source.Git, nil
		}
		if source.Paths, err = cleanPaths(source.Paths); err != nil {
			return source, "", err
		}
		entries, err := gitEntries(ctx, root, source)
		return source, "git-paths:" + digest(entries), err
	case source.Snapshot != "":
		ref, err := IdentifyPath(ctx, source.snapshotPath(root))
		return source, "snapshot:" + digest(ref), err
	}
	type entry struct {
		Ref  Ref
		Mode uint32
	}
	files := map[string]entry{}
	err := WalkSourceDirectory(ctx, root, source.Directory, func(name, path string, info os.FileInfo) error {
		if source.adapter(root, path) {
			return nil
		}
		ref, err := IdentifyPath(ctx, path)
		files[name] = entry{ref, uint32(info.Mode().Perm())}
		return err
	})
	return source, "directory:" + digest(files), err
}

// WalkSourceDirectory visits each regular file below directory, skipping
// .git and .mycelium/receipts and refusing anything else that is not a file.
func WalkSourceDirectory(ctx context.Context, root, directory string, visit func(name, path string, info os.FileInfo) error) error {
	if !filepath.IsAbs(directory) {
		directory = filepath.Join(root, directory)
	}
	return filepath.WalkDir(directory, func(path string, item os.DirEntry, err error) error {
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return err
		}
		name, err := filepath.Rel(directory, path)
		if err != nil {
			return err
		}
		if name == ".git" || name == filepath.Join(".mycelium", "receipts") {
			if item.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if item.IsDir() {
			return nil
		}
		info, err := item.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("source requires regular files")
		}
		return visit(filepath.ToSlash(name), path, info)
	})
}

func cleanPaths(paths []string) ([]string, error) {
	if paths == nil {
		return nil, nil
	}
	clean := make([]string, len(paths))
	for i, name := range paths {
		if clean[i] = strings.TrimSuffix(name, "/"); !PortablePath(clean[i]) {
			return nil, errors.New("source.paths requires clean relative paths")
		}
	}
	slices.Sort(clean)
	return slices.Compact(clean), nil
}

type gitEntry struct{ Name, Mode, Object string }

func gitEntries(ctx context.Context, root string, source Source) ([]gitEntry, error) {
	paths, err := cleanPaths(source.Paths)
	if err != nil {
		return nil, err
	}
	args := append([]string{"-C", root, "--literal-pathspecs", "ls-tree", "-r", "-z", "--full-tree", source.Git, "--"}, paths...)
	data, err := git(ctx, args...).Output()
	if err != nil {
		return nil, err
	}
	var entries []gitEntry
	for _, row := range bytes.Split(data, []byte{0}) {
		if len(row) == 0 {
			continue
		}
		header, name, ok := strings.Cut(string(row), "\t")
		fields := strings.Fields(header)
		if name == source.AdapterFile {
			continue
		}
		if !ok || len(fields) != 3 || fields[1] != "blob" || !SourceInputName(name) ||
			fields[0] != "100644" && fields[0] != "100755" && !(source.AdapterFile != "" && fields[0] == "120000") {
			return nil, errors.New("source.paths requires regular files")
		}
		entries = append(entries, gitEntry{name, fields[0], fields[2]})
	}
	for _, path := range paths {
		if !slices.ContainsFunc(entries, func(e gitEntry) bool { return e.Name == path || strings.HasPrefix(e.Name, path+"/") }) {
			return nil, errors.New("source path missing from committed tree")
		}
	}
	return entries, nil
}

// catGitBlobs reads the selected blobs directly, so archive attributes
// outside source.paths cannot change them and export-subst cannot inject a
// whole-tree ID.
func catGitBlobs(ctx context.Context, root string, entries []gitEntry, file func(string, int64, int64, io.Reader) error, link func(string, string) error) error {
	cmd := git(ctx, "-C", root, "cat-file", "--batch")
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		return err
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	r := bufio.NewReader(out)
	for _, entry := range entries {
		if _, err := fmt.Fprintln(in, entry.Object); err != nil {
			return err
		}
		header, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		fields := strings.Fields(header)
		if len(fields) != 3 || fields[0] != entry.Object || fields[1] != "blob" {
			return errors.New("unexpected Git blob")
		}
		size, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || size < 0 {
			return errors.New("invalid Git blob size")
		}
		if entry.Mode == "120000" {
			var target []byte
			if target, err = io.ReadAll(io.LimitReader(r, size)); err == nil {
				err = link(entry.Name, string(target))
			}
		} else {
			mode, _ := strconv.ParseInt(entry.Mode, 8, 64)
			err = file(entry.Name, mode, size, r)
		}
		if err != nil {
			return err
		}
		if newline, err := r.ReadByte(); err != nil || newline != '\n' {
			return errors.New("invalid Git blob boundary")
		}
	}
	in.Close()
	return cmd.Wait()
}

func digest(value any) string {
	data, _ := json.Marshal(value)
	return RefOf(data).SHA256
}

// ValidateSourceNames requires portable, unreserved names that stay distinct
// on case-insensitive, normalizing filesystems, and symlinks that resolve
// inside the source with nothing beneath them, so extraction stays inside.
func ValidateSourceNames(names map[string]bool, links map[string]string) error {
	key := func(name string) string { return norm.NFD.String(cases.Fold().String(name)) }
	folded, foldedLinks := map[string]bool{}, map[string]string{}
	for name := range names {
		k := key(name)
		if folded[k] || k == ".myce-source.tar" || k == ".myce-inputs" || strings.HasPrefix(k, ".myce-inputs/") {
			return errors.New("source contains filesystem aliases or reserved names")
		}
		folded[k] = true
	}
	for name, target := range links {
		foldedLinks[key(name)] = key(target)
	}
	for name := range folded {
		for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
			if _, ok := foldedLinks[dir]; ok {
				return errors.New("source entry " + name + " is beneath a symlink")
			}
		}
	}
	// Count every expansion, siblings included: a depth limit alone permits
	// exponential work and paths the OS cannot open.
	var resolve func(dir []string, target string, hops *int) ([]string, bool)
	resolve = func(dir []string, target string, hops *int) ([]string, bool) {
		path := slices.Clone(dir)
		for _, part := range strings.Split(target, "/") {
			switch part {
			case "", ".":
			case "..":
				if len(path) == 0 {
					return nil, false
				}
				path = path[:len(path)-1]
			default:
				path = append(path, part)
				if next, ok := foldedLinks[strings.Join(path, "/")]; ok {
					inside := false
					if *hops++; *hops <= 40 {
						path, inside = resolve(path[:len(path)-1], next, hops)
					}
					if !inside {
						return nil, false
					}
				}
			}
		}
		return path, true
	}
	for name, target := range foldedLinks {
		parts := strings.Split(name, "/")
		hops := 1
		if _, inside := resolve(parts[:len(parts)-1], target, &hops); !inside {
			return errors.New("source symlink " + name + " leaves the source tree")
		}
	}
	return nil
}
