package author

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Only explicit source bytes travel with a job: a Git tree (whole, or the
// listed paths), a directory, or an uncompressed tar snapshot. The frozen
// bundle is a tar with canonical headers, so equal sources freeze to equal
// bytes.

type offlineKey struct{}

// offline makes source Git refuse every transport (local smoke).
func offline(ctx context.Context) context.Context { return context.WithValue(ctx, offlineKey{}, true) }

func git(ctx context.Context, root string, args ...string) *exec.Cmd {
	argv := []string{"-C", root}
	if ctx.Value(offlineKey{}) != nil {
		argv = append(argv, "-c", "protocol.allow=never", "-c", "core.fsmonitor=false")
	}
	cmd := exec.CommandContext(ctx, "git", append(argv, args...)...)
	if ctx.Value(offlineKey{}) != nil {
		cmd.Env = append(os.Environ(), "GIT_ALLOW_PROTOCOL=", "GIT_NO_LAZY_FETCH=1")
	}
	return cmd
}

func (s source) valid() bool {
	modes := 0
	for _, m := range []string{s.Git, s.Directory, s.Snapshot} {
		if m != "" {
			modes++
		}
	}
	return modes == 1 && (s.Paths == nil || len(s.Paths) > 0 && s.Git != "")
}

func sourceDigest(v any) string {
	b, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// identifySource resolves the source and hashes it in place, before any
// staging: a repeat of an existing key needs no archive.
func identifySource(ctx context.Context, root string, s source) (source, string, error) {
	if !s.valid() {
		return s, "", errors.New("declare exactly one source")
	}
	switch {
	case s.Git != "":
		tree, err := git(ctx, root, "rev-parse", "--verify", "--end-of-options", s.Git+"^{tree}").Output()
		s.Git = strings.TrimSpace(string(tree))
		if err != nil {
			return s, "", err
		}
		if len(s.Paths) == 0 && s.AdapterFile == "" {
			return s, "git:" + s.Git, nil
		}
		if s.Paths, err = cleanPaths(s.Paths); err != nil {
			return s, "", err
		}
		entries, err := gitEntries(ctx, root, s)
		return s, "git-paths:" + sourceDigest(entries), err
	case s.Snapshot != "":
		ref, err := identifyFile(ctx, under(root, s.Snapshot))
		s.emptySnapshot = err == nil && ref.SizeBytes == 0
		return s, "snapshot:" + sourceDigest(ref), err
	}
	type file struct {
		Ref  contract.FileRef
		Mode uint32
	}
	files := map[string]file{}
	err := walkDirectory(ctx, root, s, func(name, p string, info os.FileInfo) error {
		ref, err := identifyFile(ctx, p)
		files[name] = file{ref, uint32(info.Mode().Perm())}
		return err
	})
	return s, "directory:" + sourceDigest(files), err
}

func under(root, p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(root, p)
}

// walkDirectory visits the regular files of a directory source, skipping
// .git, the receipts folder and the adapter file itself.
func walkDirectory(ctx context.Context, root string, s source, visit func(name, path string, info os.FileInfo) error) error {
	dir := under(root, s.Directory)
	adapter := ""
	if s.AdapterFile != "" {
		adapter = filepath.Clean(filepath.Join(root, s.AdapterFile))
	}
	return filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		name, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		if name == ".git" || name == filepath.Join(".mycelium", "receipts") || d.IsDir() && returnStaging(p) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || filepath.Clean(p) == adapter {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("source requires regular files")
		}
		return visit(filepath.ToSlash(name), p, info)
	})
}

func cleanPaths(paths []string) ([]string, error) {
	if paths == nil {
		return nil, nil
	}
	out := make([]string, len(paths))
	for i, name := range paths {
		name = strings.TrimSuffix(name, "/")
		if !portable(name) {
			return nil, errors.New("source.paths requires clean relative paths")
		}
		out[i] = name
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

type gitEntry struct {
	Name, Mode, Object string
}

func gitEntries(ctx context.Context, root string, s source) ([]gitEntry, error) {
	paths, err := cleanPaths(s.Paths)
	if err != nil {
		return nil, err
	}
	out, err := git(ctx, root, append([]string{"--literal-pathspecs", "ls-tree", "-r", "-z", "--full-tree", s.Git, "--"}, paths...)...).Output()
	if err != nil {
		return nil, err
	}
	var entries []gitEntry
	for _, row := range bytes.Split(out, []byte{0}) {
		if len(row) == 0 {
			continue
		}
		header, name, ok := strings.Cut(string(row), "\t")
		f := strings.Fields(header)
		if name == s.AdapterFile {
			continue
		}
		if !ok || len(f) != 3 || f[1] != "blob" || (f[0] != "100644" && f[0] != "100755" && !(s.AdapterFile != "" && f[0] == "120000")) || !inputName(name) {
			return nil, errors.New("source.paths requires regular files")
		}
		entries = append(entries, gitEntry{name, f[0], f[2]})
	}
	for _, p := range paths {
		if !slices.ContainsFunc(entries, func(e gitEntry) bool { return e.Name == p || strings.HasPrefix(e.Name, p+"/") }) {
			return nil, errors.New("source.paths names " + p + ", which isn't in the project or is ignored by Git")
		}
	}
	return entries, nil
}

// bundle writes canonical tar headers and refuses repeated or unsafe names.
type bundle struct {
	parts *parts
	tw    *tar.Writer
	names map[string]bool
	links map[string]string
}

func (b *bundle) name(n string) (string, error) {
	n = strings.TrimPrefix(n, "./")
	if myceConfig(n) {
		return "", errMyceConfig
	}
	if !inputName(n) {
		return "", errors.New("source requires clean relative file names")
	}
	if b.names[n] {
		return "", errors.New("source repeats a file name")
	}
	b.names[n] = true
	return n, nil
}

func (b *bundle) file(n string, mode, size int64, r io.Reader) error {
	n, err := b.name(n)
	if err != nil {
		return err
	}
	return b.writeFile(n, mode, size, r)
}

func (b *bundle) writeFile(n string, mode, size int64, r io.Reader) error {
	if err := b.parts.next(b.tw, n, size); err != nil {
		return err
	}
	if err := b.tw.WriteHeader(&tar.Header{Name: n, Mode: mode & 0777, Size: size, Typeflag: tar.TypeReg}); err != nil {
		return err
	}
	_, err := io.CopyN(b.tw, r, size)
	return err
}

func (b *bundle) link(n, target string) error {
	n, err := b.name(n)
	if err != nil {
		return err
	}
	if target == "" || filepath.IsAbs(target) || strings.ContainsAny(target, "\\\x00\r\n") {
		return errors.New("source symlink target must be relative")
	}
	b.links[n] = target
	if err = b.parts.next(b.tw, n, 0); err != nil {
		return err
	}
	return b.tw.WriteHeader(&tar.Header{Name: n, Mode: 0777, Linkname: target, Typeflag: tar.TypeSymlink})
}

// nextSourceFile checks exactly what will be uploaded, including settings
// exported by Git. Only settings files need their contents inspected.
func (pl *plan) nextSourceFile(tr *tar.Reader) (*tar.Header, error) {
	for {
		h, err := tr.Next()
		if err != nil {
			return nil, err
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue // names the parts, not a file
		}
		why := "looks like a credential"
		if !credentialFile(h.Name) {
			if !settingsFile.MatchString(h.Name) || h.Typeflag != tar.TypeReg {
				return h, nil
			}
			data, err := io.ReadAll(io.LimitReader(tr, maxDocument))
			if err != nil || !secretSetting(data) {
				return h, err
			}
			why = "holds a password or token"
		}
		action := "Remove it from the source."
		if pl.Source.Git != "" && len(pl.Source.Paths) == 0 {
			action = "Add `/" + h.Name + " export-ignore` to .gitattributes."
		}
		if pl.discovery == nil {
			action += " For a harmless fixture, add it back with --input DEST=PATH."
		}
		return nil, fmt.Errorf("nothing was sent: %s %s. %s", h.Name, why, action)
	}
}

// Portable commands check files during discovery. Saved entries and
// pending uploads from older clients need the same check without discovery.
func (pl *plan) checkSource(stage string, source contract.FileManifest) error {
	f, done, err := openSource(stage, source)
	if err != nil {
		return err
	}
	defer done()
	tr := tar.NewReader(f)
	for {
		_, err := pl.nextSourceFile(tr)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return refusal(64, "entry_source_invalid: "+err.Error())
		}
	}
}

func (pl *plan) writeSource(ctx context.Context, stage, cache string) (contract.FileManifest, map[string]bool, []int, error) {
	root, s := pl.root, pl.Source
	if !s.valid() {
		return nil, nil, nil, errors.New("source requires exactly one of git, directory or snapshot (uncompressed tar)")
	}
	out, err := newParts(stage, cache)
	if err != nil {
		return nil, nil, nil, err
	}
	b := &bundle{parts: out, tw: tar.NewWriter(out), names: map[string]bool{}, links: map[string]string{}}
	switch {
	case s.Git != "" && len(s.Paths) > 0:
		var entries []gitEntry
		if entries, err = gitEntries(ctx, root, s); err == nil {
			err = catBlobs(ctx, root, entries, b)
		}
	case s.Directory != "":
		err = walkDirectory(ctx, root, s, func(name, p string, info os.FileInfo) error {
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			defer f.Close()
			return b.file(name, int64(info.Mode().Perm()), info.Size(), f)
		})
	case s.Git != "":
		err = archiveTree(ctx, root, stage, s, b)
	default:
		var f *os.File
		if f, err = os.Open(under(root, s.Snapshot)); err == nil {
			err = copyTar(f, s, b)
			f.Close()
		}
	}
	if err == nil {
		var inputs map[string]string
		if pl.discovery != nil {
			inputs = pl.Inputs
		}
		err = validNames(b.names, b.links, inputs)
		if err == nil && len(inputs) != 0 && pl.discovery.suite.git {
			names := slices.Sorted(maps.Keys(inputs))
			if _, pathspec := gitCheckoutParts(names); pathspec != "" {
				// This reserved entry is generated after checking all caller paths.
				err = b.writeFile(gitPathspecName, 0600, int64(len(pathspec)), strings.NewReader(pathspec))
			}
		}
	}
	ref, ferr := out.finish(b.tw)
	if err = errors.Join(err, ferr); err != nil {
		return nil, nil, nil, err
	}
	out.refs[contract.SourceBundle] = ref
	return out.refs, b.names, out.changed, nil
}

// Archive from a bare Git directory that shares only the object database.
// Its attributes come from the archived tree, without checkout or user overrides.
func archiveTree(ctx context.Context, root, stage string, s source, b *bundle) error {
	info, err := git(ctx, root, "rev-parse", "--show-object-format", "--path-format=absolute", "--git-path", "objects").Output()
	format, objects, ok := strings.Cut(strings.TrimRight(string(info), "\r\n"), "\n")
	if err != nil || !ok || !filepath.IsAbs(objects) {
		return errors.New("cannot locate Git objects for the archive")
	}
	repo := filepath.Join(stage, "archive.git")
	env := slices.DeleteFunc(git(ctx, root).Environ(), func(v string) bool {
		key, _, _ := strings.Cut(v, "=")
		switch strings.ToUpper(key) {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY", "GIT_INDEX_FILE",
			"GIT_CONFIG", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS", "GIT_ATTR_SOURCE":
			return true
		}
		return false
	})
	env = append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_ATTR_NOSYSTEM=1")
	init := git(ctx, stage, "init", "--quiet", "--bare", "--template=", "--object-format="+strings.TrimSpace(format), repo)
	init.Env = env
	if err := init.Run(); err != nil {
		return err
	}
	defer os.RemoveAll(repo)
	cmd := git(ctx, stage, "--no-replace-objects", "--git-dir="+repo, "-c", "core.attributesFile="+os.DevNull, "archive", "--format=tar", s.Git)
	cmd.Env = append(env, "GIT_OBJECT_DIRECTORY="+objects)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	err = copyTar(pipe, s, b)
	if err != nil {
		pipe.Close()
	}
	return errors.Join(err, cmd.Wait())
}

func copyTar(in io.Reader, s source, b *bundle) error {
	tr := tar.NewReader(in)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch {
		case h.Typeflag == tar.TypeDir || h.Typeflag == tar.TypeXGlobalHeader:
		case s.AdapterFile != "" && strings.TrimPrefix(h.Name, "./") == s.AdapterFile:
		case h.Typeflag == tar.TypeSymlink:
			err = b.link(h.Name, h.Linkname)
		case h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA: //nolint:staticcheck // old archives use RegA
			err = errors.New("source snapshot cannot contain hardlinks or special files")
		default:
			err = b.file(h.Name, h.Mode, h.Size, tr)
		}
		if err != nil {
			return err
		}
	}
	_, err := io.Copy(io.Discard, in)
	return err
}

// catBlobs reads the selected blobs directly, so archive attributes outside
// source.paths can't change the selected bytes.
func catBlobs(ctx context.Context, root string, entries []gitEntry, b *bundle) error {
	cmd := git(ctx, root, "cat-file", "--batch")
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	r := bufio.NewReader(out)
	for _, e := range entries {
		if _, err = fmt.Fprintln(in, e.Object); err != nil {
			return err
		}
		header, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		f := strings.Fields(header)
		if len(f) != 3 || f[0] != e.Object || f[1] != "blob" {
			return errors.New("unexpected Git blob")
		}
		size, err := strconv.ParseInt(f[2], 10, 64)
		if err != nil || size < 0 {
			return errors.New("invalid Git blob size")
		}
		if e.Mode == "120000" {
			target, err := io.ReadAll(io.LimitReader(r, size))
			if err == nil {
				err = b.link(e.Name, string(target))
			}
			if err != nil {
				return err
			}
		} else {
			mode, _ := strconv.ParseInt(e.Mode, 8, 64)
			if err = b.file(e.Name, mode, size, r); err != nil {
				return err
			}
		}
		if nl, err := r.ReadByte(); err != nil || nl != '\n' {
			return errors.New("invalid Git blob boundary")
		}
	}
	in.Close()
	return cmd.Wait()
}

var errInputOverlap = errors.New("choose a separate --input destination outside frozen files, other inputs and reserved .myce- names")

// validNames refuses names that alias on a case-insensitive or decomposing
// filesystem, entries beneath a symlink, and symlinks leaving the tree.
func validNames(names map[string]bool, links, inputs map[string]string) error {
	key := func(n string) string { return norm.NFD.String(cases.Fold().String(n)) }
	folded, flinks := map[string]bool{}, map[string]string{}
	for n := range names {
		k := key(n)
		if folded[k] || contract.SourcePart(k) || k == ".myce-inputs" || strings.HasPrefix(k, ".myce-inputs/") {
			return errors.New("source contains filesystem aliases or reserved names")
		}
		folded[k] = true
	}
	// The worker writes inputs into the same tree after unpacking the source.
	// Check portable destinations together before uploading either.
	for n := range inputs {
		k := key(n)
		if _, exists := folded[k]; exists || strings.HasPrefix(k, ".myce-") {
			return errInputOverlap
		}
		folded[k] = false // input, not a source entry
	}
	for n, t := range links {
		flinks[key(n)] = key(t)
	}
	for n, source := range folded {
		for dir := filepath.Dir(n); dir != "."; dir = filepath.Dir(dir) {
			if parentSource, exists := folded[dir]; exists && (!source || !parentSource) {
				return errInputOverlap
			}
			if _, ok := flinks[dir]; ok {
				return errors.New("source entry " + n + " is beneath a symlink")
			}
		}
	}
	var resolve func(dir []string, target string, hops *int) bool
	resolve = func(dir []string, target string, hops *int) bool {
		p := slices.Clone(dir)
		for _, part := range strings.Split(target, "/") {
			switch part {
			case "", ".":
			case "..":
				if len(p) == 0 {
					return false
				}
				p = p[:len(p)-1]
			default:
				p = append(p, part)
				if next, ok := flinks[strings.Join(p, "/")]; ok {
					if *hops++; *hops > 40 || !resolve(p[:len(p)-1], next, hops) {
						return false
					}
				}
			}
		}
		return true
	}
	for n, t := range flinks {
		parts := strings.Split(n, "/")
		hops := 1
		if !resolve(parts[:len(parts)-1], t, &hops) {
			return errors.New("source symlink " + n + " leaves the source tree")
		}
	}
	return nil
}

// The caller's local authority must stay out of both a preview and a job.
var errMyceConfig = errors.New("keep Mycelium credentials out of source and inputs")

func myceConfig(name string) bool {
	return strings.Contains("/"+strings.ToLower(filepath.ToSlash(name)), "/.config/myce/")
}

// identifyFile hashes a regular file; its parent may be reached by symlink.
func identifyFile(ctx context.Context, p string) (contract.FileRef, error) {
	f, err := openRegular(p)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return hashReader(ctx, f)
}

func openRegular(p string) (*os.File, error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(p))
	if err != nil {
		return nil, err
	}
	full := filepath.Join(parent, filepath.Base(p))
	if myceConfig(p) || myceConfig(full) {
		return nil, errMyceConfig
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("file must be regular")
	}
	f, err := os.Open(full)
	if err != nil {
		return nil, err
	}
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		f.Close()
		return nil, errors.Join(err, errChanged)
	}
	return f, nil
}

func hashReader(ctx context.Context, r io.Reader) (contract.FileRef, error) {
	h := sha256.New()
	n, err := io.Copy(h, readerCtx{ctx, r})
	return contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}, err
}

type readerCtx struct {
	ctx context.Context
	r   io.Reader
}

func (r readerCtx) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// copyVerified freezes an identified file at a new private path and verifies
// the staged bytes. Clone the opened inode to avoid resolving its name again.
func copyVerified(ctx context.Context, p, dest string, want contract.FileRef) error {
	in, err := openRegular(p)
	if err != nil {
		return err
	}
	defer in.Close()
	if localfs.CloneFile(in, dest) == nil {
		err = verifyClone(ctx, dest, want)
		if err == nil {
			return nil
		}
		if rm := os.Remove(dest); rm != nil || errors.Is(err, errChanged) || ctx.Err() != nil {
			return errors.Join(err, rm)
		}
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = verifyInput(ctx, io.TeeReader(in, out), want)
	if err = errors.Join(err, out.Sync(), out.Close()); err != nil {
		return errors.Join(err, os.Remove(dest))
	}
	return nil
}

func verifyClone(ctx context.Context, dest string, want contract.FileRef) error {
	if err := os.Chmod(dest, 0600); err != nil {
		return err
	}
	f, err := os.OpenFile(dest, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(verifyInput(ctx, f, want), f.Sync(), f.Close())
}

func verifyInput(ctx context.Context, r io.Reader, want contract.FileRef) error {
	got, err := hashReader(ctx, r)
	if err == nil && got != want {
		return errChanged
	}
	return err
}

var errChanged = errors.New("file changed while freezing")
