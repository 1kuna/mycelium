package author

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// WrittenFiles holds the files returned by a project command,
// whether it passed or failed.
const WrittenFiles = ".mycelium-files.tar"

const leftFile = ".myce-left"

// In 5,000 jobs, 44 of 2,639 runs with named outputs (1.7%) returned
// over 100 MiB extra, accounting for 98% of extra bytes (45.7 of 46.7 GiB).
// The 99th percentile was 149 MiB. Without names, 15 of 612 crossed 100 MiB.
const ExtraMiB = 100

// ShortListLength bounds both CLI lists and notices stored in the archive.
const ShortListLength = 5

//go:embed return_sizes.py
var returnSizes string

var notPlain = regexp.MustCompile(`[^A-Za-z0-9_./-]`)
var plainGlob = regexp.MustCompile(`^[A-Za-z0-9_./*?\[\]-]+$`)

// returnFiles gathers edits and new files outside ignored paths, plus the
// ignored places in keep. Named places and edits bypass size selection. The
// job's own repository may hold the caller's sources, so this one is separate.
//
// makes are folders that are empty for the job, as Git leaves them out.
func returnFiles(command, keep, makes, outputs []string) []string {
	var places, prune, folders, declared strings.Builder
	for _, name := range outputs {
		declared.WriteString(" '" + strings.ReplaceAll(name, "'", `'\''`) + "'")
	}
	for _, name := range makes {
		folders.WriteString(" ./'" + strings.ReplaceAll(name, "'", `'\''`) + "'")
	}
	for _, name := range keep {
		quote := "'" + strings.ReplaceAll(name, "'", `'\''`) + "'"
		// This one sits inside a script that is quoted itself.
		prune.WriteString(" -path ./" + strings.ReplaceAll(notPlain.ReplaceAllString(name, `\$0`), "'", `'\''`) + " -prune -o")
		if plainGlob.MatchString(name) {
			quote = name
		}
		places.WriteString(" ./" + quote)
	}
	collect := ""
	if places.Len() > 0 {
		collect = "find" + places.String() + " " + returnCaches + " -prune -o -type f -cnewer .myce-start -print0"
	}
	return append([]string{"sh", "-c", fmt.Sprintf(returnScript, folders.String(), len(outputs), collect, prune.String(), ExtraMiB<<20, ShortListLength, declared.String(), returnSizes), "myce-files"}, command...)
}

const returnCaches = `-type d \( -name __pycache__ -o -name node_modules -o -exec test -e {}/CACHEDIR.TAG \; -o -exec test -e {}/pyvenv.cfg \; \)`

// File times move in steps of a few milliseconds, so the command starts only
// once a new file would look newer than the mark.
//
// A stop signals the whole process group, so the command gets it too and this
// shell only has to outlive it.
const returnScript = findGit + `mkdir -p .%s || exit
myce_list() { GIT_DIR="$myce_repo/.git" GIT_WORK_TREE=. "$myce_git" ls-files -z -o "$@" -x '.myce-*' -x ` + WrittenFiles + ` -x __pycache__ -x node_modules -x .DS_Store; }
myce_repo=$(mktemp -d "${TMPDIR:-/tmp}/myce-files.XXXXXX") && "$myce_git" init -q "$myce_repo" || exit
myce_measure=yes
if [ %d -gt 0 ]; then myce_list > "$myce_repo/before" || myce_measure=no; fi
: > .myce-start || exit
while :; do
	: > .myce-tick || exit
	newer=$(find .myce-tick -cnewer .myce-start) || exit
	[ -z "$newer" ] || break
done
trap : TERM INT HUP
"$@"
code=$?
myce_collect() {
	{
		myce_list --exclude-standard | xargs -0 sh -c '[ $# = 0 ] && exit; for f; do set -- "$@" "./$f"; shift; done; find "$@" -prune -type f -cnewer .myce-start -print0' sh
		%s
	} 2>/dev/null | LC_ALL=C sort -zu > "$myce_repo/list" || return 1
	GIT_DIR="$myce_repo/.git" GIT_WORK_TREE=. "$myce_git" ls-files -z -o -i --exclude-standard --directory | xargs -0 sh -c 'for f; do
		case "/$f" in /.myce-*|*/__pycache__/|*/node_modules/|*.pyc|*/.DS_Store) continue ;; esac
		[ -z "$(find "./${f%%/}"%s ` + returnCaches + ` -prune -o -type f -cnewer .myce-start -print | head -n 1)" ] || printf "%%s\n" "$f"
	done' sh > .myce-left 2>/dev/null
	# A launcher may be present without a working interpreter. Probe each
	# PATH entry in isolation and publish only a completed selection.
	(
		[ "$myce_measure" = yes ] || exit 1
		set -f
		IFS=:
		for dir in $PATH; do
			py="$dir/python3"
			[ -x "$py" ] && "$py" -I -S -c 'import fnmatch, shlex, sys; sys.exit(sys.version_info < (3, 6))' >/dev/null || continue
			exec "$py" -I -S - "$myce_repo" "$code" %d %d%s <<'MYCE_SIZES'
%s
MYCE_SIZES
		done
	) >/dev/null 2>&1
	list="$myce_repo/list"
	if notes=$(cat "$myce_repo/complete" 2>/dev/null); then
		[ ! -f "$myce_repo/selected" ] || list="$myce_repo/selected"
	else
		notes='Could not check result sizes. Returning all project files.'
	fi
	if [ -n "$notes" ]; then
		while IFS= read -r note; do
			printf 'myce: %%s\n' "$note" >&2
			printf '/myce/%%s\n' "$note" >> .myce-left || return 1
		done <<MYCE_NOTES
$notes
MYCE_NOTES
	fi
	COPYFILE_DISABLE=1 tar -cf ` + WrittenFiles + ` --null -T "$list" .myce-left
}
myce_collect || { echo 'myce: could not collect the files the command wrote' >&2; [ "$code" != 0 ] || code=1; }
trap - TERM INT HUP
[ "$code" -le 128 ] || kill -"$((code - 128))" $$ 2>/dev/null
exit "$code"`

// Unpack writes the files a command left into dir. left contains ignored
// paths and size notices tagged with /myce/ for newer clients.
func Unpack(archive, dir string) (names, left []string, err error) {
	f, err := os.Open(archive)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	return unpack(f, dir)
}

func unpack(f io.Reader, dir string) (names, left []string, err error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	tr := tar.NewReader(f)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return names, left, nil
		}
		if err != nil {
			return names, left, err
		}
		name := path.Clean(h.Name)
		if name == leftFile {
			for lines := bufio.NewScanner(tr); lines.Scan(); {
				left = append(left, lines.Text())
			}
			continue
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeLink {
			continue
		}
		if !filepath.IsLocal(name) || strings.HasPrefix(name, ".git/") {
			continue
		}
		if err := unpackFile(root, name, h, tr); err != nil {
			return names, left, err
		}
		names = append(names, name)
	}
}

func unpackFile(root *os.Root, name string, h *tar.Header, data io.Reader) (err error) {
	if h.Typeflag == tar.TypeLink { // a second name for a file above
		first, openErr := root.Open(path.Clean(h.Linkname))
		if openErr != nil {
			return openErr
		}
		defer func() { err = errors.Join(err, first.Close()) }()
		data = first
	}
	if err := root.MkdirAll(path.Dir(name), 0755); err != nil {
		return err
	}
	// A valid archive digest does not prove that the tar member is complete.
	// Publish only after copying it, preserving an earlier result on error.
	tmp := path.Join(path.Dir(name), ".myce-unpack-"+rand.Text())
	out, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fs.FileMode(h.Mode)&0777|0400)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = io.Copy(out, data)
	if err := errors.Join(err, out.Close()); err != nil {
		return err
	}
	return root.Rename(tmp, name)
}

// Landed says where a job's files went.
type Landed struct {
	Files []string // where the command wrote them
	Aside []string // under Dir, because the copy here is someone's edit or trials disagree
	// Locked are under Dir too, because the place here can't be written.
	Locked  []string
	Earlier []string // put back by an earlier call, and left as they are now
	Dir     string
	Left    []string // ignored paths and size notices from Unpack
}

// landing is the last file put in one place. A later run may replace it, as
// it would when run here. asked is when that run was requested.
type landing struct {
	SHA256 string    `json:"sha256"`
	Asked  time.Time `json:"asked"`
}

// Land puts the files a job wrote where the command would have written them
// here. archives are keyed by trial, or by "" for a single command. It never
// replaces an edit, or the result of a run requested later. A file it put back
// once stays as it is now, unless again says the caller wants it anew.
func Land(ctx context.Context, id string, archives map[string]string, again bool) (l Landed, err error) {
	streams := Archives{}
	for key, file := range archives {
		streams[key] = func(dst io.Writer) error {
			f, err := os.Open(file)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = io.Copy(dst, f)
			return err
		}
	}
	return Receive(ctx, id, streams, "", again)
}

// Archives maps trial keys to downloads that verify the entire stream.
type Archives map[string]func(io.Writer) error

// Receive extracts every trial outside the working tree. A failed
// transfer must not replace even an earlier trial or a previous conflict copy.
func Receive(ctx context.Context, id string, archives Archives, out string, again bool) (l Landed, err error) {
	var r *receipt
	base := out
	if out == "" {
		r = jobReceipt(id)
		if r == nil {
			return l, errors.New("this checkout didn't submit " + id)
		}
		base = filepath.Join(r.root, ".mycelium", "results")
		if err := ownFolder(base); err != nil {
			return l, err
		}
	} else if err := os.MkdirAll(base, 0700); err != nil {
		return l, err
	}
	// Git metadata cannot enter a worktree snapshot, even through git add -A.
	// Outside a checkout keep unverified files in the system temp directory.
	parent := os.TempDir()
	if gitDir, e := git(ctx, base, "rev-parse", "--absolute-git-dir").Output(); e == nil {
		parent = strings.TrimSuffix(string(gitDir), "\n")
	}
	stage, err := os.MkdirTemp(parent, "myce-return-")
	if err != nil {
		// TMPDIR may be missing, and Git metadata may be read-only.
		// Keep the fallback outside the output directory as well.
		if cache, e := os.UserCacheDir(); e == nil && os.MkdirAll(cache, 0700) == nil {
			stage, err = os.MkdirTemp(cache, "myce-return-")
		}
	}
	if err != nil {
		return l, err
	}
	defer os.RemoveAll(stage)
	writers := map[string][]string{}
	for _, key := range slices.Sorted(maps.Keys(archives)) {
		if key != "" && !filepath.IsLocal(key) {
			return l, errors.New("invalid trial name")
		}
		names, left, err := extract(archives[key], filepath.Join(stage, key))
		if err != nil {
			return l, err
		}
		for _, name := range names {
			if !slices.Contains(writers[name], key) {
				writers[name] = append(writers[name], key)
			}
		}
		l.Left = append(l.Left, left...)
	}
	slices.Sort(l.Left)
	l.Left = slices.Compact(l.Left)
	if out != "" {
		if err := publishReturns(stage, out, writers); err != nil {
			return l, err
		}
		for name, keys := range writers {
			for _, key := range keys {
				l.Files = append(l.Files, path.Join(filepath.ToSlash(out), key, name))
			}
		}
		slices.Sort(l.Files)
		return l, nil
	}
	root, results := r.root, base
	l.Dir = filepath.Join(results, id)
	unlock, err := lockCheckout(ctx, filepath.Join(results, "land.lock"), nil, "", id)
	if err != nil {
		return l, err
	}
	defer unlock()
	record := filepath.Join(results, "landed.json")
	landed := map[string]landing{}
	if err := readJSON(record, &landed); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return l, err
	}
	own := filepath.Join(r.dir, "landed.json")
	done := map[string]string{} // name -> SHA-256 of what this job put back
	if err := readJSON(own, &done); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return l, err
	}
	defer func() { err = errors.Join(err, writeJSON(record, landed), writeJSON(own, done)) }()
	if err := os.RemoveAll(l.Dir); err != nil {
		return l, err
	}
	if err := os.Rename(stage, l.Dir); err != nil {
		if err := os.Mkdir(l.Dir, 0700); err != nil {
			return l, err
		}
		if err := publishReturns(stage, l.Dir, writers); err != nil {
			return l, err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(writers)) {
		keys := writers[name]
		first := filepath.Join(l.Dir, keys[0], name)
		ref, err := identifyFile(ctx, first)
		if err != nil {
			return l, err
		}
		agree := true
		for _, key := range keys[1:] {
			other, err := identifyFile(ctx, filepath.Join(l.Dir, key, name))
			if err != nil {
				return l, err
			}
			agree = agree && other == ref
		}
		home := r.Source.home(name)
		drop := func(keys []string) error {
			for _, key := range keys {
				if err := os.Remove(filepath.Join(l.Dir, key, name)); err != nil {
					return err
				}
			}
			return nil
		}
		if agree && !again && done[name] == ref.SHA256 {
			l.Earlier = append(l.Earlier, home)
			if err := drop(keys); err != nil {
				return l, err
			}
			continue
		}
		target := under(root, home)
		if real, err := filepath.EvalSymlinks(target); err == nil {
			target = real // write through a link, as the command would
		}
		aside := &l.Aside
		same := false
		last := landed[home]
		if agree {
			agree, same, err = r.replaces(ctx, name, home, target, ref, last)
			if errors.Is(err, fs.ErrPermission) {
				agree, aside = false, &l.Locked
			} else if err != nil {
				return l, err
			}
		}
		if agree && !same {
			opened, err := true, os.MkdirAll(filepath.Dir(target), 0755)
			if err == nil {
				opened, err = put(first, target)
			}
			if !opened || errors.Is(err, fs.ErrPermission) {
				agree, aside = false, &l.Locked
			} else if err != nil {
				return l, err
			}
		}
		if !agree {
			for _, key := range keys {
				*aside = append(*aside, path.Join(key, name))
			}
			continue
		}
		// An older run with identical output must not lower the timestamp
		// that protects those bytes from other late results.
		if !same || last.SHA256 != ref.SHA256 || !r.asked.Before(last.Asked) {
			landed[home] = landing{ref.SHA256, r.asked}
		}
		done[name] = ref.SHA256
		if !same {
			keys = keys[1:]
		}
		if err := drop(keys); err != nil {
			return l, err
		}
		l.Files = append(l.Files, home)
	}
	return l, removeEmpty(l.Dir)
}

// Move the verified tree under the destination so os.Root confines each
// rename. The destination or a nested mount can be on a different volume.
// In that case unpackFile copies beside the target before renaming.
func publishReturns(stage, out string, writers map[string][]string) error {
	dest, err := os.OpenRoot(out)
	if err != nil {
		return err
	}
	defer dest.Close()
	local := ".myce-verified-" + rand.Text()
	if moved := filepath.Join(out, local); os.Rename(stage, moved) == nil {
		stage = moved
		defer os.RemoveAll(stage)
	} else {
		local = ""
	}
	for name, keys := range writers {
		for _, key := range keys {
			rel := filepath.Join(key, name)
			if err := dest.MkdirAll(filepath.Dir(rel), 0755); err != nil {
				return err
			}
			if local != "" && dest.Rename(filepath.Join(local, rel), rel) == nil {
				continue
			}
			if err := copyReturn(filepath.Join(stage, rel), dest, rel); err != nil {
				return err
			}
		}
	}
	return nil
}

func copyReturn(from string, dest *os.Root, rel string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	return unpackFile(dest, filepath.ToSlash(rel), &tar.Header{Mode: int64(info.Mode().Perm())}, in)
}

// home is where a file in the job belongs on this machine.
func (s *Sent) home(name string) string {
	for at := name; at != "."; at = path.Dir(at) {
		if home := s.Homes[at]; home != "" {
			return filepath.Join(home, filepath.FromSlash(strings.TrimPrefix(name[len(at):], "/")))
		}
	}
	return filepath.FromSlash(name)
}

// replaces reports that the copy here may give way: it is missing, already
// the same, what the job started from, or an earlier run's result. same means
// there is nothing to write.
func (r *receipt) replaces(ctx context.Context, name, home, target string, written fileRef, last landing) (ok, same bool, err error) {
	info, err := os.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		return true, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if !info.Mode().IsRegular() {
		return false, false, nil
	}
	local, err := identifyFile(ctx, target)
	if err != nil || local == written {
		return err == nil, err == nil, err
	}
	if last.SHA256 == local.SHA256 {
		return !r.asked.Before(last.Asked), false, nil
	}
	if sent, ok := r.Spec.Files[name]; ok {
		return sent.SHA256 == local.SHA256, false, nil
	}
	if home != filepath.FromSlash(name) {
		return false, false, nil
	}
	blob, err := git(ctx, ".", "rev-parse", "--verify", "-q", r.Source.Tree+":"+name).Output()
	if err != nil {
		return false, false, nil // the job never had it
	}
	now, err := git(ctx, ".", "hash-object", "--", target).Output()
	return string(now) == string(blob), false, err
}

// put leaves from's bytes at to, as writing them there would: a file already
// there keeps its mode and its links. opened is false when to isn't writable.
func put(from, to string) (opened bool, err error) {
	if _, err := os.Lstat(to); errors.Is(err, fs.ErrNotExist) {
		if os.Rename(from, to) == nil {
			return true, nil
		}
		dir, err := os.OpenRoot(filepath.Dir(to))
		if err != nil {
			return false, err
		}
		defer dir.Close()
		if err := copyReturn(from, dir, filepath.Base(to)); err != nil {
			return true, err
		}
		return true, os.Remove(from)
	}
	in, err := os.Open(from)
	if err != nil {
		return true, err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return true, err
	}
	out, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return false, err
	}
	_, err = io.Copy(out, in)
	if err = errors.Join(err, out.Close()); err != nil {
		return true, err
	}
	return true, os.Remove(from)
}

// ownFolder makes a folder in the project that Git ignores without the
// project having to say so.
func ownFolder(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".gitignore"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = f.WriteString("*\n")
	return errors.Join(err, f.Close())
}

func removeEmpty(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			if err := removeEmpty(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	if entries, err = os.ReadDir(dir); err != nil || len(entries) > 0 {
		return err
	}
	return os.Remove(dir)
}

// A tar end marker can precede padding. Drain through EOF to get the
// downloader's verification result, and join it even on an unpack error.
func extract(download func(io.Writer) error, dir string) ([]string, []string, error) {
	in, out := io.Pipe()
	done := make(chan error, 1)
	go func() { err := download(out); out.CloseWithError(err); done <- err }()
	names, left, err := unpack(in, dir)
	if err == nil {
		_, err = io.Copy(io.Discard, in)
	}
	in.CloseWithError(err)
	if transfer := <-done; transfer != nil {
		return nil, nil, transfer
	}
	return names, left, err
}
