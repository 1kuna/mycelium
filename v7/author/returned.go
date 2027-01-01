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
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// WrittenFiles holds the files returned by a project command,
// whether it passed or failed.
const WrittenFiles = contract.WrittenFiles

const leftFile = ".myce-left"

const putPrefix = ".myce-put-"
const putMarker = "# myce return\n*\n"

// In 5,000 jobs, 44 of 2,639 runs with named outputs (1.7%) returned
// over 100 MiB extra, accounting for 98% of extra bytes (45.7 of 46.7 GiB).
// The 99th percentile was 149 MiB. Without names, 15 of 612 crossed 100 MiB.
const ExtraMiB = 100

// ShortListLength bounds both CLI lists and notices stored in the archive.
const ShortListLength = 5

// ErrReturnedPathCollision means distinct returned files cannot share a destination.
var ErrReturnedPathCollision = errors.New("use an output folder on a filesystem that distinguishes both names")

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

// ReturnedArchiveCollision identifies the piece whose result archive collided.
type ReturnedArchiveCollision struct {
	Piece string
	Err   error
}

func (e *ReturnedArchiveCollision) Error() string { return e.Err.Error() }
func (e *ReturnedArchiveCollision) Unwrap() error { return e.Err }

const returnCaches = `-type d \( -name __pycache__ -o -name node_modules -o -exec test -e {}/CACHEDIR.TAG \; -o -exec test -e {}/pyvenv.cfg \; \)`

// File times move in steps of a few milliseconds, so the command starts only
// once a new file would look newer than the mark.
//
// A stop signals the whole process group. Record signals delivered to this
// shell so it can collect files before reporting them. A child's numeric
// status alone cannot distinguish an explicit exit from a signal.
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
myce_signal=
trap 'myce_signal=TERM' TERM
trap 'myce_signal=INT' INT
trap 'myce_signal=HUP' HUP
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
[ -z "$myce_signal" ] || kill -"$myce_signal" "$$" 2>/dev/null
exit "$code"`

// Unpack writes the files a command left into dir. left contains ignored
// paths and size notices tagged with /myce/ for newer clients.
func Unpack(archive, dir string) (names, left []string, err error) {
	f, err := os.Open(archive)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	tr := tar.NewReader(f)
	type member struct {
		name string
		info fs.FileInfo
	}
	written := map[returnedFileStamp][]member{}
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
		info, err := root.Lstat(name)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return names, left, err
		}
		var prior string
		var key returnedFileStamp
		oldIndex := -1
		if info != nil && info.Mode().IsRegular() {
			key = stampOf(info)
			for i, old := range written[key] {
				if os.SameFile(old.info, info) {
					prior, oldIndex = old.name, i
					break
				}
			}
		}
		next, err := unpackFile(root, name, prior, h, tr)
		if err != nil {
			return names, left, err
		}
		if prior == "" {
			names = append(names, name)
		}
		if next != nil {
			if oldIndex >= 0 {
				written[key] = slices.Delete(written[key], oldIndex, oldIndex+1)
			}
			stamp := stampOf(next)
			written[stamp] = append(written[stamp], member{name, next})
		}
	}
}

// Group candidates by metadata so only a few need an identity comparison.
type returnedFileStamp struct {
	modified time.Time
	size     int64
}

func stampOf(info fs.FileInfo) returnedFileStamp {
	return returnedFileStamp{info.ModTime(), info.Size()}
}

func unpackFile(root *os.Root, name, prior string, h *tar.Header, data io.Reader) (result fs.FileInfo, err error) {
	mode := fs.FileMode(h.Mode)&0777 | 0400
	if h.Typeflag == tar.TypeLink { // a second name for a file above
		first, openErr := root.Open(path.Clean(h.Linkname))
		if openErr != nil {
			return nil, openErr
		}
		defer func() { err = errors.Join(err, first.Close()) }()
		info, statErr := first.Stat()
		if statErr != nil {
			return nil, statErr
		}
		mode, data = info.Mode().Perm(), first
	}
	if err := root.MkdirAll(path.Dir(name), 0755); err != nil {
		return nil, err
	}
	// Publish only after reading the full member, preserving earlier results.
	tmp := path.Join(path.Dir(name), ".myce-unpack-"+rand.Text())
	out, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return nil, err
	}
	defer root.Remove(tmp)
	_, copyErr := io.Copy(out, data)
	if h.Typeflag == tar.TypeLink && copyErr == nil {
		copyErr = out.Chmod(mode)
	}
	if err := errors.Join(copyErr, out.Close()); err != nil {
		return nil, err
	}
	if prior != "" && prior != name {
		equal, err := sameReturnedFile(root, name, tmp)
		if err != nil {
			return nil, err
		}
		if !equal {
			return nil, fmt.Errorf("returned paths %q and %q name one file on this filesystem but contain different results: %w", prior, name, ErrReturnedPathCollision)
		}
		return nil, nil
	}
	info, err := root.Lstat(tmp)
	if err != nil {
		return nil, err
	}
	return info, root.Rename(tmp, name)
}

// Compare only on a collision, after the tar member has been read in full.
func sameReturnedFile(root *os.Root, a, b string) (bool, error) {
	read := func(name string) (contract.FileRef, error) {
		f, err := root.Open(name)
		if err != nil {
			return contract.FileRef{}, err
		}
		defer f.Close()
		ref, err := hashReader(context.Background(), f)
		if err != nil {
			return ref, err
		}
		st, err := f.Stat()
		if err == nil {
			ref.Executable = st.Mode()&0111 != 0
		}
		return ref, err
	}
	first, err := read(a)
	if err != nil {
		return false, err
	}
	second, err := read(b)
	return first == second, err
}

// Landed says where a job's files went.
type Landed struct {
	Files []string // where the command wrote them
	Aside []string // under Dir, because the copy here is someone's edit or trials disagree
	// Locked are under Dir too, because the place here can't be written.
	Locked     []string
	HardLinked []string // destinations with other hard links, left unchanged
	Earlier    []string // put back by an earlier call, and left as they are now
	Dir        string
	Left       []string // ignored paths and size notices from Unpack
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
	r := jobReceipt(id)
	if r == nil {
		return l, errors.New("this checkout didn't submit " + id)
	}
	root := r.root
	results := filepath.Join(root, ".mycelium", "results")
	l.Dir = filepath.Join(results, id)
	if err := ownFolder(results); err != nil {
		return l, err
	}
	unlock, err := lockCheckout(ctx, filepath.Join(results, "land.lock"), nil, "", id)
	if err != nil {
		return l, err
	}
	defer unlock()
	// Only one landing can have been interrupted under this lock.
	pending := filepath.Join(results, "put.pending")
	cleanReturnStaging(pending)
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
	if err := os.RemoveAll(l.Dir); err != nil { // what an earlier call unpacked
		return l, err
	}
	frozenNames := sync.OnceValue(func() map[string]bool {
		names, err := git(ctx, root, "ls-tree", "-r", "-z", "--name-only", r.Source.Tree).Output()
		if err != nil {
			return nil
		}
		files := make(map[string]bool)
		for name := range strings.SplitSeq(string(names), "\x00") {
			files[name] = true
		}
		return files
	})
	writers := map[string][]string{} // name -> trials
	for _, key := range slices.Sorted(maps.Keys(archives)) {
		names, left, err := Unpack(archives[key], filepath.Join(l.Dir, key))
		if errors.Is(err, ErrReturnedPathCollision) {
			return l, &ReturnedArchiveCollision{Piece: key, Err: err}
		}
		if err != nil {
			return l, err
		}
		for _, name := range names {
			writers[name] = append(writers[name], key)
		}
		for _, name := range left {
			if !slices.Contains(l.Left, name) {
				l.Left = append(l.Left, name)
			}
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
			prior, e := os.Lstat(target)
			if errors.Is(e, fs.ErrNotExist) {
				e = nil
				// Preserve caller deletions, unless explicitly restoring
				// a file this job already returned.
				if !again || done[name] != ref.SHA256 {
					_, named := r.Spec.Files[name]
					sent := r.Source.Tree != "" && home == filepath.FromSlash(name) && frozenNames()[name]
					agree = !named && !sent
				}
			} else if e == nil {
				agree, same, e = r.replaces(ctx, name, home, target, ref, last, prior)
			}
			if e == nil && agree && !same {
				if prior != nil && localfs.LinkedInode(prior) != nil {
					agree, aside = false, &l.HardLinked
				} else if e = os.MkdirAll(filepath.Dir(target), 0755); e == nil {
					e = put(first, target, prior, pending)
				}
			}
			// A busy or otherwise unavailable destination must not prevent
			// unrelated files from landing. Stop on shared resource failures.
			if e != nil {
				switch resource := contract.HeadroomCode(e); {
				case resource == contract.CauseDiskHeadroom:
					return l, fmt.Errorf("not enough disk space to return %s: %w", home, e)
				case ctx.Err() != nil:
					return l, ctx.Err()
				case resource != "", errors.Is(e, syscall.EMFILE), errors.Is(e, syscall.ENFILE), errors.Is(e, errPendingReturn):
					return l, e
				case errors.Is(e, fs.ErrExist):
					agree = false
				default:
					agree, aside = false, &l.Locked
				}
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

// home is where a file in the job belongs on this machine.
func (s *Sent) home(name string) string {
	for at := name; at != "."; at = path.Dir(at) {
		if home := s.Homes[at]; home != "" {
			return filepath.Join(home, filepath.FromSlash(strings.TrimPrefix(name[len(at):], "/")))
		}
	}
	return filepath.FromSlash(name)
}

// replaces reports that the copy here may give way: it is already
// the same, what the job started from, or an earlier run's result. same means
// there is nothing to write.
func (r *receipt) replaces(ctx context.Context, name, home, target string, written contract.FileRef, last landing, info fs.FileInfo) (ok, same bool, err error) {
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
	blob := r.sentBlob(ctx, name, home)
	if len(blob) == 0 {
		return false, false, nil // the job never had it
	}
	now, err := git(ctx, ".", "hash-object", "--", target).Output()
	return string(now) == string(blob), false, err
}

func (r *receipt) sentBlob(ctx context.Context, name, home string) []byte {
	if r.Source.Tree == "" || home != filepath.FromSlash(name) {
		return nil
	}
	blob, err := git(ctx, r.root, "rev-parse", "--verify", "-q", r.Source.Tree+":"+name).Output()
	if err != nil {
		return nil
	}
	return blob
}

// Use an exclusive rename where supported. Older filesystems may reject
// the flag, even with a permission error. Recheck before a plain rename.
func moveNew(from, to string, exclusive func(string, string) error) error {
	if err := exclusive(from, to); err == nil || errors.Is(err, fs.ErrExist) {
		return err
	}
	if _, err := os.Lstat(to); err == nil {
		return fs.ErrExist
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(from, to)
}

// put never truncates the destination. On the same volume a new file
// needs only a rename. Otherwise finish the copy before publishing it.
func put(from, to string, prior fs.FileInfo, pending string) error {
	if prior == nil {
		if err := moveNew(from, to, renameExclusive); err == nil || errors.Is(err, fs.ErrExist) {
			return err
		}
	} else {
		// A writable parent alone must not let us replace a read-only file.
		f, err := os.OpenFile(to, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	mode := info.Mode().Perm()
	if prior != nil {
		mode = prior.Mode().Perm()
	}
	dir, err := startReturnStaging(to, pending)
	if err != nil {
		return err
	}
	defer cleanReturnStaging(pending)
	tmp := filepath.Join(dir, "result")
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = out.Chmod(mode)
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	if prior == nil {
		err = moveNew(tmp, to, renameExclusive)
	} else {
		now, e := os.Lstat(to)
		if e != nil || !os.SameFile(now, prior) || now.Size() != prior.Size() ||
			!now.ModTime().Equal(prior.ModTime()) || now.Mode() != prior.Mode() || localfs.LinkedInode(now) != nil {
			return fs.ErrExist
		}
		err = os.Rename(tmp, to)
	}
	if err != nil {
		return err
	}
	return os.Remove(from)
}

var errPendingReturn = errors.New("cannot record pending return")

// Record the absolute path before creating anything beside the destination.
// The next landing may start in another working directory.
func startReturnStaging(to, pending string) (string, error) {
	dir, err := filepath.Abs(filepath.Join(filepath.Dir(to), putPrefix+rand.Text()))
	if err != nil {
		return "", err
	}
	if err := localfs.PublishTemp(pending, ".put-", func(f *os.File) error {
		_, err := f.WriteString(dir)
		return err
	}, os.Rename); err != nil {
		return "", fmt.Errorf("%w: %w", errPendingReturn, err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		os.Remove(pending)
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(putMarker), 0600); err != nil {
		os.Remove(filepath.Join(dir, ".gitignore"))
		cleanReturnStaging(pending)
		return "", err
	}
	return dir, nil
}

// Never skip or remove a user's folder just because its name looks similar.
func returnStaging(dir string) bool {
	if !strings.HasPrefix(filepath.Base(dir), putPrefix) {
		return false
	}
	path := filepath.Join(dir, ".gitignore")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(putMarker)) {
		return false
	}
	marker, err := os.ReadFile(path)
	return err == nil && string(marker) == putMarker
}

// The landing lock protects this checkout's pending path, including a
// destination on another disk. Remove only files we created.
func cleanReturnStaging(pending string) {
	raw, err := os.ReadFile(pending)
	if err != nil {
		return
	}
	dir := string(raw)
	info, err := os.Lstat(dir)
	if !filepath.IsAbs(dir) || !strings.HasPrefix(filepath.Base(dir), putPrefix) || err != nil || !info.IsDir() {
		os.Remove(pending)
		return
	}
	if returnStaging(dir) {
		if err := os.Remove(filepath.Join(dir, "result")); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return
		}
		os.Remove(filepath.Join(dir, ".gitignore"))
	}
	// A kill before marker creation or after marker removal leaves an
	// empty directory. Never recursively delete an unmarked tree.
	os.Remove(dir)
	os.Remove(pending)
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
