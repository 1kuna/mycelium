package author

import (
	"archive/tar"
	"bufio"
	"context"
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

	"mycelium/v7/localfs"
)

// WrittenFiles is the output that holds every file a project command wrote,
// whether it passed or failed.
const WrittenFiles = ".mycelium-files.tar"

const leftFile = ".myce-left"

var notPlain = regexp.MustCompile(`[^A-Za-z0-9_./-]`)
var plainGlob = regexp.MustCompile(`^[A-Za-z0-9_./*?\[\]-]+$`)

// returnFiles wraps a command so the files it writes come back as if it had
// run here: those Git doesn't ignore, and the ignored places in keep. The
// job's own repository may hold the caller's sources, so this one is separate.
//
// makes are folders that are empty for the job, as Git leaves them out.
func returnFiles(command, keep, makes []string) []string {
	var places, prune, folders strings.Builder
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
	return append([]string{"sh", "-c", fmt.Sprintf(returnScript, folders.String(), collect, prune.String()), "myce-files"}, command...)
}

const returnCaches = `-type d \( -name __pycache__ -o -name node_modules -o -exec test -e {}/CACHEDIR.TAG \; -o -exec test -e {}/pyvenv.cfg \; \)`

// File times move in steps of a few milliseconds, so the command starts only
// once a new file would look newer than the mark.
//
// A stop signals the whole process group, so the command gets it too and this
// shell only has to outlive it.
const returnScript = findGit + `mkdir -p .%s
: > .myce-start
until : > .myce-tick && [ -n "$(find .myce-tick -cnewer .myce-start)" ]; do :; done
trap : TERM INT HUP
"$@"
code=$?
myce_list() { GIT_DIR="$myce_repo/.git" GIT_WORK_TREE=. "$myce_git" ls-files -z -o "$@" -x '.myce-*' -x ` + WrittenFiles + ` -x __pycache__ -x node_modules -x .DS_Store; }
myce_collect() {
	myce_repo=$(mktemp -d "${TMPDIR:-/tmp}/myce-files.XXXXXX") && "$myce_git" init -q "$myce_repo" || return
	{
		myce_list --exclude-standard | xargs -0 sh -c '[ $# = 0 ] && exit; for f; do set -- "$@" "./$f"; shift; done; find "$@" -prune -type f -cnewer .myce-start -print0' sh
		%s
	} 2>/dev/null | LC_ALL=C sort -zu > "$myce_repo/list"
	GIT_DIR="$myce_repo/.git" GIT_WORK_TREE=. "$myce_git" ls-files -z -o -i --exclude-standard --directory | xargs -0 sh -c 'for f; do
		case "/$f" in /.myce-*|*/__pycache__/|*/node_modules/|*.pyc|*/.DS_Store) continue ;; esac
		[ -z "$(find "./${f%%/}"%s ` + returnCaches + ` -prune -o -type f -cnewer .myce-start -print | head -n 1)" ] || printf "%%s\n" "$f"
	done' sh > .myce-left 2>/dev/null
	COPYFILE_DISABLE=1 tar -cf ` + WrittenFiles + ` --null -T "$myce_repo/list" .myce-left
}
myce_collect || { echo 'myce: could not collect the files the command wrote' >&2; [ "$code" != 0 ] || code=1; }
trap - TERM INT HUP
[ "$code" -le 128 ] || kill -"$((code - 128))" $$ 2>/dev/null
exit "$code"`

// Unpack writes the files a command left into dir. left names ignored files
// that stayed on the worker.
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
		var data io.Reader = tr
		if h.Typeflag == tar.TypeLink { // a second name for a file above
			first, err := root.Open(path.Clean(h.Linkname))
			if err != nil {
				return names, left, err
			}
			defer first.Close()
			data = first
		} else if h.Typeflag != tar.TypeReg {
			continue
		}
		if !filepath.IsLocal(name) || strings.HasPrefix(name, ".git/") {
			continue
		}
		if err := root.MkdirAll(path.Dir(name), 0755); err != nil {
			return names, left, err
		}
		out, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644|fs.FileMode(h.Mode)&0111)
		if err != nil {
			return names, left, err
		}
		_, err = io.Copy(out, data)
		if err = errors.Join(err, out.Close()); err != nil {
			return names, left, err
		}
		names = append(names, name)
	}
}

// Landed says where a job's files went.
type Landed struct {
	Files []string // where the command wrote them
	Aside []string // under Dir, because the copy here is someone's edit or trials disagree
	Dir   string
	Left  []string // ignored files that stayed on the worker
}

// landing is the last file put in one place. A later run may replace it, as
// it would when run here. asked is when that run was requested.
type landing struct {
	SHA256 string    `json:"sha256"`
	Asked  time.Time `json:"asked"`
}

// Land puts the files a job wrote where the command would have written them
// here. archives are keyed by trial, or by "" for a single command. It never
// replaces an edit, or the result of a run requested later.
func Land(ctx context.Context, id string, archives map[string]string) (l Landed, err error) {
	results := filepath.Join(".mycelium", "results")
	l.Dir = filepath.Join(results, id)
	r := jobReceipt(id)
	if r == nil {
		return l, errors.New("this checkout didn't submit " + id)
	}
	if err := ownFolder(results); err != nil {
		return l, err
	}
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
	defer func() { err = errors.Join(err, writeJSON(record, landed)) }()
	writers := map[string][]string{} // name -> trials
	for _, key := range slices.Sorted(maps.Keys(archives)) {
		names, left, err := Unpack(archives[key], filepath.Join(l.Dir, key))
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
		target := home
		if real, err := filepath.EvalSymlinks(home); err == nil {
			target = real // write through a link, as the command would
		}
		if agree {
			if agree, err = r.replaces(ctx, name, home, target, ref, landed[home]); err != nil {
				return l, err
			}
		}
		if !agree {
			for _, key := range keys {
				l.Aside = append(l.Aside, path.Join(key, name))
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return l, err
		}
		if err := move(first, target); err != nil {
			return l, err
		}
		landed[home] = landing{ref.SHA256, r.asked}
		for _, key := range keys[1:] {
			if err := os.Remove(filepath.Join(l.Dir, key, name)); err != nil {
				return l, err
			}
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

// replaces reports that the copy here may give way: it is missing, already
// the same, what the job started from, or an earlier run's result.
func (r *receipt) replaces(ctx context.Context, name, home, target string, written fileRef, last landing) (bool, error) {
	info, err := os.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, nil
	}
	local, err := identifyFile(ctx, target)
	if err != nil || local == written {
		return err == nil, err
	}
	if last.SHA256 == local.SHA256 {
		return !r.asked.Before(last.Asked), nil
	}
	if sent, ok := r.Spec.Files[name]; ok {
		return sent.SHA256 == local.SHA256, nil
	}
	if home != filepath.FromSlash(name) {
		return false, nil
	}
	blob, err := git(ctx, ".", "rev-parse", "--verify", "-q", r.Source.Tree+":"+name).Output()
	if err != nil {
		return false, nil // the job never had it
	}
	now, err := git(ctx, ".", "hash-object", "--", home).Output()
	return string(now) == string(blob), err
}

// move also crosses to another disk.
func move(from, to string) error {
	if os.Rename(from, to) == nil {
		return nil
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
	err = localfs.PublishTemp(to, ".myce-", func(f *os.File) error {
		_, err := io.Copy(f, in)
		return errors.Join(err, f.Chmod(info.Mode().Perm()))
	}, os.Rename)
	if err != nil {
		return err
	}
	return os.Remove(from)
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
