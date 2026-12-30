package files

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"runtime"
	"sort"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/launch"
	"mycelium/v7/localfs"
)

// Collect lists the files dir's outputs declare, as sorted result names
// (clean slash paths under dir), checking the output contract: an output key is one file ("a.json"),
// every file under a folder ("plots/"), or a glob ("logs/*.txt", a matched
// folder giving every file beneath it). A missing file, a symlink, an empty
// folder or an unmatched glob fails. The caller opens each name beneath dir
// through package confine; the job can still change the folder after this
// listing.
func Collect(dir string, prepared contract.Launch) ([]string, error) {
	if len(prepared.Outputs) == 0 {
		return nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil && !localfs.Gone(err) {
		return nil, fail("outputs", "host", contract.CauseOutputUnreadable, err)
	}
	if err != nil {
		return nil, fail("output_contract", "missing", "", err)
	}
	defer root.Close()
	decls := make([]string, 0, len(prepared.Outputs))
	for decl := range prepared.Outputs {
		decls = append(decls, decl)
	}
	sort.Strings(decls)
	found := map[string]bool{}
	pending := map[string]bool{}
	groups := make([][]string, len(decls))
	has := func(string) (bool, error) { return true, nil }
	if prepared.Variant.Target.OS == "linux" && runtime.GOOS != "linux" {
		has = (&spelled{root: root}).has // the job told apart what this disk doesn't
	}
	var scanErr error
	for i, decl := range decls {
		if scanErr = collectOne(root, decl, has, found, func(name string) {
			groups[i] = append(groups[i], name)
			pending[name] = true
		}); scanErr != nil {
			scanErr = nameOutput(decl, scanErr)
			groups = groups[:i]
			break
		}
	}
	// The launch records the files staged as inputs, including merged
	// piece overrides. Keep only names that matched output declarations.
	if len(pending) > 0 {
		for name := range prepared.Inputs {
			delete(pending, name)
		}
		if prepared.Pin != nil {
			file, err := os.Open(prepared.InputFile)
			if err != nil {
				return nil, fail("outputs", "host", "output_input_manifest", err)
			}
			defer file.Close()
			if _, err := launch.Read(file, *prepared.Pin, func(name string, _ contract.FileRef) error {
				if name != contract.SourceBundle {
					delete(pending, name)
				}
				return nil
			}); err != nil {
				return nil, fail("outputs", "host", "output_input_manifest", err)
			}
		}
	}
	for i, names := range groups {
		if names == nil {
			continue // explicit file
		}
		any := false
		for _, name := range names {
			if pending[name] {
				found[name], any = true, true
			}
		}
		if !any {
			return nil, nameOutput(decls[i], noOutputMatch(strings.HasSuffix(decls[i], "/")))
		}
	}
	if scanErr != nil {
		return nil, scanErr
	}

	out := make([]string, 0, len(found))
	for name := range found {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

// spelled looks names up as Linux does, on a disk that also finds a file by
// other spellings of its name.
type spelled struct {
	root *os.Root
	dirs map[string]map[string]bool
}

func (s *spelled) has(name string) (bool, error) {
	dir := path.Dir(name)
	if dir != "." {
		if ok, err := s.has(dir); !ok || err != nil {
			return ok, err
		}
	}
	names, ok := s.dirs[dir]
	if !ok {
		es, err := fs.ReadDir(s.root.FS(), dir)
		if err != nil && !localfs.Gone(err) {
			return false, err
		}
		names = map[string]bool{}
		for _, e := range es {
			names[e.Name()] = true
		}
		if s.dirs == nil {
			s.dirs = map[string]map[string]bool{}
		}
		s.dirs[dir] = names
	}
	return names[path.Base(name)], nil
}

func collectOne(root *os.Root, decl string, has func(string) (bool, error), found map[string]bool, candidate func(string)) error {
	base, folder := strings.CutSuffix(decl, "/")
	if !cleanName(base) || workerOwned(base) {
		return fail("output_contract", "invalid_name", "", errors.New("output names are clean relative paths"))
	}
	if !folder && !strings.ContainsAny(base, "*?[") {
		info, err := root.Lstat(base)
		if err == nil {
			var ok bool
			if ok, err = has(base); err == nil && !ok {
				err = fs.ErrNotExist
			}
		}
		switch {
		case err != nil && !localfs.Gone(err):
			return unread(root, base, err)
		case err != nil:
			return fail("output_contract", "missing", "", err)
		case info.Mode()&fs.ModeSymlink != 0:
			return fail("output_contract", "symlink", "", errors.New("an output is a symlink"))
		case info.IsDir():
			return fail("output_contract", "not_regular", "", fmt.Errorf("to keep this directory, declare %q with its trailing slash", base+"/"))
		case !info.Mode().IsRegular():
			return fail("output_contract", "not_regular", "", errors.New("an output file is not a regular file"))
		}
		found[base] = true
		return nil
	}
	matches := []string{base}
	if !folder {
		var err error
		if matches, err = localfs.Glob(root, base, os.Getuid()); errors.Is(err, path.ErrBadPattern) {
			return fail("output_contract", "invalid_name", "", err)
		} else if err != nil {
			return unread(root, base, err)
		}
	}
	any := false
	for _, match := range matches {
		if workerOwned(match) {
			continue
		}
		ok, err := has(match)
		if err != nil {
			return unread(root, base, err)
		}
		if !ok && !folder {
			continue
		}
		info, err := root.Lstat(match)
		if err == nil && !ok {
			err = fs.ErrNotExist
		}
		switch {
		case err != nil && !localfs.Gone(err):
			return unread(root, base, err)
		case err != nil:
			return fail("output_contract", "missing", "", err)
		case info.Mode()&fs.ModeSymlink != 0:
			return fail("output_contract", "symlink", "", errors.New("an output is a symlink"))
		case folder && !info.IsDir():
			return fail("output_contract", "not_regular", "", errors.New("an output folder is not a folder"))
		}
		err = fs.WalkDir(root.FS(), match, func(name string, d fs.DirEntry, err error) error {
			switch {
			case err != nil:
				return err
			case d.Type()&fs.ModeSymlink != 0:
				return fail("output_contract", "symlink", "", errors.New("an output folder holds a symlink"))
			case d.IsDir():
				return nil
			case !d.Type().IsRegular():
				return fail("output_contract", "not_regular", "", errors.New("an output folder holds a special file"))
			}
			name = path.Clean(name)
			if !workerOwned(name) {
				candidate(name)
				any = true
			}
			return nil
		})
		if err != nil {
			if _, ok := CauseOf(err); ok {
				return err
			}
			if !localfs.Gone(err) {
				return unread(root, base, err)
			}
			return fail("output_contract", "missing", "", err)
		}
	}
	if !any {
		return noOutputMatch(folder)
	}
	return nil
}

// unread is something of the job's that can't be read. Unless the job closed
// it, that says nothing of the job.
func unread(root *os.Root, name string, err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) && pe.Path != "" && !path.IsAbs(pe.Path) {
		name = pe.Path
	}
	if errors.Is(err, fs.ErrPermission) && localfs.Shut(root.Lstat, name, os.Getuid()) {
		return fail("output_contract", "unreadable", "", err)
	}
	return fail("outputs", "host", contract.CauseOutputUnreadable, err)
}

// nameOutput says which declared output broke the contract, for the job's owner.
func nameOutput(decl string, err error) error {
	var broken *contract.CauseError
	if errors.As(err, &broken) && broken.Cause.Operation == "output_contract" {
		why := broken.Err.Error()
		if broken.Cause.Class == "missing" {
			why = "it does not exist"
		}
		broken.Cause.Reason = fmt.Sprintf("declared output %q can't be kept: %s", decl, why)
	}
	return err
}

func noOutputMatch(folder bool) error {
	if folder {
		return fail("output_contract", "empty_folder", "", errors.New("an output folder is empty"))
	}
	return fail("output_contract", "unmatched_glob", "", errors.New("an output glob matched no files"))
}
