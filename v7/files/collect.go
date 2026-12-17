package files

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/launch"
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
	var scanErr error
	for i, decl := range decls {
		if scanErr = collectOne(root, decl, found, func(name string) {
			groups[i] = append(groups[i], name)
			pending[name] = true
		}); scanErr != nil {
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
			return nil, noOutputMatch(strings.HasSuffix(decls[i], "/"))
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

func collectOne(root *os.Root, decl string, found map[string]bool, candidate func(string)) error {
	base, folder := strings.CutSuffix(decl, "/")
	if !cleanName(base) || workerOwned(base) {
		return fail("output_contract", "invalid_name", "", errors.New("output names are clean relative paths"))
	}
	if !folder && !strings.ContainsAny(base, "*?[") {
		info, err := root.Lstat(base)
		switch {
		case err != nil:
			return fail("output_contract", "missing", "", err)
		case info.Mode()&fs.ModeSymlink != 0:
			return fail("output_contract", "symlink", "", errors.New("an output is a symlink"))
		case !info.Mode().IsRegular():
			return fail("output_contract", "not_regular", "", errors.New("an output file is not a regular file"))
		}
		found[base] = true
		return nil
	}
	matches := []string{base}
	if !folder {
		var err error
		if matches, err = fs.Glob(root.FS(), base); err != nil {
			return fail("output_contract", "invalid_name", "", err)
		}
	}
	any := false
	for _, match := range matches {
		if workerOwned(match) {
			continue
		}
		info, err := root.Lstat(match)
		switch {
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
			return fail("output_contract", "missing", "", err)
		}
	}
	if !any {
		return noOutputMatch(folder)
	}
	return nil
}

func noOutputMatch(folder bool) error {
	if folder {
		return fail("output_contract", "empty_folder", "", errors.New("an output folder is empty"))
	}
	return fail("output_contract", "unmatched_glob", "", errors.New("an output glob matched no files"))
}
