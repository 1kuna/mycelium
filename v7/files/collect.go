package files

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"

	"mycelium/v7/confine"
)

// inputsRecord lists the input names the stager placed in a work folder, so
// folder and glob outputs never return the job's own inputs.
const inputsRecord = ".myce-inputs.json"

// inputsLimit bounds the record's read: it holds names only, and the job
// can rewrite it.
const inputsLimit = 64 << 20

// Collect lists the files dir's outputs declare, as sorted result names
// (clean slash paths under dir), checking the output contract: an output key is one file ("a.json"),
// every file under a folder ("plots/"), or a glob ("logs/*.txt", a matched
// folder giving every file beneath it). A missing file, a symlink, an empty
// folder or an unmatched glob fails. The caller opens each name beneath dir
// through package confine; the job can still change the folder after this
// listing.
func Collect(dir string, outputs map[string]string) ([]string, error) {
	if len(outputs) == 0 {
		return nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fail("output_contract", "missing", "", err)
	}
	defer root.Close()
	inputs := map[string]bool{}
	if data, err := confine.ReadFile(dir, inputsRecord, inputsLimit); err == nil {
		var names []string
		if json.Unmarshal(data, &names) == nil {
			for _, n := range names {
				inputs[n] = true
			}
		}
	}
	return collect(root, outputs, inputs)
}

// CollectTask lists a task's outputs from a separately bound directory
// inside the replica root. Task inputs are in a sibling directory.
func CollectTask(replica *os.Root, dir string, outputs map[string]string) ([]string, error) {
	root, err := replica.OpenRoot(dir)
	if err != nil {
		return nil, fail("output_contract", "missing", "", err)
	}
	defer root.Close()
	return collect(root, outputs, nil)
}

func collect(root *os.Root, outputs map[string]string, inputs map[string]bool) ([]string, error) {
	decls := make([]string, 0, len(outputs))
	for d := range outputs {
		decls = append(decls, d)
	}
	sort.Strings(decls)
	found := map[string]bool{}
	for _, decl := range decls {
		if err := collectOne(root, decl, inputs, found); err != nil {
			return nil, err
		}
	}
	out := make([]string, 0, len(found))
	for name := range found {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func collectOne(root *os.Root, decl string, inputs, found map[string]bool) error {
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
			if !inputs[name] && !workerOwned(name) {
				found[name], any = true, true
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
		class := "unmatched_glob"
		if folder {
			class = "empty_folder"
		}
		return fail("output_contract", class, "", errors.New("an output folder or glob matched no files"))
	}
	return nil
}
