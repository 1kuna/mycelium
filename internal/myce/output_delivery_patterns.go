package myce

import (
	"errors"
	"maps"
	"os"
	"slices"
	"strings"

	"mycelium/internal/jobfiles"
)

// Output declarations (#1341, MY-11). "name" is one regular file, "dir/" is
// every regular file beneath dir, and a name containing * ? or [ is a
// path.Match glob (one segment per *); a matched folder contributes every file
// beneath it. A result is still a flat FileManifest of individual
// workdir-relative files, so content checks, downloads, retention and attempt
// fences treat each file exactly as before.
const (
	outputFile = iota
	outputFolder
	outputGlob
)

// The limit refusal keeps the queue's explanation in the local chain while the
// queue-visible finalization class stays a fixed rule (see finalizationErrors).
type outputLimitError struct{ cause error }

func (e outputLimitError) Error() string { return "outputs exceed file-store limits" }

func outputKind(decl string) (int, string) {
	if base, ok := strings.CutSuffix(decl, "/"); ok {
		return outputFolder, base
	}
	if strings.ContainsAny(decl, "*?[") {
		return outputGlob, decl
	}
	return outputFile, decl
}

func validOutputDeclaration(decl string) bool { return jobfiles.ValidOutputDeclaration(decl) }

// ValidOutputDeclaration lets clients (adapter entries) accept the same folder
// and glob declarations.
func ValidOutputDeclaration(decl string) bool { return validOutputDeclaration(decl) }

// OutputDeclared reports whether a result file name belongs to one of the
// declarations, so result recovery accepts files a folder or glob expands to.
func OutputDeclared(decls []string, name string) bool {
	return slices.ContainsFunc(decls, func(decl string) bool { return outputCovers(decl, name) })
}

// ExpandOutputs resolves declarations against dir exactly as a worker resolves
// them against its workdir and returns the sorted file names.
func ExpandOutputs(dir string, decls []string) ([]string, error) {
	outputs := map[string]string{}
	for _, decl := range decls {
		outputs[decl] = ""
	}
	files, err := collectOutputFiles(dir, outputs, nil)
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(files)), nil
}

func outputPatterns(outputs map[string]string) bool {
	for decl := range outputs {
		if kind, _ := outputKind(decl); kind != outputFile {
			return true
		}
	}
	return false
}

func outputCovers(decl, name string) bool { return jobfiles.CoversOutput(decl, name) }

// outputDeclarationFor names the declaration that owns a result file: an exact
// file declaration first, otherwise the first covering declaration in sorted
// order, so NAS prefixes stay deterministic when declarations overlap.
func outputDeclarationFor(outputs map[string]string, name string) (string, bool) {
	if kind, _ := outputKind(name); kind == outputFile {
		if _, ok := outputs[name]; ok {
			return name, true
		}
	}
	for _, decl := range slices.Sorted(maps.Keys(outputs)) {
		if outputCovers(decl, name) {
			return decl, true
		}
	}
	return "", false
}

func validateOutputManifest(outputs map[string]string, refs FileManifest) error {
	return jobfiles.ValidateOutputs(outputs, jobFileManifest(refs))
}

func collectOutputFiles(workdir string, outputs map[string]string, inputs FileManifest) (map[string]string, error) {
	if len(outputs) == 0 {
		return nil, nil
	}
	root, err := os.OpenRoot(workdir)
	if err != nil {
		return nil, finalizationErrorFor("output_path", "", err)
	}
	defer root.Close()
	names, err := jobfiles.ListOutputs(root, outputs, jobFileManifest(inputs))
	if err != nil {
		var failure *jobfiles.ResultManifestError
		if errors.As(err, &failure) {
			return nil, finalizationErrorFor(failure.Step, failure.Name, err)
		}
		return nil, err
	}
	files := make(map[string]string, len(names))
	for _, name := range names {
		source, err := confinedPath(workdir, name)
		if err != nil {
			declaration, _ := outputDeclarationFor(outputs, name)
			return nil, finalizationErrorFor("output_path", declaration, err)
		}
		files[name] = source
	}
	return files, nil
}

// fileStoreLimitRefusal reports a preflight refusal that only owner action can
// clear: the store allowance or project quota after reclaim, or a manifest
// larger than the queue's measured request capacity (the file-count bound).
func fileStoreLimitRefusal(err error) bool {
	var he *HTTPError
	return fileStoreSpaceRefusal(err) || errors.As(err, &he) && he.Code == "request_too_large"
}

// Folder and glob declarations need one execution that collects from its own
// workdir into the file store. Fan-out keys, after-stage name mapping, NAS
// extension publication and the storage protocol address outputs by exact name.
func validateOutputPatternSpec(s Spec) error {
	if s.FanOut != nil || s.After != nil || s.extensionJob() {
		return errors.New("folder and glob outputs require a plain command without fan_out, after, output_destination or storage_protocol")
	}
	return nil
}
