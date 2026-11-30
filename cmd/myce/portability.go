package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/internal/authoring"
	"mycelium/internal/filestore"
	"mycelium/internal/myce"
)

func portabilityCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("portability", flag.ContinueOnError)
	adapter := f.String("adapter", "", "project adapter YAML (omitted: inventory only)")
	entry := f.String("entry", "", "entry name (default: adapter default)")
	extension := f.String("extension", "", "registered extension name@version")
	project := f.String("project", "", "project policy for registered extension admission")
	asJSON := f.Bool("json", false, "structured portability report")
	config := f.String("config", "", "installed config")
	joining := f.String("joining-file", env("MYCE_JOINING_FILE", ""), "private joining file")
	queue := f.String("queue", env("MYCE_QUEUE", ""), "queue address")
	token := f.String("token", env("MYCE_TOKEN", ""), "queue token (prefer installed authority)")
	f.Lookup("token").DefValue = ""
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *entry != "" && *adapter == "" || *extension != "" && *adapter != "" {
		return errors.New("usage: myce portability [--adapter FILE [--entry NAME] | --extension NAME@VERSION] [--json]")
	}
	request := myce.PortabilityRequest{Extension: *extension, Project: *project}
	var placementAdvice []string
	var linkage submitterFindings
	if *adapter != "" {
		// Metadata read only: no source archive, Git operation, registration or setup.
		data, err := os.ReadFile(*adapter)
		if err != nil {
			return errors.New("cannot read adapter")
		}
		a, err := authoring.DecodeAdapter(data)
		if err != nil {
			return errors.New("invalid adapter; run myce adapter check for local diagnostics")
		}
		name := *entry
		if name == "" {
			name = a.Default
		}
		p, _, err := authoring.SelectEntry(a, name)
		if err != nil {
			return errors.New("cannot select adapter entry")
		}
		request.Project = p.Project
		request.RequirementReasons = a.Entries[name].RequirementReasons
		placementAdvice = p.PlacementAdvisories()
		root, err := os.Getwd()
		if err != nil {
			return err
		}
		inspectSourceLinkage(root, p.Source, &linkage)
		if p.Native != nil {
			request.Recipe = p.Native
			root, err := os.Getwd()
			if err != nil {
				return err
			}
			request.SourceUnverified = !bundleNativeMetadata(p.Native, p.Source, root)
		} else {
			// Plain commands submit these project-root lock bytes independently
			// of the source archive. Diagnose missing bytes in the report.
			_ = authoring.AttachEnvironmentLock(&p.Spec, root)
			request.Spec = &p.Spec
		}
	}
	client, err := runClient(*config, *joining, *queue, *token)
	if err != nil {
		return err
	}
	var report myce.PortabilityReport
	if err = client.Call(ctx, "POST", "/api/portability", request, &report); err != nil {
		return err
	}
	report.Linkage = linkage.linkage
	report.Notes = append(report.Notes, linkage.notes...)
	// Local pins live outside a native recipe. Also support queues predating
	// these notes without requiring a fleet upgrade for agent guidance.
	for _, advice := range placementAdvice {
		if !slices.Contains(report.Notes, advice) {
			report.Notes = append(report.Notes, advice)
		}
	}
	return myce.WritePortability(out, report, *asJSON)
}

func bundleNativeMetadata(recipe *myce.Extension, source profileSource, root string) bool {
	// Working-tree files are evidence only for a declared directory source.
	// Git path selection and snapshot contents need their own archive reader;
	// until then, never substitute unrelated working-tree bytes.
	if source.Directory == "" {
		recipe.Files = nil
		return false
	}
	if source.Directory != "" {
		if filepath.IsAbs(source.Directory) {
			root = source.Directory
		} else {
			root = filepath.Join(root, source.Directory)
		}
	}
	// Bundle only known lock/manifest and explicit build input files.
	// Payloads are never executed by an advice read. A 1 MiB metadata budget matches
	// the existing extension-description contract and bounds API transfer.
	budget := int64(1 << 20)
	recipe.Files = map[string][]byte{}
	for _, v := range recipe.Variants {
		for _, r := range v.Environments {
			inputs := []string{r.LockFile, path.Join(path.Dir(r.LockFile), "uv.lock"), path.Join(path.Dir(r.LockFile), "pyproject.toml"), path.Join(path.Dir(r.LockFile), "pixi.lock"), path.Join(path.Dir(r.LockFile), "pixi.toml")}
			for _, arg := range r.Build {
				if file, ok := strings.CutPrefix(arg, "{extension}/"); ok {
					inputs = append(inputs, file)
				}
			}
			for _, file := range inputs {
				if !filestore.PortablePath(file) || strings.Contains(file, "\\") || recipe.Files[file] != nil {
					continue
				}
				// Lstat every component: advice must not follow project symlinks outside
				// the selected directory to collect private local files.
				current := root
				safe := true
				for _, part := range strings.Split(filepath.FromSlash(file), string(filepath.Separator)) {
					current = filepath.Join(current, part)
					info, e := os.Lstat(current)
					if e != nil || info.Mode()&os.ModeSymlink != 0 {
						safe = false
						break
					}
				}
				if !safe {
					continue
				}
				info, err := os.Stat(current)
				if err != nil || !info.Mode().IsRegular() || info.Size() > budget {
					continue
				}
				input, err := os.Open(current)
				if err != nil {
					continue
				}
				b, err := io.ReadAll(io.LimitReader(input, budget+1))
				input.Close()
				if err != nil || int64(len(b)) > budget {
					continue
				}
				budget -= int64(len(b))
				recipe.Files[file] = b
			}
		}
	}
	return true
}
