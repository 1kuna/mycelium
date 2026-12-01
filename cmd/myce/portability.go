package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"slices"

	"mycelium/internal/authoring"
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
	var linkage authoring.SubmitterFindings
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
		authoring.InspectSourceLinkage(root, p.Source, &linkage)
		if p.Native != nil {
			request.Recipe = p.Native
			request.SourceUnverified = !authoring.BundleNativeMetadata(p.Native, p.Source, root)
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
	report.Linkage = linkage.Linkage
	report.Notes = append(report.Notes, linkage.Notes...)
	// Local pins live outside a native recipe. Also support queues predating
	// these notes without requiring a fleet upgrade for agent guidance.
	for _, advice := range placementAdvice {
		if !slices.Contains(report.Notes, advice) {
			report.Notes = append(report.Notes, advice)
		}
	}
	return myce.WritePortability(out, report, *asJSON)
}
