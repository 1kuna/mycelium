package authoring

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"mycelium/internal/myce"
)

// ReadPortability combines the queue view with local adapter metadata.
func ReadPortability(ctx context.Context, open func() (myce.Client, error), adapter, entry, project string) (myce.PortabilityReport, error) {
	request := myce.PortabilityRequest{Project: project}
	var placementAdvice []string
	var linkage SubmitterFindings
	var report myce.PortabilityReport
	if adapter != "" {
		// Metadata read only: no source archive, Git operation, registration or setup.
		data, err := os.ReadFile(adapter)
		if err != nil {
			return report, errors.New("cannot read adapter")
		}
		a, err := DecodeAdapter(data)
		if err != nil {
			return report, errors.New("invalid adapter; run myce adapter check for local diagnostics")
		}
		name := entry
		if name == "" {
			name = a.Default
		}
		p, _, err := SelectEntry(a, name)
		if err != nil {
			return report, errors.New("cannot select adapter entry")
		}
		request.Project = p.Project
		request.RequirementReasons = a.Entries[name].RequirementReasons
		placementAdvice = p.PlacementAdvisories()
		root, err := os.Getwd()
		if err != nil {
			return report, err
		}
		InspectSourceLinkage(root, p.Source, &linkage)
		if len(p.Variants) > 0 {
			// Advice reads lock bytes from a declared directory source only;
			// other sources stay unverified rather than reading working-tree bytes.
			request.SourceUnverified = p.Source.Directory == ""
			if !request.SourceUnverified {
				directory := p.Source.Directory
				if !filepath.IsAbs(directory) {
					directory = filepath.Join(root, directory)
				}
				read := func(name string) ([]byte, bool) {
					b, err := os.ReadFile(filepath.Join(directory, filepath.FromSlash(name)))
					return b, err == nil
				}
				all := func() (map[string][]byte, error) {
					return nil, errors.New("whole-source environments are not inspected by advice")
				}
				_ = attachVariantLocks(&p.Spec, read, all)
			}
		} else {
			// Plain commands submit these project-root lock bytes independently
			// of the source archive. Diagnose missing bytes in the report.
			_ = AttachEnvironmentLock(&p.Spec, root)
		}
		request.Spec = &p.Spec
	}
	client, err := open()
	if err != nil {
		return report, err
	}
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}
	if err := client.Call(ctx, "POST", "/api/portability", request, &report); err != nil {
		return report, err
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
	return report, nil
}
