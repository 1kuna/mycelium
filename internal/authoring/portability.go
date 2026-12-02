package authoring

import (
	"context"
	"errors"
	"os"

	"mycelium/internal/myce"
)

// ReadPortability combines the queue view with local adapter metadata.
func ReadPortability(ctx context.Context, open func() (myce.Client, error), adapter, entry, extension, project string) (myce.PortabilityReport, error) {
	request := myce.PortabilityRequest{Extension: extension, Project: project}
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
		root, err := os.Getwd()
		if err != nil {
			return report, err
		}
		InspectSourceLinkage(root, p.Source, &linkage)
		if p.Native != nil {
			request.Recipe = p.Native
			request.SourceUnverified = !BundleNativeMetadata(p.Native, p.Source, root)
		} else {
			// Plain commands submit these project-root lock bytes independently
			// of the source archive. Diagnose missing bytes in the report.
			_ = AttachEnvironmentLock(&p.Spec, root)
			request.Spec = &p.Spec
		}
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
	return report, nil
}
