package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func specCommand(args []string, out, errOut io.Writer) error {
	const usage = "usage: myce spec check [--resolve [--files-from DIR] [--inspect-nas] [--entry NAME] [--platform P] [--json]] FILE|PROFILE"
	const scope = "Checks static validity only (YAML or JSON); does not check live eligibility, admission or qualification."
	help := func() {
		fmt.Fprintln(errOut, usage)
		fmt.Fprintln(errOut, scope)
		fmt.Fprintln(errOut, "Offline: no fleet authority, network requests, uploads or fleet changes.")
		fmt.Fprintln(errOut, "--resolve (job spec, profile or adapter): asks the queue, read-only, which targets can run it and names each missing input or environment with its side and fix. Nothing is submitted, uploaded, built or reserved; submit revalidates.")
		fmt.Fprintln(errOut, "Exit codes: 0 valid (or help; with --resolve, at least one eligible target); 1 invalid, unreadable or no eligible target; 2 usage error.")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		help()
		return nil
	}
	if len(args) == 0 || args[0] != "check" {
		return waitError(2, usage)
	}
	f := flag.NewFlagSet("spec check", flag.ContinueOnError)
	f.SetOutput(errOut)
	f.Usage = help
	resolve := f.Bool("resolve", false, "ask the queue which targets can run this job (read-only)")
	inspectNAS := f.Bool("inspect-nas", false, "request cached worker NAS existence checks; repeat after a heartbeat for results")
	filesFrom := f.String("files-from", "", "local folder the job's inputs are submitted from")
	entry := f.String("entry", "", "adapter entry (default: adapter default)")
	platform := f.String("platform", "", "narrow an adapter entry to one allowed platform (requires --resolve)")
	asJSON := f.Bool("json", false, "structured resolve report")
	authority := installedClientFlags(f)
	if err := f.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return waitError(2, err.Error())
	}
	var narrowing []string
	f.Visit(func(v *flag.Flag) {
		if v.Name == "platform" {
			narrowing = []string{*platform}
		}
	})
	if f.NArg() != 1 || !*resolve && (*entry != "" || len(narrowing) > 0 || *asJSON || *filesFrom != "" || *inspectNAS) {
		return waitError(2, usage)
	}
	path := f.Arg(0)
	request, findings, err := authoring.ResolveInput(path, *filesFrom, *entry, *resolve, narrowing...)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	request.InspectNAS = *inspectNAS
	if request.Recipe == nil {
		if err := request.Spec.Validate(); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	if !*resolve {
		_, err = fmt.Fprintf(out, "%s: valid (static checks only)\n", path)
		return err
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	var report myce.ResolveReport
	if err := client.Call(context.Background(), "POST", "/api/resolve", request, &report); err != nil {
		var h *myce.HTTPError
		if errors.As(err, &h) && h.Status == 404 {
			return errors.New("this queue predates resolve; upgrade it, or use myce portability")
		}
		return err
	}
	report.Linkage = findings.Linkage
	report.Notes = append(report.Notes, findings.Notes...)
	if report.Portability != nil {
		report.Portability.Linkage = findings.Linkage
	}
	report.Resolved = append(findings.Resolved, report.Resolved...)
	report.Findings = append(findings.Findings, report.Findings...)
	if h := myce.ResolveFindingHold(report.Findings); h != nil {
		report.Hold = h
	}
	if !*asJSON {
		fmt.Fprintf(out, "%s: valid (static checks); resolving against the queue\n", path)
	}
	if err := myce.WriteResolve(out, report, *asJSON); err != nil {
		return err
	}
	if !slices.ContainsFunc(report.Targets, func(t myce.ResolveTarget) bool { return t.Eligible }) {
		return waitError(1, path+": no eligible target; see findings")
	}
	return nil
}
