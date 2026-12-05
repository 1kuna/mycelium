package cli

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
	const usage = "usage: myce spec check [--resolve [--files-from DIR] [--inspect-nas] [--entry NAME] [--platform P] [--json]] FILE|ADAPTER"
	help := func() {
		fmt.Fprintln(errOut, usage)
		fmt.Fprintln(errOut, "Checks YAML or JSON locally. Add --resolve for read-only queue eligibility and dependency checks.")
		fmt.Fprintln(errOut, "Exit codes: 0 valid (or help; with --resolve, at least one eligible target); 1 invalid, unreadable or no eligible target; 2 usage error.")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		help()
		return nil
	}
	if len(args) == 0 || args[0] != "check" {
		return failure(2, usage)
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
	authority := bindAuthority(f)
	if err := f.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return failure(2, err.Error())
	}
	var narrowing []string
	if flagSet(f, "platform") {
		narrowing = []string{*platform}
	}
	if f.NArg() != 1 || !*resolve && (*entry != "" || len(narrowing) > 0 || *asJSON || *filesFrom != "" || *inspectNAS) {
		return failure(2, usage)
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
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}
	report, err := authoring.ResolveLive(context.Background(), client, request, findings)
	if err != nil {
		return err
	}
	if err := myce.WriteResolve(myce.AdviceWriter(out, *asJSON), report, *asJSON); err != nil {
		return err
	}
	if !slices.ContainsFunc(report.Targets, func(t myce.ResolveTarget) bool { return t.Eligible }) {
		return failure(1, path+": no eligible target; see findings")
	}
	return nil
}
