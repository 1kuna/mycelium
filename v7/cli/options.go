package cli

import (
	"flag"
	"fmt"
	"strings"
)

// Keep flag's parsing rules and add a next step only for an option it refused.
// In particular, flag values and arguments after -- are never inspected here.
func parseOptions(f *flag.FlagSet, args []string) error {
	err := f.Parse(args)
	if err == nil {
		return nil
	}
	name, unknown := strings.CutPrefix(err.Error(), "flag provided but not defined: -")
	if !unknown {
		return err
	}
	if hint := optionHint(f, name); hint != "" {
		return fmt.Errorf("%w. %s", err, hint)
	}
	return err
}

func optionHint(f *flag.FlagSet, name string) string {
	options := strings.Fields("-" + name)
	if len(options) > 1 {
		for _, option := range options {
			key, ok := strings.CutPrefix(option, "--")
			opt := f.Lookup(key)
			if !ok || opt == nil {
				return ""
			}
			b, ok := opt.Value.(interface{ IsBoolFlag() bool })
			if !ok || !b.IsBoolFlag() {
				return ""
			}
		}
		return "Pass " + strings.Join(options, " ") + " as separate arguments."
	}
	switch f.Name() + "/" + name {
	case "status/summary":
		return "Use myce status for the fleet summary or myce status --project PROJECT for a project report."
	case "status/verbose":
		return "Use myce status --history for full fleet status or a job's event history."
	case "status/running":
		return "Use myce status --sections jobs to see active jobs."
	case "logs/project", "result/project":
		return "Find the job ID with myce status --project PROJECT, then pass the ID to myce " + f.Name() + "."
	case "logs/tail", "logs/limit":
		return "For the last N lines, use myce logs JOB_ID | tail -n N."
	case "run/file":
		return "Use myce run --input PATH to send a file."
	case "run/keep":
		return "Use --output NAME to keep a file or folder."
	case "run/download-to":
		return "Use --out DIR to download verified outputs."
	case "run/os-reason":
		return "Use --os 'OS: REASON' or pass --reason with --os."
	case "run/piece":
		return "Use --entry NAME to run a saved job. Its pieces are defined in the adapter."
	case "run/stage":
		return "If you meant to select a saved job, use --entry NAME."
	case "run/timeout":
		return "To limit waiting after submission, use myce wait JOB_ID --timeout DURATION. To limit execution, set the job's wall_time."
	case "cancel/reason":
		return "Cancel with myce cancel JOB_ID. Cancellation takes no reason."
	}
	return ""
}

func showSubcommandHelp(s stdio, args []string, usage string) bool {
	if len(args) != 1 || (args[0] != "--help" && args[0] != "-h") {
		return false
	}
	fmt.Fprintln(s.out, usage)
	return true
}

func commandHint(name string) string {
	switch name {
	case "jobs", "list", "ps":
		return "Use myce status to list active jobs or myce status --project PROJECT for retained outcomes."
	case "job", "show", "inspect":
		return "Use myce status JOB_ID to inspect a job."
	case "events":
		return "Use myce status JOB_ID --history to see a job's events."
	case "pieces":
		return "Use myce status JOB_ID with the parent job ID to see its pieces."
	case "workers", "machine":
		return "Use myce status --sections machines to list machines."
	case "artifacts":
		return "Use myce result JOB_ID --out DIR to download verified outputs."
	case "project":
		return "Use myce status --project PROJECT for a project report."
	case "plan":
		return "Use myce run --resolve to check where a command or saved entry can run."
	case "batch":
		return "Use myce submit JOB.yaml to submit a batch."
	}
	return ""
}
