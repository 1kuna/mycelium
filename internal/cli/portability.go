package cli

import (
	"context"
	"errors"
	"flag"
	"io"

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
	authority := bindAuthority(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *entry != "" && *adapter == "" || *extension != "" && *adapter != "" {
		return errors.New("usage: myce portability [--adapter FILE [--entry NAME] | --extension NAME@VERSION] [--json]")
	}
	report, err := authoring.ReadPortability(ctx, authority.client, *adapter, *entry, *extension, *project)
	if err != nil {
		return err
	}
	var w io.Writer = myce.StatusTextWriter{Writer: out}
	if *asJSON {
		w = myce.StatusJSONWriter{Writer: out}
	}
	return myce.WritePortability(w, report, *asJSON)
}
