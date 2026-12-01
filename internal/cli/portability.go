package cli

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"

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
	authority.Token = os.Getenv("MYCE_TOKEN")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *entry != "" && *adapter == "" || *extension != "" && *adapter != "" {
		return errors.New("usage: myce portability [--adapter FILE [--entry NAME] | --extension NAME@VERSION] [--json]")
	}
	open := func() (myce.Client, error) {
		return runClient(authority.Config, authority.Joining, authority.Address, authority.Token)
	}
	report, err := authoring.ReadPortability(ctx, open, *adapter, *entry, *extension, *project)
	if err != nil {
		return err
	}
	return myce.WritePortability(out, report, *asJSON)
}
