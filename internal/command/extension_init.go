package command

import (
	"flag"
	"fmt"
	"runtime"

	"mycelium/internal/myce"
)

func extensionInit(args []string) error {
	f := flag.NewFlagSet("extension init", flag.ContinueOnError)
	name := f.String("name", "example", "extension name")
	platform := f.String("gpu", "fake", "target backend (fake for laptop CPU smoke)")
	if err := parseExactArgs(f, args, 1, "extension init [flags] NEW_FOLDER; see docs/extensions/AGENT-GUIDE.md"); err != nil {
		return err
	}
	folder := f.Arg(0)
	if err := myce.WriteExtensionSkeleton(folder, myce.ExtensionSkeleton{
		Name: *name, Version: "1", Target: myce.ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: *platform},
		Command: []string{"{env.app.python}", "{extension}/app.py", "input.json", "result.json"},
		Outputs: []string{"result.json"},
	}); err != nil {
		return err
	}
	fmt.Printf("created %s; add app/locks, then extension check --static %s; docs/extensions/AGENT-GUIDE.md\n", folder, folder)
	return nil
}
