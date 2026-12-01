package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"runtime"

	"mycelium/internal/myce"
)

func extensionInit(args []string) error {
	f := flag.NewFlagSet("extension init", flag.ContinueOnError)
	name := f.String("name", "example", "extension name")
	version := f.String("version", "1", "immutable version")
	platform := f.String("gpu", "fake", "target backend (fake for laptop CPU smoke)")
	targetOS := f.String("os", runtime.GOOS, "target OS")
	arch := f.String("arch", runtime.GOARCH, "target architecture")
	command := f.String("command", `["{env.app.python}","{extension}/app.py","input.json","result.json"]`, "existing app argv as JSON array")
	check := f.String("check", "[]", "check argv as JSON array; empty uses main smoke run")
	outputs := f.String("outputs", `["result.json"]`, "relative output filenames as JSON array")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("extension init [flags] NEW_FOLDER; see docs/extensions/AGENT-GUIDE.md")
	}
	var argv, checkArgv, outputNames []string
	if err := json.Unmarshal([]byte(*command), &argv); err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(*check), &checkArgv); err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(*outputs), &outputNames); err != nil {
		return err
	}
	folder := f.Arg(0)
	if err := myce.WriteExtensionSkeleton(folder, myce.ExtensionSkeleton{
		Name: *name, Version: *version, Target: myce.ExecutionTarget{OS: *targetOS, Arch: *arch, Platform: *platform},
		Command: argv, Check: checkArgv, Outputs: outputNames,
	}); err != nil {
		return err
	}
	fmt.Printf("created %s; add app/locks, then extension check --static %s; docs/extensions/AGENT-GUIDE.md\n", folder, folder)
	return nil
}
