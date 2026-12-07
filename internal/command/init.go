package command

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"mycelium/internal/authoring"
	"mycelium/internal/jobfiles"
)

// initCommand writes the smallest adapter: one entry whose command runs in the
// environment the project's lock file describes. No wrapper, marker, target
// list or needs: Mycelium places the entry wherever it fits (#1341, #853).
// It only inspects files and validates; it never submits.
func initCommand(args []string, out, errOut io.Writer) error {
	f := flag.NewFlagSet("init", flag.ContinueOnError)
	f.SetOutput(errOut)
	entry := f.String("entry", "test", "entry name")
	resumable := f.Bool("resumable", false, "use the local checkpoint template for a command that saves and resumes")
	lock := f.String("lock", "", "lock file to use when the project has both pixi.lock and uv.lock")
	python := f.String("python", "", "Python version for a uv lock (default: .python-version, then requires-python)")
	outputs := map[string]string{}
	f.Func("output", "file, folder/ or glob to return (repeatable; quote globs)", func(name string) error {
		if !jobfiles.ValidOutputDeclaration(name) {
			return errors.New("init: --output must be a clean relative file, folder/ or glob")
		}
		outputs[name] = "results"
		return nil
	})
	if err := f.Parse(args); err != nil {
		return err
	}
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	result, err := authoring.ScaffoldAdapter(root, authoring.ScaffoldOptions{
		Entry: *entry, Lock: *lock, Python: *python, Resumable: *resumable,
		Command: f.Args(), Outputs: outputs,
	})
	if err != nil {
		return err
	}
	next := " --wait"
	ignore := ".mycelium/receipts/"
	if len(outputs) > 0 {
		next = " --out accepted"
		ignore += " and accepted/"
	}
	fmt.Fprintf(out, "Created %s: entry %s runs %s using %s.\nIt runs on any machine type the lock and platform fit; production needs explicit targets.\nAdd %s to .gitignore, then commit the source (git init first in a new project).\nRun: myce run --entry %s%s\n", result.Path, *entry, strings.Join(result.Command, " "), result.Tools, ignore, *entry, next)
	if *resumable {
		fmt.Fprintln(out, "Checkpoint recipes: https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere#checkpoint-recipes")
	}
	return nil
}
