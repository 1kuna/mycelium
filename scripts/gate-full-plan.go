//go:build ignore

// Verify that the full gate's pieces cover ./... once, on the actual worker.
package main

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

func main() {
	log.SetFlags(0)
	if err := check(os.Args[1:]); err != nil {
		log.Fatal("full gate plan: ", err)
	}
}

func check(args []string) error {
	var adapter struct {
		Entries map[string]struct {
			Pieces []struct {
				Key  string
				Args []string
			}
		}
	}
	data, err := os.ReadFile(".mycelium/adapter.yaml")
	if err != nil {
		return err
	}
	if err := yaml.Unmarshal(data, &adapter); err != nil {
		return err
	}
	packages, err := exec.Command("go", "list", "-race", "-f", "{{.ImportPath}}", "./...").Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return fmt.Errorf("%w: %s", err, exit.Stderr)
		}
		return err
	}
	want := strings.Fields(string(packages))
	if len(want) == 0 {
		return fmt.Errorf("go list found no packages")
	}
	owners := make(map[string]string)
	pieces := make(map[string]bool)
	matched := false
	for _, piece := range adapter.Entries["mycelium-gate-full-linux"].Pieces {
		if len(piece.Args) == 0 || piece.Args[0] != piece.Key || pieces[piece.Key] {
			return fmt.Errorf("invalid piece %q", piece.Key)
		}
		pieces[piece.Key] = true
		matched = matched || slices.Equal(piece.Args, args)
		if (piece.Key == "checks") != (len(piece.Args) == 1) {
			return fmt.Errorf("only the checks piece may omit packages")
		}
		for _, path := range piece.Args[1:] {
			pkg := strings.Replace(path, "./", "mycelium/", 1)
			if !strings.HasPrefix(path, "./") || !slices.Contains(want, pkg) {
				return fmt.Errorf("%s requests unknown package %s", piece.Key, path)
			}
			if owner, ok := owners[pkg]; ok {
				return fmt.Errorf("%s is assigned to both %s and %s", pkg, owner, piece.Key)
			}
			owners[pkg] = piece.Key
		}
	}
	if !pieces["checks"] {
		return fmt.Errorf("missing checks piece")
	}
	for _, pkg := range want {
		if _, ok := owners[pkg]; !ok {
			return fmt.Errorf("%s is missing from the pieces", pkg)
		}
	}
	if !matched {
		return fmt.Errorf("the running piece does not match the adapter: %q", args)
	}
	return nil
}
