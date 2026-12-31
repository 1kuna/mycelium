//go:build ignore

// Check the full gate's adapter and plan against the package list on the worker.
package main

import (
	"encoding/json"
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
	if len(os.Args) != 2 {
		log.Fatal("usage: gate-full-plan.go PIECE")
	}
	if err := check(os.Args[1]); err != nil {
		log.Fatal("full gate plan: ", err)
	}
}

func check(key string) error {
	var plan struct {
		NoTestFiles []string `json:"no_test_files"`
		Pieces      map[string][]string
	}
	data, err := os.ReadFile("scripts/gate-full-plan.json")
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &plan); err != nil {
		return err
	}
	if packages, ok := plan.Pieces["checks"]; !ok || len(packages) != 0 {
		return fmt.Errorf("expected an empty package list for the checks piece")
	}
	var adapter struct {
		Entries map[string]struct {
			Pieces []struct {
				Key  string
				Args []string
			}
		}
	}
	data, err = os.ReadFile(".mycelium/adapter.yaml")
	if err != nil {
		return err
	}
	if err := yaml.Unmarshal(data, &adapter); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, piece := range adapter.Entries["mycelium-gate-full-linux"].Pieces {
		if _, ok := plan.Pieces[piece.Key]; !ok || seen[piece.Key] || !slices.Equal(piece.Args, []string{piece.Key}) {
			return fmt.Errorf("invalid adapter piece %q", piece.Key)
		}
		seen[piece.Key] = true
	}
	for name := range plan.Pieces {
		if !seen[name] {
			return fmt.Errorf("missing adapter piece %q", name)
		}
	}
	if !seen[key] {
		return fmt.Errorf("unknown piece %q", key)
	}
	const format = "{{.ImportPath}}{{if or .TestGoFiles .XTestGoFiles}} test{{end}}"
	list, err := exec.Command("go", "list", "-race", "-f", format, "./...").Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return fmt.Errorf("%w: %s", err, exit.Stderr)
		}
		return err
	}
	inventory := make(map[string]bool)
	var noTestFiles int
	for _, line := range strings.Split(strings.TrimSpace(string(list)), "\n") {
		name, _, hasTestFiles := strings.Cut(line, " ")
		inventory[name] = hasTestFiles
		if !hasTestFiles {
			noTestFiles++
		}
	}
	if noTestFiles != len(plan.NoTestFiles) {
		return fmt.Errorf("the plan names %d packages without test files, but Go found %d", len(plan.NoTestFiles), noTestFiles)
	}
	owners := make(map[string]string)
	for piece, packages := range plan.Pieces {
		if piece != "checks" && len(packages) == 0 {
			return fmt.Errorf("piece %s has no packages", piece)
		}
		for _, pkg := range packages {
			hasTestFiles, ok := inventory[pkg]
			if !ok {
				return fmt.Errorf("%s requests unknown package %s", piece, pkg)
			}
			if hasTestFiles == slices.Contains(plan.NoTestFiles, pkg) {
				return fmt.Errorf("%s changed its test-file status", pkg)
			}
			if owner, ok := owners[pkg]; ok {
				return fmt.Errorf("%s is assigned to both %s and %s", pkg, owner, piece)
			}
			owners[pkg] = piece
		}
	}
	for pkg := range inventory {
		if _, ok := owners[pkg]; !ok {
			return fmt.Errorf("%s is missing from the pieces", pkg)
		}
	}
	for _, pkg := range plan.Pieces[key] {
		fmt.Println(pkg)
	}
	return nil
}
