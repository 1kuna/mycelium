package authoring

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExistingEntryDefaultSubmissionKey(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	if err := os.MkdirAll(".mycelium/receipts", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("payload", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("payload/input.txt", []byte("fixture\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod("payload/input.txt", 0644); err != nil {
		t.Fatal(err)
	}
	const file = ".mycelium/receipts/temporary adapter.yaml"
	if err := os.WriteFile(file, []byte(`project: conversion-review
entries:
  render-cpu:
    name: Render-CPU
    source: {directory: payload}
    run: {command: [sh, -c, "cat input.txt > result.txt"]}
    outputs: {result.txt: results}
`), 0600); err != nil {
		t.Fatal(err)
	}
	selected, projectRoot, recipe, err := ReadAdapterEntry(file, "render-cpu", nil)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PlanSubmission(t.Context(), projectRoot, selected, recipe, []string{}, nil, SubmissionOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	key, err := plan.Identify(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	// The same entry submitted by the pre-cutover CLI returns this key.
	const beforeCutover = "profile-ed98a8c14e75566b6da1eb7866a23d286bf6379af8ac966a6b178906c40ca9ce"
	if key != beforeCutover {
		t.Fatalf("existing entry key = %q, want %q", key, beforeCutover)
	}
}

func TestConvertExtensionToQualifiedAdapterVariant(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(root, "examples", "extensions", "http-stage")
	plan, err := ConvertAdapter(t.Context(), ConversionOptions{
		Root: root, Project: "fixture", Extensions: []string{folder},
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := DecodeAdapter(plan.YAML)
	if err != nil {
		t.Fatal(err)
	}
	entry, _, err := SelectEntry(adapter, "")
	if err != nil {
		t.Fatal(err)
	}
	if entry.Source.Directory != "examples/extensions/http-stage" || entry.Native == nil || len(entry.Native.Variants) != 1 {
		t.Fatalf("conversion changed the extension's source or variant: %+v", entry)
	}
	variant := entry.Native.Variants[0]
	if variant.Environments["app"].LockFile != "requirements.txt" || len(variant.Execution.Sidecars) != 1 ||
		len(variant.Check) == 0 || variant.Baselines["extension:http-stage"].Output != "output.json" {
		t.Fatalf("conversion lost the lock, sidecar or native check: %+v", variant)
	}
}

func TestScaffoldNPMProject(t *testing.T) {
	root := t.TempDir()
	for name, data := range map[string]string{
		"package.json":      `{"name":"fixture","scripts":{"test":"node test.js"}}`,
		"package-lock.json": `{"lockfileVersion":3,"packages":{"":{}}}`,
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	out, err := ScaffoldAdapter(root, ScaffoldOptions{Entry: "test"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, out.Path))
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := DecodeAdapter(data)
	if err != nil {
		t.Fatal(err)
	}
	entry := adapter.Entries["test"]
	if entry.Environment.Backend != "npm" || entry.Environment.LockFile != "package-lock.json" ||
		len(entry.Run.Command) != 2 || entry.Run.Command[0] != "npm" || entry.Run.Command[1] != "test" {
		t.Fatalf("npm scaffold: %s", data)
	}
}
