package authoring

import (
	"os"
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
