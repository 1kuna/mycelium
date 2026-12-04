package main

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/internal/statusdoc"
)

func TestStatusdocPrintsInventory(t *testing.T) {
	out, err := os.Create(filepath.Join(t.TempDir(), "status-fields.md"))
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stdout
	t.Cleanup(func() { os.Stdout = previous })
	os.Stdout = out
	main()
	os.Stdout = previous
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != statusdoc.Fields()+"\n" {
		t.Fatal("statusdoc did not print the current field inventory")
	}
}
