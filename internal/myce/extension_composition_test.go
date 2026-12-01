package myce

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func freezeComposition(t testing.TB, e Extension) Extension {
	t.Helper()
	b, err := yaml.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	e.Files["extension.yaml"] = b
	e, err = extensionFromFiles(e.Files)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
