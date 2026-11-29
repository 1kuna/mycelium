package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCredentialFileDoesNotFallBackToFleetAuthority(t *testing.T) {
	t.Setenv("MYCE_DEV_SESSION_ROOT", "")
	path := filepath.Join(t.TempDir(), "scope")
	const prefix = "myce_project_"
	bearer := prefix + strings.Repeat("A", 43)
	if err := os.WriteFile(path, []byte(bearer+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", path)
	config := filepath.Join(t.TempDir(), "unavailable")
	const endpoint = "https://queue.invalid"
	client, err := runClient(config, config, endpoint, "fixture-owner")
	if err != nil {
		t.Fatal(err)
	}
	if client.URL != endpoint || client.Token != bearer {
		t.Fatal("scoped file did not take precedence")
	}
	if _, err := runClient(config, config, "", "fixture-owner"); err == nil {
		t.Fatal("a scoped credential needs an explicit endpoint")
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := runClient(config, config, endpoint, "fixture-owner"); err == nil {
		t.Fatal("public credential file was accepted or bypassed")
	}
}
