package myce

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIssueCredentialFileIsPrivateAndDoesNotOverwrite(t *testing.T) {
	_, _, owner := retentionFixture(t)
	path := filepath.Join(t.TempDir(), "scoped")
	request := QueueCredentialRequest{Project: "fixture", Capabilities: []string{"read"}}
	id, err := owner.IssueCredentialFile(t.Context(), request, path)
	if err != nil || !ValidQueueCredentialID(id) {
		t.Fatal("credential issue did not return an identifier", err)
	}
	stat, err := os.Stat(path)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("credential file is missing or has wrong permissions", err)
	}
	before, err := os.ReadFile(path)
	if err != nil || !IsScopedQueueCredential(strings.TrimSpace(string(before))) {
		t.Fatal("file does not contain a scoped credential", err)
	}
	reader := owner
	reader.Token = strings.TrimSpace(string(before))
	if err := reader.Call(t.Context(), http.MethodGet, "/api/status", nil, nil); err != nil {
		t.Fatal("saved credential was not accepted", err)
	}
	if _, err := owner.IssueCredentialFile(t.Context(), request, path); !errors.Is(err, os.ErrExist) {
		t.Fatal("existing credential was not protected")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) {
		t.Fatal("existing credential changed")
	}
}
