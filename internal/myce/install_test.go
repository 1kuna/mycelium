package myce

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFleetEnvironmentPrivacyAndLiteralValues(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		mode       os.FileMode
		ok         bool
	}{
		{"literal", "MYCE_TOKEN='test $literal'\nMYCE_QUEUE=\"http://queue:7331\"\n", 0600, true},
		{"public", "MYCE_TOKEN=test\nMYCE_QUEUE=http://queue:7331\n", 0644, false},
		{"missing", "MYCE_TOKEN=test\n", 0600, false},
		{"malformed", "MYCE_TOKEN='test\nMYCE_QUEUE=http://queue:7331\n", 0600, false},
		{"token URL", "MYCE_TOKEN=test\nMYCE_QUEUE=http://user:secret@queue:7331\n", 0600, false},
		{"extra", "MYCE_TOKEN=test\nMYCE_QUEUE=http://queue:7331\nOTHER=secret\n", 0600, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "fleet.env")
			os.WriteFile(p, []byte(tc.text), tc.mode)
			token, queue, err := ReadFleetEnvironment(p)
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
			if tc.ok && (token != "test $literal" || queue != "http://queue:7331") {
				t.Fatal("literal changed")
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Fatal("credential in error")
			}
		})
	}
}
