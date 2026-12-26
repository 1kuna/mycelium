package cli

import (
	"strings"
	"testing"
)

func TestSkillHelpAndFlagScope(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, flag := range []string{"--replace", "--dry-run"} {
		t.Run("status "+flag, func(t *testing.T) {
			_, diagnostic, code := runCLI(t, "", "", "skill", "status", flag, "fixture")
			if code == 0 || !strings.Contains(diagnostic, "flag provided but not defined") {
				t.Fatalf("exit %d: %q", code, diagnostic)
			}
		})
	}
	t.Run("show help", func(t *testing.T) {
		out, diagnostic, code := runCLI(t, "", "", "skill", "show", "--help")
		if code != 0 || !strings.Contains(out+diagnostic, "myce skill show [FILE]") {
			t.Fatalf("exit %d: %q %q", code, out, diagnostic)
		}
	})
	t.Run("status JSON", func(t *testing.T) {
		out, diagnostic, code := runCLI(t, "", "", "skill", "status", "--json", "fixture")
		if code != 0 || !strings.Contains(out, `"missing"`) {
			t.Fatalf("exit %d: %q %q", code, out, diagnostic)
		}
	})
}
