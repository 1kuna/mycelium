//go:build !windows

package cutover

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The cutover's backup and export (EXPORT_LIB) run inside `||` lists, where
// the shell's errexit is off, so every step's status must be checked by
// hand. When SQLite rejects the backup (an unreadable database, or a config
// with no database path, which sqlite3 answers by backing up an empty
// in-memory database), the export and the import that seals must never run:
// either would carry an empty queue as the fleet's state.
func TestExportStopsWhenTheBackupFails(t *testing.T) {
	for _, tool := range []string{"sh", "python3", "sqlite3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	for _, c := range []struct {
		name string
		db   func(root string) string // the config's db field
		ok   bool
	}{
		{"sqlite cannot open the database", func(root string) string {
			dir := filepath.Join(root, "queue.db")
			os.MkdirAll(dir, 0o700) // a directory: sqlite3 refuses it, even as root
			return dir
		}, false},
		{"no database path", func(string) string { return "" }, false},
		{"database missing", func(root string) string { return filepath.Join(root, "gone.db") }, false},
		{"a readable database", func(root string) string {
			db := filepath.Join(root, "r677.db")
			if out, err := exec.Command("sqlite3", db, "create table queue(id integer primary key, data blob)").CombinedOutput(); err != nil {
				t.Fatalf("%v %s", err, out)
			}
			return db
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			m := filepath.Join(root, ".local/share/mycelium")
			s := filepath.Join(m, ".v7-cutover")
			calls := filepath.Join(root, "calls")
			write := func(path, data string, mode os.FileMode) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(data), mode); err != nil {
					t.Fatal(err)
				}
			}
			os.MkdirAll(filepath.Join(root, "files/blobs"), 0o700)
			write(filepath.Join(m, "queue/config.json"), fmt.Sprintf(`{"role":"queue","db":%q,"file_store":%q}`, c.db(root), filepath.Join(root, "files")), 0o600)
			// What r6.77's export and the import would do with an empty
			// backup: dump and accept an empty queue.
			write(filepath.Join(s, "export"), fmt.Sprintf(`#!/bin/sh
echo export >> %q
echo '{"kind":"header","release":"r6.77"}' > "$MYCE_EXPORT_DIR/dump.jsonl"
echo '{}' > "$MYCE_EXPORT_DIR/export-summary.json"
`, calls), 0o700)
			write(filepath.Join(s, "cutover"), fmt.Sprintf("#!/bin/sh\necho cutover >> %q\n", calls), 0o700)
			sh := "SVC=process WINDOW=1h\n" + remoteLib(t) + "\n" + scriptLib(t, "EXPORT_LIB") + "\nexport_and_import final \"$M/queue/v7\" \"\""
			cmd := exec.Command("sh", "-c", sh)
			cmd.Env = append(os.Environ(), "HOME="+root)
			out, err := cmd.CombinedOutput()
			ran, _ := os.ReadFile(calls)
			if c.ok {
				if err != nil || string(ran) != "export\ncutover\n" {
					t.Fatalf("a good backup did not export and import: %v %q\n%s", err, ran, out)
				}
				return
			}
			if err == nil || strings.Contains(string(ran), "export") || strings.Contains(string(ran), "cutover") {
				t.Fatalf("a failed backup went on: %v, ran %q\n%s", err, ran, out)
			}
		})
	}
}
