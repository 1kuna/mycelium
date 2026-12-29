package install

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestQueueInstallStartsAtLoginOnMacLaptop(t *testing.T) {
	noService(t)
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "sysctl"), []byte("#!/bin/sh\necho MacBookPro\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	root := t.TempDir()
	var out, errOut bytes.Buffer
	if Main([]string{"install", "queue", "--root", root}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	l, err := localLayout(root, "queue")
	if err != nil {
		t.Fatal(err)
	}
	unit, err := os.ReadFile(l.Unit())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(unit), "<key>RunAtLoad</key><true/>") {
		t.Fatalf("queue will stay off at login: %s", unit)
	}
}
