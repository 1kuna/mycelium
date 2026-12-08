package install

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
)

// keepSigningIdentifier refuses to put next in place of the Mac binary at
// dest when their code-signing identifiers differ.
//
// macOS Local Network privacy approves a launch agent once per Mac, as a
// signing identifier at a path. It lets a process reach the LAN when its
// executable has the Mach-O UUID of the file now at that path and the same
// identifier. Replacing the file in place keeps the approval, as every r6.77
// upgrade did; a different identifier gets "no route to host" for every LAN
// address, and a headless Mac has nobody to approve it.
func keepSigningIdentifier(dest, next string) error {
	if runtime.GOOS != "darwin" || !machO(dest) {
		return nil // nothing installed yet, or not a Mac executable
	}
	old, err := signingIdentifier(dest)
	if err != nil {
		return err
	}
	got, err := signingIdentifier(next)
	if err != nil {
		return err
	}
	if got != old {
		return fmt.Errorf("refusing to replace %s: it is signed as %q and the new binary as %q, so macOS would block its local network access", dest, old, got)
	}
	return nil
}

func signingIdentifier(path string) (string, error) {
	out, err := exec.Command("codesign", "-dv", path).CombinedOutput() // codesign writes to stderr
	if err != nil {
		return "", fmt.Errorf("codesign %s: %w: %s", path, err, bytes.TrimSpace(out))
	}
	for _, line := range strings.Split(string(out), "\n") {
		if id, ok := strings.CutPrefix(line, "Identifier="); ok {
			return id, nil
		}
	}
	return "", fmt.Errorf("codesign %s: no signing identifier", path)
}

func machO(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	var magic [4]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return false
	}
	switch binary.BigEndian.Uint32(magic[:]) {
	case 0xfeedfacf, 0xcffaedfe, 0xcafebabe, 0xbebafeca:
		return true
	}
	return false
}
