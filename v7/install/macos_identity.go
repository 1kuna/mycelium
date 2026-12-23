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

// releaseIdentifier signs every published Mac build (scripts/v7-deploy.py).
const releaseIdentifier = "io.github.1kuna.mycelium"

// keepSigningIdentifier refuses to put next in place of the Mac binary at
// dest when their code-signing identifiers differ.
//
// macOS Local Network privacy approves a launch agent once per Mac, as a
// signing identifier at a path. When the file at that path changes (an
// upgrade, the v7 cutover), its new Mach-O UUID is unknown and macOS asks
// itself whether to prompt. It finds the approved rule, logs "allowed by
// preference ... but received prompt", re-reads the UUID from the path and
// lets the process through, with nobody at the Mac. That is how every r6.77
// upgrade kept working. It works only with the same identifier, and only
// while no Local Network alert for that identifier is waiting unanswered on
// the screen. Running a copy signed with this identifier from another path
// under launchd raises such an alert, and on a headless Mac it then blocks
// every later refresh until someone answers it or ends the process showing
// it, UserNotificationCenter (#2904).
//
// A damaged dest has no identifier left to read, so next must carry the
// published one.
func keepSigningIdentifier(dest, next string) error {
	if runtime.GOOS != "darwin" || !machO(dest) {
		return nil // nothing installed yet, or not a Mac executable
	}
	old, err := signingIdentifier(dest)
	if err != nil {
		old = releaseIdentifier
	}
	if out, err := exec.Command("codesign", "--verify", "--strict", next).CombinedOutput(); err != nil {
		return fmt.Errorf("codesign %s: %w: %s", next, err, bytes.TrimSpace(out))
	}
	got, err := signingIdentifier(next)
	if err != nil {
		return err
	}
	if got != old {
		return fmt.Errorf("refusing to replace %s: it must be signed as %q and the new binary is %q, so macOS would block its local network access", dest, old, got)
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
