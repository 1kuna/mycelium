package install

import (
	"context"
	_ "embed"
	"encoding/base64"
	"errors"
	"os/exec"
	"path/filepath"
	"time"
	"unicode/utf16"

	"golang.org/x/sys/windows"
)

//go:embed retired_host_bridge.ps1
var retiredHostBridgeScript string

// RemoveRetiredHostBridge runs in the installing user's MSI context. The r6
// helper and its one-shot setup task were installed by that same user.
func RemoveRetiredHostBridge() error {
	system, err := windows.GetSystemDirectory()
	if err != nil {
		return err
	}
	units := utf16.Encode([]rune(retiredHostBridgeScript))
	script := make([]byte, 0, 2*len(units))
	for _, unit := range units {
		script = append(script, byte(unit), byte(unit>>8))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(system, "WindowsPowerShell", "v1.0", "powershell.exe"),
		"-NoProfile", "-NonInteractive", "-EncodedCommand", base64.StdEncoding.EncodeToString(script))
	if err := cmd.Run(); err != nil {
		return errors.New("could not remove the retired Mycelium Host Bridge")
	}
	return nil
}
