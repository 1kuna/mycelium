package runtime

import (
	"context"
	_ "embed"
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

//go:embed simulator.sh
var simulatorTool []byte

//go:embed simulator_home.sh
var simulatorHome string

// Run as the leased UID, before any member starts. Full Xcode tools supply
// DEVELOPER_DIR. An ordinary build can start CoreSimulatorService indirectly,
// so configure launchd before executing any tool, even one outside our PATH.
func installDarwinSimulatorTools(p *plan, prepareHome func(string) error) error {
	var dir string
	for i := range p.Members {
		m := &p.Members[i]
		var developer string
		pathIndex := -1
		for j, kv := range m.Env {
			if value, ok := strings.CutPrefix(kv, "DEVELOPER_DIR="); ok {
				developer = value
			}
			if strings.HasPrefix(kv, "PATH=") {
				pathIndex = j
			}
		}
		if developer == "" {
			continue
		}
		if dir == "" {
			var err error
			dir, err = os.MkdirTemp(p.Dirs.Tmp, "simulator-")
			if err != nil {
				return err
			}
			if err := writeSimulatorTools(dir, developer); err != nil {
				return err
			}
		}
		if pathIndex < 0 {
			continue
		}
		// Preserve tools supplied by the project ahead of Apple's launchers.
		paths := filepath.SplitList(strings.TrimPrefix(m.Env[pathIndex], "PATH="))
		system := slices.Index(paths, "/usr/bin")
		if system < 0 {
			continue
		}
		paths[system] = dir + ":/usr/bin"
		m.Env[pathIndex] = "PATH=" + strings.Join(paths, ":")
	}
	if dir != "" {
		return prepareHome(dir)
	}
	return nil
}

func prepareDarwinSimulatorHome(dir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/bash", "-c", simulatorHome, "mycelium.simulator", dir)
	cmd.Env = []string{"LC_ALL=C"}
	if out, err := cmd.CombinedOutput(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return fmt.Errorf("prepare macOS job service home: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func writeSimulatorTools(dir, developer string) error {
	for _, tool := range []string{"xcrun", "xcodebuild"} {
		if err := os.WriteFile(filepath.Join(dir, tool), simulatorTool, 0700); err != nil {
			return err
		}
	}
	// The account's launchd domain does not inherit the job environment.
	plist := `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>mycelium.simulator</string>
<key>LimitLoadToSessionType</key><string>Background</string>
<key>RunAtLoad</key><true/>
<key>ProgramArguments</key><array>
<string>/bin/launchctl</string><string>setenv</string>
<string>CFFIXED_USER_HOME</string><string>` + html.EscapeString(dir) + `</string>
<string>DEVELOPER_DIR</string><string>` + html.EscapeString(developer) + `</string>
</array></dict></plist>`
	return os.WriteFile(filepath.Join(dir, "home.plist"), []byte(plist), 0600)
}
