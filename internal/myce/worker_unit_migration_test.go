package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type migrationManager struct {
	c                            ServiceConfig
	slice, score, group, dropins string
	reloads                      int
	refuse                       bool
	properties                   string
}

func migrationFixture(t *testing.T) *migrationManager {
	t.Helper()
	dir := t.TempDir()
	c := ServiceConfig{Role: "worker", Detection: Detection{OS: "linux"}, Service: filepath.Join(dir, "myce-worker.service"), State: filepath.Join(dir, "state"), Slice: "fixture.slice"}
	if err := os.WriteFile(c.Service, []byte("[Service]\nSlice=app.slice\nOOMScoreAdjust=200\nEnvironment=OPERATOR=kept\nEnvironmentFile=/operator/runtime.env\nExecStart=/operator/myce service\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return &migrationManager{c: c, slice: "app.slice", score: "200", group: "/user.slice/app.slice/myce-worker.service"}
}

func (m *migrationManager) command(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name != "systemctl" || len(args) < 2 || args[0] != "--user" {
		return nil, errors.New("unexpected manager")
	}
	switch args[1] {
	case "show":
		return []byte("FragmentPath=" + m.c.Service + "\nDropInPaths=" + m.dropins + "\nSlice=" + m.slice + "\nOOMScoreAdjust=" + m.score + "\nActiveState=active\nControlGroup=" + m.group + "\n" + m.properties), nil
	case "daemon-reload":
		m.reloads++
		if m.refuse {
			return nil, os.ErrPermission
		}
		m.slice, m.score = m.c.workerSlice(), "0"
		m.dropins = strings.TrimSpace(m.dropins + " " + filepath.Join(m.c.Service+".d", workerUnitMigrationDropIn))
		return nil, nil
	default:
		return nil, errors.New("migration tried to change running work")
	}
}
