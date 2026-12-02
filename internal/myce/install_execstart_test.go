package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func queueOverrideCommand(c ServiceConfig, args []string) string {
	words := append([]string{c.Binary}, args...)
	var quoted []string
	for _, word := range words {
		quoted = append(quoted, unitQuote(word))
	}
	return ":" + strings.Join(quoted, " ")
}

func TestInstallQueueExecStartOverride(t *testing.T) {
	for _, tc := range []string{"no override", "equivalent", "hidden catalog and timing", "file store capacity conflict", "direct discovery", "discovery mismatch", "defaults and durations", "explicit default retention", "wrapper saved arguments", "wrapper explicit arguments", "unreset command", "empty reset", "multiple commands", "malformed", "environment expansion", "specifier", "unknown flag", "different binary"} {
		t.Run(tc, func(t *testing.T) {
			f := newInstallMatrixFixture(t, "linux", "queue", 3)
			c := f.c
			c.ExperimentLossTimeout = time.Minute
			c.DiscoveryListen = "127.0.0.1:7443"
			args := c.Args()
			var want []string
			switch tc {
			case "hidden catalog and timing":
				c.ModelCatalog = "/fixture/catalog.yaml"
				c.ProductionLossTimeout = 5 * time.Second
				c.DeadlineLossTimeout = 20 * time.Second
				args = append(args, "--production-loss-timeout", "60s", "--deadline-loss-timeout", "60s", "--experiment-loss-timeout", "60s")
				want = []string{"--deadline-loss-timeout", "--model-config", "--production-loss-timeout"}
			case "file store capacity conflict":
				c.FileStoreBytes, c.FileStoreProductionReserve = 12, 6
				want = []string{"--file-store-bytes", "--file-store-production-reserve"}
			case "direct discovery", "discovery mismatch":
				var direct []string
				for i := 0; i < len(args); i++ {
					if args[i] == "--service-config" {
						i++
						continue
					}
					direct = append(direct, args[i])
				}
				args = direct
				bind := c.DiscoveryListen
				if tc == "discovery mismatch" {
					bind = "127.0.0.1:7444"
					want = []string{"--discovery-listen"}
				}
				args = append(args, "--discovery-listen", bind)
			case "defaults and durations", "explicit default retention":
				var compact []string
				for i := 0; i < len(args); i++ {
					if args[i] == "--file-retention" || args[i] == "--file-store-production-reserve" {
						i++
						continue
					}
					compact = append(compact, args[i])
				}
				args = append(compact, "--experiment-loss-timeout=60s")
				if tc == "explicit default retention" {
					args = append(args, "--file-retention=72h")
				}
			case "wrapper saved arguments":
				args = []string{"service", "--config", c.Config}
			case "wrapper explicit arguments":
				args = append([]string{"service", "--config", c.Config, "--"}, args...)
			case "unknown flag":
				args = append(args, "--debug-listen", "127.0.0.1:0")
				want = []string{"--debug-listen"}
			}
			start := queueOverrideCommand(f.c, args)
			body := "[Service]\nExecStart=\nExecStart=" + start + "\n"
			switch tc {
			case "no override":
				body = "[Service]\nCPUQuota=45%\n# ExecStart=/ignored\n[Unit]\nDescription=fixture\n"
			case "unreset command":
				body = "[Service]\nExecStart=" + start + "\n"
				want = []string{"ExecStart"}
			case "empty reset":
				body = "[Service]\nExecStart=\n"
				want = []string{"ExecStart"}
			case "multiple commands":
				body += "ExecStart=" + start + "\n"
				want = []string{"ExecStart"}
			case "malformed":
				body = "[Service]\nExecStart=\nExecStart=\"unterminated\n"
				want = []string{"ExecStart"}
			case "environment expansion":
				body = "[Service]\nExecStart=\nExecStart=" + strings.TrimPrefix(start, ":") + " --model-config $CATALOG\n"
				want = []string{"ExecStart"}
			case "specifier":
				body += "ExecStart=\nExecStart=" + start + " --model-config %h/catalog\n"
				want = []string{"ExecStart"}
			case "different binary":
				body = strings.Replace(body, unitQuote(c.Binary), unitQuote("/fixture/other"), 1)
				want = []string{"executable"}
			}
			path := filepath.Join(t.TempDir(), "override.conf")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			activated := false
			command := func(ctx context.Context, name string, argv ...string) ([]byte, error) {
				call := strings.Join(argv, " ")
				if strings.Contains(call, "--property=DropInPaths") {
					return []byte(path), nil
				}
				if len(argv) > 1 {
					switch argv[1] {
					case "enable", "restart", "stop", "daemon-reload":
						activated = true
					}
				}
				return f.manager.run(ctx, name, argv...)
			}
			err := Install(context.Background(), c, f.source, "synthetic-fixture", command)
			if len(want) == 0 {
				if err != nil {
					t.Fatal(err)
				}
				if !activated {
					t.Fatal("equivalent/no override installation did not activate")
				}
			} else {
				var refusal *InstallExecStartOverrideError
				if !errors.Is(err, ErrQueueExecStartOverride) || !errors.As(err, &refusal) {
					t.Fatalf("expected typed refusal: %v", err)
				}
				if !reflect.DeepEqual(refusal.Flags, want) {
					t.Fatalf("flags: got %v want %v", refusal.Flags, want)
				}
				if strings.Contains(err.Error(), "/fixture/") || strings.Contains(err.Error(), c.Config) {
					t.Fatal("refusal exposed argument values")
				}
				if activated {
					t.Fatal("refusal changed manager state")
				}
				f.assertRestored(t)
			}
			got, err := os.ReadFile(path)
			if err != nil || string(got) != body {
				t.Fatal("operator override changed")
			}
		})
	}
}

// An override that systemd loads only at the install's reload is checked too:
// the install refuses before starting the service and restores the old one.
func TestInstallQueueExecStartOverrideAfterReload(t *testing.T) {
	f := newInstallMatrixFixture(t, "linux", "queue", 3)
	path := filepath.Join(t.TempDir(), "override.conf")
	body := "[Service]\nExecStart=\nExecStart=" + queueOverrideCommand(f.c, append(f.c.Args(), "--model-config", "/fixture/other.yaml")) + "\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	// Rollback restarts the previous service after the refusal; only a start
	// before the post-reload check would be wrong.
	reloaded, checked, started := false, false, false
	command := func(ctx context.Context, name string, argv ...string) ([]byte, error) {
		if strings.Contains(strings.Join(argv, " "), "--property=DropInPaths") {
			if reloaded {
				checked = true
				return []byte(path), nil
			}
			return nil, nil
		}
		if len(argv) > 1 && argv[1] == "daemon-reload" {
			reloaded = true
		}
		if len(argv) > 1 && (argv[1] == "enable" || argv[1] == "restart") && !checked {
			started = true
		}
		return f.manager.run(ctx, name, argv...)
	}
	err := Install(context.Background(), f.c, f.source, "synthetic-fixture", command)
	if !errors.Is(err, ErrQueueExecStartOverride) || !reloaded || started {
		t.Fatalf("override loaded at reload was not refused before start: %v", err)
	}
	f.assertRestored(t)
}

// A reinstall refuses a worker whose loaded unit isn't the one install writes,
// before it publishes anything or touches the service manager.
func TestInstallRefusesForeignWorkerUnit(t *testing.T) {
	for name, observed := range map[string]func(ServiceConfig) string{
		"shadowing definition": func(c ServiceConfig) string {
			return strings.Replace(string(installUnitObservation(c)), "FragmentPath="+c.Service, "FragmentPath=/etc/systemd/user/"+filepath.Base(c.Service), 1)
		},
		"legacy containment": func(c ServiceConfig) string {
			return strings.Replace(string(installUnitObservation(c)), "OOMScoreAdjust=0", "OOMScoreAdjust=500", 1)
		},
		"unobservable": func(ServiceConfig) string { return "ActiveState=active\n" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newInstallMatrixFixture(t, "linux", "worker", 2)
			changed := false
			command := func(ctx context.Context, cmd string, argv ...string) ([]byte, error) {
				if len(argv) == 3 && argv[1] == "show" {
					return []byte(observed(f.c)), nil
				}
				if len(argv) > 1 && argv[1] != "show" && argv[1] != "is-active" {
					changed = true
				}
				return f.manager.run(ctx, cmd, argv...)
			}
			err := Install(context.Background(), f.c, f.source, "synthetic-fixture", command)
			if err == nil || !strings.Contains(err.Error(), "worker_unit_") || changed {
				t.Fatalf("foreign unit not refused before changes: %v", err)
			}
			f.assertRestored(t)
		})
	}
}

func TestInstallRefusesWorkerArgvOnlySettings(t *testing.T) {
	for _, platform := range []string{"linux", "darwin"} {
		t.Run(platform, func(t *testing.T) {
			f := newInstallMatrixFixture(t, platform, "worker", 2)
			c := f.c
			c.Device = "fixture-selector"
			c.FileCacheBytes = 123456789
			body := c.ServiceText()
			if platform == "darwin" {
				body = strings.Replace(body, "</array>", "<string>--</string><string>join</string>"+
					"<string>--file-cache-bytes=123456789</string><string>--device</string><string>fixture-selector</string>"+
					"<string>--file-cache</string><string>/fixture/cache</string></array>", 1)
			} else {
				body = strings.Replace(body, "\nEnvironmentFile=", " --file-cache /fixture/cache\nEnvironmentFile=", 1)
			}
			if err := os.WriteFile(c.Service, []byte(body), f.modes[c.Service]); err != nil {
				t.Fatal(err)
			}
			f.files[c.Service] = []byte(body)
			f.cached[filepath.Base(c.Service)] = []byte(body)
			f.manager.cached[filepath.Base(c.Service)] = []byte(body)

			published := false
			err := installWithFiles(context.Background(), f.c, f.source, "synthetic-fixture", f.manager.run, installFiles{
				publication: func(string, []byte, os.FileMode, bool) error {
					published = true
					return errors.New("unexpected publication")
				},
			})
			if err == nil || !strings.Contains(err.Error(), "--device, --file-cache, --file-cache-bytes") || published {
				t.Fatal("reinstall must identify argv-only options before publication")
			}
			if strings.Contains(err.Error(), "fixture-selector") || strings.Contains(err.Error(), "123456789") ||
				strings.Contains(err.Error(), "/fixture/cache") {
				t.Fatal("the refusal exposed argument values")
			}
			f.assertRestored(t)
		})
	}
}
