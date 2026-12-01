package myce

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestInstallLaunchdLifecycleWait(t *testing.T) {
	for _, action := range []string{"bootout", "bootstrap", "kickstart", "kill", "print"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if action == "print" {
					ctx = context.WithValue(ctx, launchdLifecycleKey{}, true)
				}
				command := BoundSetupCommand(func(got context.Context, name string, args ...string) ([]byte, error) {
					if name != "launchctl" || args[0] != action {
						t.Fatalf("unexpected timeout query: %s %v", name, args)
					}
					select {
					case <-time.After(20 * time.Second):
					case <-got.Done():
						t.Fatalf("lifecycle killed by setup deadline: %v", got.Err())
					}
					cancel()
					<-got.Done()
					return nil, got.Err()
				})
				if _, err := command(ctx, "launchctl", action, "fixture"); !errors.Is(err, context.Canceled) {
					t.Fatalf("caller cancellation lost: %v", err)
				}
			})
		})
	}
}

func TestInstallSystemdLifecycleKeepsManagerTimeout(t *testing.T) {
	for _, action := range [][]string{{"stop"}, {"restart"}, {"enable", "--now"}, {"disable", "--now"}, {"show"}} {
		t.Run(strings.Join(action, "-"), func(t *testing.T) {
			lifecycle := action[0] != "show"
			command := BoundSetupCommand(func(ctx context.Context, _ string, args ...string) ([]byte, error) {
				if _, ok := ctx.Deadline(); ok == lifecycle {
					t.Fatalf("lifecycle=%v but deadline=%v", lifecycle, ok)
				}
				return nil, nil
			})
			if _, err := command(context.Background(), "systemctl", append(append([]string{"--user"}, action...), "fixture.service")...); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestInstallRollbackLifecycleUsesUnitTimeouts(t *testing.T) {
	for _, tc := range []struct {
		properties string
		bounded    bool
	}{{"TimeoutStopUSec=45s\nTimeoutStartUSec=1min 30s\n", true}, {"TimeoutStopUSec=45s\nTimeoutStartUSec=infinity\n", false}, {"", false}} {
		synctest.Test(t, func(t *testing.T) {
			command := boundRecoveryLifecycle(func(ctx context.Context, _ string, args ...string) ([]byte, error) {
				if contains(args, "show") {
					time.Sleep(time.Second)
					return []byte(tc.properties), nil
				}
				deadline, ok := ctx.Deadline()
				if ok != tc.bounded || ok && deadline.Sub(time.Now()) != 135*time.Second+2*time.Second {
					t.Fatalf("rollback deadline %v %s for %q", ok, deadline.Sub(time.Now()), tc.properties)
				}
				return nil, nil
			})
			if _, err := command(context.WithoutCancel(t.Context()), "systemctl", "--user", "restart", "fixture.service"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
