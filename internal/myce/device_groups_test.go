package myce

import (
	"context"
	"net/http/httptest"
	"os/user"
	"strings"
	"testing"
)

func TestHostStatusReportsStaleDeviceGroups(t *testing.T) {
	for _, group := range []string{"kvm", "render", "video"} {
		t.Run(group, func(t *testing.T) {
			q, _ := fixture(t)
			m := machine("worker", "cpu")
			m.Capabilities = append(m.Capabilities, "stale_device_group:"+group)
			check(t, q, m, nil)
			status, err := q.HostMaintenanceStatus(hostID(&m))
			if err != nil {
				t.Fatal(err)
			}
			if len(status.Findings) != 1 || !strings.Contains(status.Findings[0], group) ||
				!strings.Contains(status.Findings[0], "restart the user service manager") ||
				!strings.Contains(status.Findings[0], "reboot") {
				t.Errorf("host findings = %v, want %s and the operator fix", status.Findings, group)
			}

			m.Capabilities = m.Capabilities[:len(m.Capabilities)-1]
			check(t, q, m, nil)
			status, err = q.HostMaintenanceStatus(hostID(&m))
			if err != nil || len(status.Findings) != 0 {
				t.Fatalf("host findings after refresh = %v, err = %v", status.Findings, err)
			}
		})
	}
}

func TestWorkerCheckinReportsDeviceGroupChanges(t *testing.T) {
	q, clock := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "fixture"}.Handler())
	defer server.Close()
	m := machine("worker", "cpu")
	client := Client{URL: server.URL, Token: "fixture"}
	worker := Worker{Clock: clock, Client: client}
	account := []uint32{1000, 985, 999} // kvm and an unrelated group.
	process := []int{1000}
	worker.deviceGroupProbe = func() []string {
		return staleDeviceGroups(account, process, func(name string) (*user.Group, error) {
			switch name {
			case "kvm":
				return &user.Group{Gid: "985", Name: name}, nil
			case "render":
				return &user.Group{Gid: "986", Name: name}, nil
			default:
				return nil, user.UnknownGroupError(name)
			}
		})
	}
	checkStatus := func(fresh bool, previous, want string) {
		t.Helper()
		ctx := context.Background()
		if _, err := worker.checkin(ctx, Checkin{Machine: m, Fresh: fresh, PreviousSession: previous}); err != nil {
			t.Fatal(err)
		}
		status, err := client.HostMaintenance(ctx, hostID(&m), nil)
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			if len(status.Findings) != 0 {
				t.Fatalf("host findings = %v, want none", status.Findings)
			}
		} else if len(status.Findings) != 1 || !strings.Contains(status.Findings[0], "("+want+")") {
			t.Fatalf("host findings = %v, want only %s", status.Findings, want)
		}
	}
	checkStatus(true, "", "kvm")
	account = append(account, 986)
	checkStatus(false, "", "kvm, render")
	process = append(process, 985, 986)
	previous := m.Session
	m.Session = "refreshed-session"
	checkStatus(true, previous, "")
}
