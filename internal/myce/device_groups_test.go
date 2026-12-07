package myce

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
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
	accounts := fstest.MapFS{
		"passwd": {Data: []byte("service:x:1000:1000::/home/service:/bin/sh\n")},
		"group":  {Data: []byte("service:x:1000:\nkvm:x:985:\nrender:x:986:\nother:x:999:service\n")},
	}
	process := []int{1000}
	worker.deviceGroupProbe = func() []string {
		return staleDeviceGroups(accounts, "1000", process)
	}
	checkStatus := func(fresh bool, previous, want string) {
		t.Helper()
		ctx := context.Background()
		if _, err := worker.checkin(ctx, Checkin{Machine: m, Fresh: fresh, PreviousSession: previous}); err != nil {
			t.Fatal(err)
		}
		var status HostMaintenanceStatus
		err := client.Call(ctx, "GET", "/api/hosts/"+hostID(&m)+"/maintenance?view=compact", nil, &status)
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
	checkStatus(true, "", "")
	// Switch only the primary GID. The worker process and group file stay put.
	accounts["passwd"].Data = []byte("service:x:1000:985::/home/service:/bin/sh\n")
	checkStatus(false, "", "kvm")
	accounts["group"].Data = []byte("service:x:1000:\nkvm:x:985:\nrender:x:986:service\nother:x:999:service\n")
	checkStatus(false, "", "kvm, render")
	accounts["passwd"].Data = []byte("service:x:1000:1000::/home/service:/bin/sh\n")
	checkStatus(false, "", "render")
	process = []int{1000, 986, 999}
	previous := m.Session
	m.Session = "refreshed-session"
	checkStatus(true, previous, "")
}
