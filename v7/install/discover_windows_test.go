package install

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

type registerRequest struct {
	Version        uint32
	InterfaceIndex uint32
	Instance       uintptr
	Callback       uintptr
	Context        uintptr
	Credentials    uintptr
	Unicast        int32
}

var registered = make(chan uint32, 1)

var registerCallback = windows.NewCallback(func(status uint32, _ uintptr, inst uintptr) uintptr {
	registered <- status
	return 0
})

// A queue announced through the system mDNS responder is found by Discover,
// which reads answers through the same service.
func TestWindowsDiscovery(t *testing.T) {
	construct := dnsapi.NewProc("DnsServiceConstructInstance")
	register := dnsapi.NewProc("DnsServiceRegister")
	deregister := dnsapi.NewProc("DnsServiceDeRegister")
	host, _ := os.Hostname()
	service, _ := windows.UTF16PtrFromString("mycelium-ci._mycelium._tcp.local")
	hostName, _ := windows.UTF16PtrFromString(host + ".local")
	ip := [4]byte{127, 0, 0, 1}
	inst, _, err := construct.Call(uintptr(unsafe.Pointer(service)), uintptr(unsafe.Pointer(hostName)),
		uintptr(unsafe.Pointer(&ip)), 0, 7399, 0, 0, 0, 0, 0)
	if inst == 0 {
		t.Fatalf("DnsServiceConstructInstance: %v", err)
	}
	defer procFreeInstance.Call(inst)
	req := &registerRequest{Version: dnsQueryVersion1, Instance: inst, Callback: registerCallback}
	if r, _, _ := register.Call(uintptr(unsafe.Pointer(req)), 0); r != dnsRequestPending {
		t.Fatalf("DnsServiceRegister: %v", windows.Errno(r))
	}
	select {
	case status := <-registered:
		if status != 0 {
			t.Fatalf("registration: %v", windows.Errno(status))
		}
	case <-time.After(20 * time.Second):
		t.Fatal("registration did not complete")
	}
	defer func() {
		deregister.Call(uintptr(unsafe.Pointer(req)), 0)
		<-registered
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	found, err := Discover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	for addr := range found {
		seen = append(seen, addr)
		if strings.HasSuffix(addr, ":7399") {
			cancel()
			for range found {
			}
			return
		}
	}
	t.Fatalf("the announced queue was not discovered; saw %v", seen)
}
