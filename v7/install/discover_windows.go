package install

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Windows browses through the system DNS-SD service (dnsapi, Windows 10
// 1903 and later). The DNS Client service already owns the mDNS port and its
// firewall rules, so a process binding 5353 itself would neither bind nor
// receive answers reliably.

var (
	dnsapi            = windows.NewLazySystemDLL("dnsapi.dll")
	procBrowse        = dnsapi.NewProc("DnsServiceBrowse")
	procBrowseCancel  = dnsapi.NewProc("DnsServiceBrowseCancel")
	procResolve       = dnsapi.NewProc("DnsServiceResolve")
	procResolveCancel = dnsapi.NewProc("DnsServiceResolveCancel")
	procFreeInstance  = dnsapi.NewProc("DnsServiceFreeInstance")
	browseCallback    = windows.NewCallback(onBrowse)
	resolveCallback   = windows.NewCallback(onResolve)
	browses           sync.Map // uintptr id -> *browse
	nextBrowse        atomic.Uintptr
)

const (
	dnsRequestPending = 9506
	dnsQueryVersion1  = 1
)

// The C layouts of dnsapi's DNS-SD requests, instance and cancel handle.
type serviceRequest struct {
	Version        uint32
	InterfaceIndex uint32
	QueryName      *uint16
	Callback       uintptr
	Context        uintptr
}

type serviceCancel struct{ reserved uintptr }

type serviceInstance struct {
	InstanceName   *uint16
	HostName       *uint16
	IP4            *[4]byte
	IP6            *[16]byte
	Port           uint16
	Priority       uint16
	Weight         uint16
	PropertyCount  uint32
	Keys           **uint16
	Values         **uint16
	InterfaceIndex uint32
}

// browse is one Discover call. Callbacks find it by id; once closed they
// drop what arrives.
type browse struct {
	mu      sync.Mutex
	closed  bool
	out     chan string
	seen    map[string]bool
	cancels []*serviceCancel
	keep    []any // names and requests dnsapi may still hold
}

func (b *browse) send(addr string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.seen[addr] {
		return
	}
	b.seen[addr] = true
	select {
	case b.out <- addr:
	default: // the reader is gone or slow; discovery is best effort
	}
}

func Discover(ctx context.Context) (<-chan string, error) {
	if err := procBrowse.Find(); err != nil {
		return nil, fmt.Errorf("this Windows has no DNS-SD service browser: %w", err)
	}
	id := nextBrowse.Add(1)
	b := &browse{out: make(chan string, 32), seen: map[string]bool{}}
	browses.Store(id, b)
	name, _ := windows.UTF16PtrFromString(mdnsService + ".local")
	cancel := new(serviceCancel)
	req := &serviceRequest{Version: dnsQueryVersion1, QueryName: name, Callback: browseCallback, Context: id}
	b.keep = append(b.keep, name, req)
	b.cancels = append(b.cancels, cancel)
	if r, _, _ := procBrowse.Call(uintptr(unsafe.Pointer(req)), uintptr(unsafe.Pointer(cancel))); r != dnsRequestPending {
		browses.Delete(id)
		return nil, fmt.Errorf("DnsServiceBrowse: %w", windows.Errno(r))
	}
	go func() {
		<-ctx.Done()
		b.mu.Lock()
		b.closed = true
		cancels := b.cancels
		b.mu.Unlock()
		procBrowseCancel.Call(uintptr(unsafe.Pointer(cancels[0])))
		for _, c := range cancels[1:] {
			procResolveCancel.Call(uintptr(unsafe.Pointer(c)))
		}
		browses.Delete(id)
		close(b.out)
	}()
	return b.out, nil
}

// onBrowse receives PTR answers naming service instances and resolves each.
func onBrowse(status uint32, ctx uintptr, records *windows.DNSRecord) uintptr {
	if records != nil {
		defer windows.DnsRecordListFree(records, 1)
	}
	v, ok := browses.Load(ctx)
	if !ok || status != 0 {
		return 0
	}
	b := v.(*browse)
	for r := records; r != nil; r = r.Next {
		if r.Type != windows.DNS_TYPE_PTR {
			continue
		}
		target := *(**uint16)(unsafe.Pointer(&r.Data[0]))
		instance := windows.UTF16PtrToString(target)
		b.mu.Lock()
		if b.closed || b.seen["instance:"+instance] {
			b.mu.Unlock()
			continue
		}
		b.seen["instance:"+instance] = true
		name, _ := windows.UTF16PtrFromString(instance)
		cancel := new(serviceCancel)
		req := &serviceRequest{Version: dnsQueryVersion1, QueryName: name, Callback: resolveCallback, Context: ctx}
		b.keep = append(b.keep, name, req)
		b.cancels = append(b.cancels, cancel)
		b.mu.Unlock()
		procResolve.Call(uintptr(unsafe.Pointer(req)), uintptr(unsafe.Pointer(cancel)))
	}
	return 0
}

// onResolve turns a resolved instance into https addresses.
func onResolve(status uint32, ctx uintptr, inst *serviceInstance) uintptr {
	if inst == nil {
		return 0
	}
	defer procFreeInstance.Call(uintptr(unsafe.Pointer(inst)))
	v, ok := browses.Load(ctx)
	if !ok || status != 0 || inst.Port == 0 {
		return 0
	}
	b := v.(*browse)
	port := strconv.Itoa(int(inst.Port))
	if inst.IP4 != nil {
		b.send("https://" + net.JoinHostPort(net.IP(inst.IP4[:]).String(), port))
	}
	if inst.IP6 != nil {
		if ip := net.IP(inst.IP6[:]); !ip.IsLinkLocalUnicast() {
			b.send("https://" + net.JoinHostPort(ip.String(), port))
		}
	}
	if inst.IP4 == nil && inst.IP6 == nil && inst.HostName != nil {
		host := windows.UTF16PtrToString(inst.HostName)
		b.send("https://" + net.JoinHostPort(host, port))
	}
	return 0
}
