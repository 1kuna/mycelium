package body

/*
#cgo CFLAGS: -x objective-c -fobjc-arc -mmacosx-version-min=13.0
#cgo LDFLAGS: -framework Foundation -framework Virtualization -framework Security
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <libproc.h>
#include <sys/resource.h>
#import <Foundation/Foundation.h>
#import <Virtualization/Virtualization.h>
#import <Security/Security.h>

@interface MyceGuest : NSObject <VZVirtualMachineDelegate>
@property(strong) VZVirtualMachine *vm;
@property(strong) dispatch_queue_t q;
@property(strong) dispatch_semaphore_t over;
@end
@implementation MyceGuest
- (void)guestDidStopVirtualMachine:(VZVirtualMachine *)vm { dispatch_semaphore_signal(self.over); }
- (void)virtualMachine:(VZVirtualMachine *)vm didStopWithError:(NSError *)e { dispatch_semaphore_signal(self.over); }
@end

static char *myce_text(NSError *e) { return strdup(e.localizedDescription.UTF8String ?: "unknown"); }

// A guest's processors and memory belong to a process of the system's, which
// macOS doesn't name. It is the other one that has the guest's disk open.
static int myce_guest_pid(const char *disk) {
	pid_t p[8];
	int n = proc_listpidspath(PROC_ALL_PIDS, 0, disk, 0, p, sizeof p) / (int)sizeof(pid_t);
	for (int i = 0; i < n; i++) if (p[i] != getpid()) return p[i];
	return 0;
}

static int myce_yield(int pid, int on) { return setpriority(PRIO_DARWIN_PROCESS, pid, on ? PRIO_DARWIN_BG : 0); }

// The guest gets a processor, memory, a console and one socket to this
// program. It gets no network card and no disk.
// Folders in shares, one path a line with r or w before it, appear in the
// guest under the names 0, 1, 2 and so on.
static void *myce_guest_start(const char *kernel, const char *initrd, int cpus, unsigned long long memory, int console, const char *shares, const char *disk, int network, int intel, const char *options, char **err) {
	@autoreleasepool {
		VZLinuxBootLoader *boot = [[VZLinuxBootLoader alloc] initWithKernelURL:[NSURL fileURLWithPath:@(kernel)]];
		boot.initialRamdiskURL = [NSURL fileURLWithPath:@(initrd)];
		boot.commandLine = [@"console=hvc0 rdinit=/init quiet panic=1 " stringByAppendingString:@(options)];
		VZVirtualMachineConfiguration *c = [VZVirtualMachineConfiguration new];
		c.bootLoader = boot;
		c.CPUCount = cpus;
		c.memorySize = memory;
		VZVirtioConsoleDeviceSerialPortConfiguration *port = [[VZVirtioConsoleDeviceSerialPortConfiguration alloc] init];
		port.attachment = [[VZFileHandleSerialPortAttachment alloc] initWithFileHandleForReading:nil
			fileHandleForWriting:[[NSFileHandle alloc] initWithFileDescriptor:console closeOnDealloc:YES]];
		c.serialPorts = @[port];
		c.socketDevices = @[[[VZVirtioSocketDeviceConfiguration alloc] init]];
		c.entropyDevices = @[[[VZVirtioEntropyDeviceConfiguration alloc] init]];
		NSMutableDictionary<NSString *, VZSharedDirectory *> *dirs = [NSMutableDictionary new];
		for (NSString *line in [@(shares) componentsSeparatedByString:@"\n"]) {
			if (line.length < 2) continue;
			dirs[[NSString stringWithFormat:@"%lu", (unsigned long)dirs.count]] = [[VZSharedDirectory alloc]
				initWithURL:[NSURL fileURLWithPath:[line substringFromIndex:1]] readOnly:[line characterAtIndex:0] == 'r'];
		}
		NSMutableArray *fs = [NSMutableArray new];
		if (dirs.count) {
			VZVirtioFileSystemDeviceConfiguration *d = [[VZVirtioFileSystemDeviceConfiguration alloc] initWithTag:@"myce"];
			d.share = [[VZMultipleDirectoryShare alloc] initWithDirectories:dirs];
			[fs addObject:d];
		}
		NSError *e = nil;
		if (intel) {
			VZLinuxRosettaDirectoryShare *r = [[VZLinuxRosettaDirectoryShare alloc] initWithError:&e];
			if (!r) { *err = myce_text(e); return NULL; }
			VZVirtioFileSystemDeviceConfiguration *d = [[VZVirtioFileSystemDeviceConfiguration alloc] initWithTag:@"intel"];
			d.share = r;
			[fs addObject:d];
		}
		c.directorySharingDevices = fs;
		if (network) {
			VZVirtioNetworkDeviceConfiguration *n = [[VZVirtioNetworkDeviceConfiguration alloc] init];
			n.attachment = [[VZNATNetworkDeviceAttachment alloc] init];
			c.networkDevices = @[n];
		}
		if (disk[0]) {
			VZDiskImageStorageDeviceAttachment *a = [[VZDiskImageStorageDeviceAttachment alloc] initWithURL:[NSURL fileURLWithPath:@(disk)]
				readOnly:NO cachingMode:VZDiskImageCachingModeCached synchronizationMode:VZDiskImageSynchronizationModeNone error:&e];
			if (!a) { *err = myce_text(e); return NULL; }
			c.storageDevices = @[[[VZVirtioBlockDeviceConfiguration alloc] initWithAttachment:a]];
		}
		if (![c validateWithError:&e]) { *err = myce_text(e); return NULL; }
		MyceGuest *g = [MyceGuest new];
		g.q = dispatch_queue_create("myce.guest", DISPATCH_QUEUE_SERIAL);
		g.over = dispatch_semaphore_create(0);
		g.vm = [[VZVirtualMachine alloc] initWithConfiguration:c queue:g.q];
		dispatch_semaphore_t done = dispatch_semaphore_create(0);
		__block char *failed = NULL;
		dispatch_async(g.q, ^{
			g.vm.delegate = g;
			[g.vm startWithCompletionHandler:^(NSError *e) {
				if (e) failed = myce_text(e);
				dispatch_semaphore_signal(done);
			}];
		});
		dispatch_semaphore_wait(done, DISPATCH_TIME_FOREVER);
		if (failed) { *err = failed; return NULL; }
		return (void *)CFBridgingRetain(g);
	}
}

static int myce_guest_allowed(void) {
	SecTaskRef t = SecTaskCreateFromSelf(NULL);
	if (!t) return 0;
	CFTypeRef v = SecTaskCopyValueForEntitlement(t, CFSTR("com.apple.security.virtualization"), NULL);
	int yes = v == kCFBooleanTrue;
	if (v) CFRelease(v);
	CFRelease(t);
	return yes;
}

static int myce_guest_intel(void) { return [VZLinuxRosettaDirectoryShare availability] == VZLinuxRosettaAvailabilityInstalled; }

static int myce_guest_dial(void *p, unsigned int port, char **err) {
	@autoreleasepool {
		MyceGuest *g = (__bridge MyceGuest *)p;
		dispatch_semaphore_t done = dispatch_semaphore_create(0);
		__block int fd = -1;
		__block char *failed = NULL;
		dispatch_async(g.q, ^{
			if (g.vm.state != VZVirtualMachineStateRunning) {
				failed = strdup("the guest has stopped");
				dispatch_semaphore_signal(done);
				return;
			}
			[(VZVirtioSocketDevice *)g.vm.socketDevices[0] connectToPort:port completionHandler:^(VZVirtioSocketConnection *k, NSError *e) {
				if (e) failed = myce_text(e); else fd = dup(k.fileDescriptor);
				dispatch_semaphore_signal(done);
			}];
		});
		dispatch_semaphore_wait(done, DISPATCH_TIME_FOREVER);
		*err = failed;
		return fd;
	}
}

static void myce_guest_wait(void *p) {
	MyceGuest *g = (__bridge MyceGuest *)p;
	dispatch_semaphore_wait(g.over, DISPATCH_TIME_FOREVER);
	dispatch_semaphore_signal(g.over);
}

static char *myce_guest_pause(void *p, int on) {
	@autoreleasepool {
		MyceGuest *g = (__bridge MyceGuest *)p;
		dispatch_semaphore_t done = dispatch_semaphore_create(0);
		__block char *failed = NULL;
		void (^over)(NSError *) = ^(NSError *e) {
			if (e) failed = myce_text(e);
			dispatch_semaphore_signal(done);
		};
		dispatch_async(g.q, ^{
			if (on && g.vm.canPause) [g.vm pauseWithCompletionHandler:over];
			else if (!on && g.vm.canResume) [g.vm resumeWithCompletionHandler:over];
			else dispatch_semaphore_signal(done);
		});
		dispatch_semaphore_wait(done, DISPATCH_TIME_FOREVER);
		return failed;
	}
}

static void myce_guest_stop(void *p) {
	MyceGuest *g = (__bridge MyceGuest *)p;
	dispatch_async(g.q, ^{
		if (g.vm.canStop) [g.vm stopWithCompletionHandler:^(NSError *e) { dispatch_semaphore_signal(g.over); }];
		else dispatch_semaphore_signal(g.over);
	});
}
*/
import "C"

import (
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

// GuestOS is what processes from elsewhere find here.
const GuestOS = "linux"

type vz struct {
	p    unsafe.Pointer
	pid  C.int // the process that is the guest, 0 if not found
	stop sync.Once
}

func cError(e *C.char) error {
	if e == nil {
		return nil
	}
	defer C.free(unsafe.Pointer(e))
	return errors.New("guest: " + C.GoString(e))
}

// Guests reports whether macOS lets this program start guests: it must have
// been signed for that.
func Guests() bool { return C.myce_guest_allowed() != 0 }

// Intel reports whether guests here can run Intel programs: Apple's
// translator is on this machine.
func Intel() bool { return C.myce_guest_intel() != 0 }

func flag(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// startGuest boots kernel with initrd in its own virtual machine. Nothing on
// its disk survives a crash of this one.
func startGuest(kernel, initrd string, m Machine, console *os.File) (guest, error) {
	var list strings.Builder
	for _, s := range m.Shares {
		if strings.Contains(s.Path, "\n") {
			return nil, errors.New("guest: a folder name with a line break can't be shared")
		}
		list.WriteString(map[bool]string{true: "r", false: "w"}[s.ReadOnly] + s.Path + "\n")
	}
	l := C.CString(list.String())
	defer C.free(unsafe.Pointer(l))
	k, i, dk := C.CString(kernel), C.CString(initrd), C.CString(m.Disk)
	defer C.free(unsafe.Pointer(dk))
	defer C.free(unsafe.Pointer(k))
	defer C.free(unsafe.Pointer(i))
	fd, err := syscall.Dup(int(console.Fd()))
	if err != nil {
		return nil, err
	}
	var e *C.char
	options := sameProcessor
	if m.Network {
		options += " ip=dhcp"
	}
	o := C.CString(options)
	defer C.free(unsafe.Pointer(o))
	p := C.myce_guest_start(k, i, C.int(m.CPUs), C.ulonglong(m.Memory), C.int(fd), l, dk, flag(m.Network), flag(m.Intel), o, &e)
	if p == nil {
		return nil, cError(e)
	}
	return &vz{p: p, pid: C.myce_guest_pid(dk)}, nil
}

func (g *vz) dial(port uint32) (*os.File, error) {
	var e *C.char
	fd := C.myce_guest_dial(g.p, C.uint(port), &e)
	if fd < 0 {
		return nil, cError(e)
	}
	syscall.CloseOnExec(int(fd))
	_ = syscall.SetNonblock(int(fd), true)
	return os.NewFile(uintptr(fd), "guest"), nil
}

func (g *vz) pause(on bool) error {
	n := C.int(0)
	if on {
		n = 1
	}
	return cError(C.myce_guest_pause(g.p, n))
}

func (g *vz) yield(on bool) error {
	if g.pid == 0 {
		return errors.New("guest: the process it runs in was not found")
	}
	if n, err := C.myce_yield(g.pid, flag(on)); n != 0 {
		return err
	}
	return nil
}

func (g *vz) wait() { C.myce_guest_wait(g.p); runtime.KeepAlive(g) }
func (g *vz) close() {
	g.stop.Do(func() { C.myce_guest_stop(g.p) })
}
