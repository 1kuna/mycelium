package probe

/*
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <mach/mach.h>
#include <notify.h>
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/sysctl.h>
#include <CoreFoundation/CoreFoundation.h>
#include <IOKit/IOKitLib.h>
#include <IOKit/IOMessage.h>
#include <IOKit/ps/IOPowerSources.h>
#include <IOKit/ps/IOPSKeys.h>
#include <IOKit/pwr_mgt/IOPMLib.h>

// Memory no program holds: free pages plus the file cache. The inactive list
// mixes idle application pages with file cache, and more cache sits on the
// active list, so free plus inactive can be gigabytes off in either
// direction. host_statistics64 has the same numbers, but to programs that ask
// often it repeats an old answer, for more than half a second at a time.
static int myce_memory(unsigned long long *avail) {
	unsigned int free = 0, cache = 0;
	size_t n = sizeof free, m = sizeof cache;
	if (sysctlbyname("vm.page_free_count", &free, &n, NULL, 0) != 0) return -1;
	if (sysctlbyname("vm.page_pageable_external_count", &cache, &m, NULL, 0) != 0) return -1;
	*avail = ((unsigned long long)free + cache) * vm_kernel_page_size;
	return 0;
}

// CPU ticks summed over the per-core counters. The host-wide
// HOST_CPU_LOAD_INFO total is a cached aggregate that stays flat for most
// sub-second intervals; the per-core counters advance with every tick.
static int myce_cpu(unsigned long long *busy, unsigned long long *total) {
	natural_t cpus = 0;
	processor_info_array_t info;
	mach_msg_type_number_t n = 0;
	mach_port_t host = mach_host_self();
	kern_return_t r = host_processor_info(host, PROCESSOR_CPU_LOAD_INFO, &cpus, &info, &n);
	mach_port_deallocate(mach_task_self(), host);
	if (r != KERN_SUCCESS) return -1;
	processor_cpu_load_info_t load = (processor_cpu_load_info_t)info;
	unsigned long long b = 0, idle = 0;
	for (natural_t i = 0; i < cpus; i++) {
		unsigned int *t = load[i].cpu_ticks;
		b += (unsigned long long)t[CPU_STATE_USER] + t[CPU_STATE_SYSTEM] + t[CPU_STATE_NICE];
		idle += t[CPU_STATE_IDLE];
	}
	vm_deallocate(mach_task_self(), (vm_address_t)info, n * sizeof(integer_t));
	*busy = b;
	*total = b + idle;
	return 0;
}

// Bytes moved by every block storage driver since boot.
static unsigned long long myce_disk(void) {
	io_iterator_t drivers;
	if (IOServiceGetMatchingServices(kIOMainPortDefault, IOServiceMatching("IOBlockStorageDriver"), &drivers) != KERN_SUCCESS) return 0;
	unsigned long long moved = 0;
	for (io_object_t d; (d = IOIteratorNext(drivers)); IOObjectRelease(d)) {
		CFDictionaryRef stats = IORegistryEntryCreateCFProperty(d, CFSTR("Statistics"), kCFAllocatorDefault, 0);
		if (!stats) continue;
		CFStringRef keys[] = {CFSTR("Bytes (Read)"), CFSTR("Bytes (Write)")};
		for (int i = 0; i < 2; i++) {
			long long n = 0;
			CFNumberRef v = CFDictionaryGetValue(stats, keys[i]);
			if (v && CFNumberGetValue(v, kCFNumberSInt64Type, &n)) moved += n;
		}
		CFRelease(stats);
	}
	IOObjectRelease(drivers);
	return moved;
}

// Seconds since the last keyboard, mouse or trackpad input; -1 if unknown.
static double myce_idle(void) {
	io_service_t hid = IOServiceGetMatchingService(kIOMainPortDefault, IOServiceMatching("IOHIDSystem"));
	if (!hid) return -1;
	CFTypeRef v = IORegistryEntryCreateCFProperty(hid, CFSTR("HIDIdleTime"), kCFAllocatorDefault, 0);
	IOObjectRelease(hid);
	if (!v) return -1;
	long long ns = -1;
	if (CFGetTypeID(v) == CFNumberGetTypeID()) CFNumberGetValue((CFNumberRef)v, kCFNumberSInt64Type, &ns);
	CFRelease(v);
	return ns < 0 ? -1 : ns / 1e9;
}

static void myce_power(int *ac, int *battery) {
	*ac = 0; *battery = 0;
	CFTypeRef info = IOPSCopyPowerSourcesInfo();
	if (!info) return;
	CFStringRef src = IOPSGetProvidingPowerSourceType(info);
	*ac = src && CFStringCompare(src, CFSTR(kIOPMACPowerKey), 0) == kCFCompareEqualTo;
	CFArrayRef list = IOPSCopyPowerSourcesList(info);
	for (CFIndex i = 0; list && i < CFArrayGetCount(list); i++) {
		CFDictionaryRef d = IOPSGetPowerSourceDescription(info, CFArrayGetValueAtIndex(list, i));
		CFStringRef type = d ? CFDictionaryGetValue(d, CFSTR(kIOPSTypeKey)) : NULL;
		if (type && CFStringCompare(type, CFSTR(kIOPSInternalBatteryType), 0) == kCFCompareEqualTo) *battery = 1;
	}
	if (list) CFRelease(list);
	CFRelease(info);
}

// Thermal pressure: 0 nominal, 1 moderate, 2 heavy, 3 trapping, 4 sleeping.
static int myce_thermal(void) {
	static int token = -1;
	if (token < 0 && notify_register_check("com.apple.system.thermalpressurelevel", &token) != NOTIFY_STATUS_OK) return -1;
	uint64_t state = 0;
	if (notify_get_state(token, &state) != NOTIFY_STATUS_OK) return -1;
	return (int)state;
}

// System sleep notices, written as one byte to a pipe from a run-loop thread.
// The sleep is held (up to the system's 30 s) until the worker has sent its
// notice and calls myce_allow_sleep.
static io_connect_t myce_root;
static int myce_sleep_fd = -1;
static long myce_sleep_id = 0;
static pthread_mutex_t myce_sleep_mu = PTHREAD_MUTEX_INITIALIZER;

static void myce_allow_sleep(void) {
	pthread_mutex_lock(&myce_sleep_mu);
	if (myce_sleep_id) IOAllowPowerChange(myce_root, myce_sleep_id);
	myce_sleep_id = 0;
	pthread_mutex_unlock(&myce_sleep_mu);
}

static void myce_power_cb(void *ref, io_service_t svc, natural_t type, void *arg) {
	switch (type) {
	case kIOMessageSystemWillSleep:
		pthread_mutex_lock(&myce_sleep_mu);
		myce_sleep_id = (long)arg;
		pthread_mutex_unlock(&myce_sleep_mu);
		write(myce_sleep_fd, "s", 1);
		break;
	case kIOMessageCanSystemSleep:
		IOAllowPowerChange(myce_root, (long)arg);
		break;
	}
}

static void *myce_power_loop(void *unused) {
	IONotificationPortRef port;
	io_object_t notifier;
	myce_root = IORegisterForSystemPower(NULL, &port, myce_power_cb, &notifier);
	if (!myce_root) return NULL;
	CFRunLoopAddSource(CFRunLoopGetCurrent(), IONotificationPortGetRunLoopSource(port), kCFRunLoopCommonModes);
	CFRunLoopRun();
	return NULL;
}

static int myce_sleep_notices(int fd) {
	myce_sleep_fd = fd;
	pthread_t t;
	return pthread_create(&t, NULL, myce_power_loop, NULL);
}
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	goruntime "runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func totalRAM() (uint64, error) { return unix.SysctlUint64("hw.memsize") }

func hostMemory() (contract.Pool, error) {
	total, err := totalRAM()
	if err != nil {
		return contract.Pool{}, err
	}
	var avail C.ulonglong
	if C.myce_memory(&avail) != 0 {
		return contract.Pool{}, errors.New("probe: free memory unavailable")
	}
	return contract.Pool{CapacityBytes: total, FreeBytes: uint64(avail)}, nil
}

func readCPU() (uint64, uint64, error) {
	var busy, total C.ulonglong
	if C.myce_cpu(&busy, &total) != 0 {
		return 0, 0, errors.New("probe: host CPU load unavailable")
	}
	return uint64(busy), uint64(total), nil
}

func cpuDemand() float64 {
	var load C.double
	if C.getloadavg(&load, 1) != 1 {
		return 0
	}
	return float64(load)
}

func diskBytes() uint64 { return uint64(C.myce_disk()) }

func osVersion() string {
	v, _ := unix.Sysctl("kern.osproductversion")
	b, _ := unix.Sysctl("kern.osversion")
	return v + " " + b
}

func chassis() string {
	var ac, battery C.int
	C.myce_power(&ac, &battery)
	if battery != 0 {
		return "laptop"
	}
	return "desktop"
}

func containment(string) string { return "none" } // macOS has no kernel memory containment

// OOMD: only Linux has systemd-oomd.
func OOMD(context.Context) string { return "" }

// allowSleep lets an announced sleep proceed.
func allowSleep() { C.myce_allow_sleep() }

// devices are the Apple silicon GPU: one unified Metal device whose memory
// is the machine's RAM (one pool, never counted twice).
func devices(ctx context.Context) ([]contract.Device, error) {
	if goruntime.GOARCH != "arm64" {
		return nil, nil
	}
	out, err := exec.CommandContext(ctx, "/usr/sbin/system_profiler", "SPDisplaysDataType", "-json").Output()
	if err != nil {
		return nil, fmt.Errorf("probe: system_profiler: %w", err)
	}
	ram, err := totalRAM()
	if err != nil {
		return nil, err
	}
	return readMetalDevices(out, ram, osVersion())
}

func readMetalDevices(out []byte, ram uint64, version string) ([]contract.Device, error) {
	var doc struct {
		Displays []map[string]any `json:"SPDisplaysDataType"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		return nil, fmt.Errorf("probe: system_profiler output: %w", err)
	}
	if doc.Displays == nil {
		return nil, errors.New("probe: system_profiler output is missing display data")
	}
	var devs []contract.Device
	for _, d := range doc.Displays {
		if len(d) == 0 {
			return nil, errors.New("probe: system_profiler output has an empty display entry")
		}
		family, hasFamily := d["spdisplays_mtlgpufamilysupport"].(string)
		if _, present := d["spdisplays_mtlgpufamilysupport"]; present && !hasFamily {
			return nil, errors.New("probe: system_profiler output has invalid Metal support data")
		}
		bus, hasBus := d["sppci_bus"].(string)
		if family != "" && (!hasBus || bus == "") {
			return nil, errors.New("probe: system_profiler output has no valid bus for a Metal device")
		}
		if bus != "spdisplays_builtin" {
			continue
		}
		if family == "" {
			return nil, errors.New("probe: system_profiler output has no Metal family for the built-in GPU")
		}
		model, _ := d["sppci_model"].(string)
		cores, _ := d["sppci_cores"].(string)
		devs = append(devs, contract.Device{
			ID: fmt.Sprintf("metal:%d", len(devs)), Platform: "metal", Selector: "mps", Identity: model,
			Fingerprint: fmt.Sprintf("%s %s cores %s macOS %s", model, cores, family, version), MemoryBytes: ram, Unified: true,
		})
	}
	return devs, nil
}

func deviceFree(context.Context, []contract.Device) (map[string]uint64, error) {
	return nil, nil // unified: the RAM pool is the device's memory
}

type owner struct {
	idle     time.Duration // -1 unknown
	ac, cool bool
}

func ownerSignals(context.Context) owner {
	var ac, battery C.int
	C.myce_power(&ac, &battery)
	o := owner{idle: -1, ac: ac != 0}
	if s := float64(C.myce_idle()); s >= 0 {
		o.idle = time.Duration(s * float64(time.Second))
	}
	t := int(C.myce_thermal())
	o.cool = t >= 0 && t < 2 // nominal or moderate
	return o
}

type pressureReading struct{}

func (pressureReading) close() {}

func openPressure() pressureReading { return pressureReading{} }

func (*pressureReading) read(time.Time) bool {
	level, err := unix.SysctlUint32("kern.memorystatus_vm_pressure_level")
	return err == nil && level >= 2 // warn or critical
}

// clocks returns time awake and time including sleep since boot.
func clocks() (time.Duration, time.Duration) {
	var awake, all unix.Timespec
	unix.ClockGettime(unix.CLOCK_UPTIME_RAW, &awake)
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &all)
	return time.Duration(awake.Nano()), time.Duration(all.Nano())
}

var sleepOnce sync.Once
var sleepCh = make(chan struct{}, 1)

// sleepNotices delivers macOS's announcement that the system will sleep.
func sleepNotices() <-chan struct{} {
	sleepOnce.Do(func() {
		listenForSleep(sleepCh, func(fd uintptr) bool {
			return C.myce_sleep_notices(C.int(fd)) == 0
		})
	})
	return sleepCh
}

// listenForSleep starts reading notifications after the platform registers
// the write descriptor. It returns the read end for callers that can stop.
func listenForSleep(notices chan<- struct{}, register func(uintptr) bool) *os.File {
	r, w, err := os.Pipe()
	if err != nil {
		return nil
	}
	if !register(w.Fd()) {
		r.Close()
		w.Close()
		return nil
	}
	go func() {
		defer r.Close()
		// The platform owns only the integer descriptor. Keep the Go file
		// alive for as long as the watcher is reading from the pipe.
		defer w.Close()
		buf := make([]byte, 1)
		for {
			if _, err := r.Read(buf); err != nil {
				return
			}
			select {
			case notices <- struct{}{}:
			default:
			}
		}
	}()
	return r
}
