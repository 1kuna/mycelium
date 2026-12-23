package runtime

/*
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <stdlib.h>
#include <CoreFoundation/CoreFoundation.h>
#include <IOKit/IOKitLib.h>

typedef struct { int pid; long long ns; } myce_gpu_use;

// Each process that uses the GPU holds user clients under the accelerator,
// and each client keeps the GPU time of its command queues.
static int myce_gpu_clients(myce_gpu_use *out, int cap) {
	io_iterator_t gpus;
	if (IOServiceGetMatchingServices(kIOMainPortDefault, IOServiceMatching("IOAccelerator"), &gpus) != KERN_SUCCESS) return -1;
	int n = 0;
	for (io_object_t gpu; (gpu = IOIteratorNext(gpus)); IOObjectRelease(gpu)) {
		io_iterator_t clients;
		if (IORegistryEntryGetChildIterator(gpu, kIOServicePlane, &clients) != KERN_SUCCESS) continue;
		for (io_object_t c; (c = IOIteratorNext(clients)); IOObjectRelease(c)) {
			CFTypeRef who = IORegistryEntryCreateCFProperty(c, CFSTR("IOUserClientCreator"), kCFAllocatorDefault, 0);
			CFTypeRef use = IORegistryEntryCreateCFProperty(c, CFSTR("AppUsage"), kCFAllocatorDefault, 0);
			char name[64];
			int pid = 0;
			if (who && CFGetTypeID(who) == CFStringGetTypeID() && CFStringGetCString(who, name, sizeof name, kCFStringEncodingUTF8)) sscanf(name, "pid %d", &pid);
			if (pid && use && CFGetTypeID(use) == CFArrayGetTypeID() && n < cap) {
				long long total = 0;
				for (CFIndex i = 0; i < CFArrayGetCount(use); i++) {
					CFTypeRef queue = CFArrayGetValueAtIndex(use, i);
					long long ns = 0;
					if (CFGetTypeID(queue) != CFDictionaryGetTypeID()) continue;
					CFTypeRef v = CFDictionaryGetValue(queue, CFSTR("accumulatedGPUTime"));
					if (v && CFGetTypeID(v) == CFNumberGetTypeID() && CFNumberGetValue(v, kCFNumberSInt64Type, &ns)) total += ns;
				}
				out[n++] = (myce_gpu_use){pid, total};
			}
			if (who) CFRelease(who);
			if (use) CFRelease(use);
		}
		IOObjectRelease(clients);
	}
	IOObjectRelease(gpus);
	return n;
}

// Percent of the time the GPU was busy; -1 when the driver does not say.
static int myce_gpu_busy(void) {
	io_service_t gpu = IOServiceGetMatchingService(kIOMainPortDefault, IOServiceMatching("IOAccelerator"));
	if (!gpu) return -1;
	CFTypeRef stats = IORegistryEntryCreateCFProperty(gpu, CFSTR("PerformanceStatistics"), kCFAllocatorDefault, 0);
	IOObjectRelease(gpu);
	int busy = -1;
	if (stats && CFGetTypeID(stats) == CFDictionaryGetTypeID()) {
		CFTypeRef v = CFDictionaryGetValue(stats, CFSTR("Device Utilization %"));
		if (v && CFGetTypeID(v) == CFNumberGetTypeID()) CFNumberGetValue(v, kCFNumberIntType, &busy);
	}
	if (stats) CFRelease(stats);
	return busy;
}
*/
import "C"

import (
	"context"

	"mycelium/v7/contract"
)

// computeMemory is what each process has used of the GPU, read once per sample.
type computeMemory struct {
	read    bool
	seconds map[int]float64
}

func readComputeMemory(context.Context) computeMemory {
	var clients [4096]C.myce_gpu_use
	n := C.myce_gpu_clients(&clients[0], C.int(len(clients)))
	if n < 0 {
		return computeMemory{}
	}
	out := computeMemory{read: true, seconds: map[int]float64{}}
	for _, c := range clients[:n] {
		out.seconds[int(c.pid)] += float64(c.ns) / 1e9
	}
	return out
}

// DevicesBusy is each GPU's own activity since the driver's last update, 0
// to 1, by everything on the machine.
func DevicesBusy(_ context.Context, devices []contract.Device) map[string]float64 {
	busy := C.myce_gpu_busy()
	if busy < 0 || len(devices) != 1 {
		return nil
	}
	return map[string]float64{devices[0].ID: float64(busy) / 100}
}
