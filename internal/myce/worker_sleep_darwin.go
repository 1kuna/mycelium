//go:build darwin && cgo

package myce

/*
#cgo CFLAGS: -fblocks
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <IOKit/IOMessage.h>
#include <IOKit/pwr_mgt/IOPMLib.h>
#include <stdint.h>
#include <stdlib.h>

extern void myceWorkerPowerChanged(uintptr_t handle, int sleeping);

typedef struct {
	CFRunLoopRef loop;
	IONotificationPortRef port;
	io_connect_t root;
	io_object_t notifier;
	uintptr_t handle;
} WorkerPower;

static void workerPowerChanged(void *ref, io_service_t service, natural_t event, void *argument) {
	WorkerPower *power = ref;
	switch (event) {
	case kIOMessageSystemWillSleep:
		myceWorkerPowerChanged(power->handle, 1);
		// Fall through: both events must be acknowledged, never vetoed.
	case kIOMessageCanSystemSleep:
		IOAllowPowerChange(power->root, (intptr_t)argument);
		break;
	case kIOMessageSystemHasPoweredOn:
		myceWorkerPowerChanged(power->handle, 0);
		break;
	}
}

static WorkerPower *registerWorkerPower(uintptr_t handle) {
	WorkerPower *power = calloc(1, sizeof(WorkerPower));
	if (!power) return NULL;
	power->handle = handle;
	power->root = IORegisterForSystemPower(power, &power->port, workerPowerChanged, &power->notifier);
	if (!power->root) {
		free(power);
		return NULL;
	}
	power->loop = CFRunLoopGetCurrent();
	CFRunLoopAddSource(power->loop, IONotificationPortGetRunLoopSource(power->port), kCFRunLoopDefaultMode);
	return power;
}

static void stopWorkerPower(WorkerPower *power) {
	CFRunLoopRef loop = power->loop;
	CFRetain(loop);
	CFRunLoopPerformBlock(loop, kCFRunLoopDefaultMode, ^{
		CFRunLoopStop(CFRunLoopGetCurrent());
	});
	CFRunLoopWakeUp(loop);
	CFRelease(loop);
}

static void unregisterWorkerPower(WorkerPower *power) {
	CFRunLoopRemoveSource(power->loop, IONotificationPortGetRunLoopSource(power->port), kCFRunLoopDefaultMode);
	IODeregisterForSystemPower(&power->notifier);
	IONotificationPortDestroy(power->port);
	IOServiceClose(power->root);
	free(power);
}
*/
import "C"

import (
	"errors"
	"runtime"
	"runtime/cgo"
)

//export myceWorkerPowerChanged
func myceWorkerPowerChanged(handle C.uintptr_t, sleeping C.int) {
	cgo.Handle(handle).Value().(func(bool))(sleeping != 0)
}

func localWorkerSleep(changed func(bool)) (func(), error) {
	handle := cgo.NewHandle(changed)
	ready := make(chan *C.WorkerPower, 1)
	done := make(chan struct{})
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		defer close(done)
		defer handle.Delete()
		p := C.registerWorkerPower(C.uintptr_t(handle))
		ready <- p
		if p != nil {
			C.CFRunLoopRun()
			C.unregisterWorkerPower(p)
		}
	}()
	p := <-ready
	if p == nil {
		<-done
		return nil, errors.New("IORegisterForSystemPower failed")
	}
	return func() {
		C.stopWorkerPower(p)
		<-done
	}, nil
}
