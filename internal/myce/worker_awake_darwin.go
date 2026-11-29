//go:build darwin && cgo

package myce

/*
#cgo LDFLAGS: -framework IOKit -framework CoreFoundation
#include <IOKit/pwr_mgt/IOPMLib.h>

static void setAwakeAssertion(IOPMAssertionID *id, CFStringRef kind, int wanted) {
	if (wanted && *id == kIOPMNullAssertionID) {
		IOPMAssertionID created;
		if (IOPMAssertionCreateWithName(kind, kIOPMAssertionLevelOn,
		    CFSTR("Mycelium worker lending on AC"), &created) == kIOReturnSuccess) {
			*id = created;
		}
	} else if (!wanted && *id != kIOPMNullAssertionID) {
		if (IOPMAssertionRelease(*id) == kIOReturnSuccess) {
			*id = kIOPMNullAssertionID;
		}
	}
}

static void setWorkerAwake(IOPMAssertionID *idle, IOPMAssertionID *system, int wanted) {
	setAwakeAssertion(idle, kIOPMAssertionTypePreventUserIdleSystemSleep, wanted);
	setAwakeAssertion(system, kIOPMAssertionTypePreventSystemSleep, wanted);
}
*/
import "C"

func localWorkerAwake() func(bool) bool {
	var idle, system C.IOPMAssertionID
	return func(wanted bool) bool {
		var on C.int
		if wanted {
			on = 1
		}
		C.setWorkerAwake(&idle, &system, on)
		return idle != C.kIOPMNullAssertionID || system != C.kIOPMNullAssertionID
	}
}
