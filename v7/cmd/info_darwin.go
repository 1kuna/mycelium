//go:build darwin && cgo

package main

// The embedded Info.plist gives the Mac binary the bundle identifier its
// signature and macOS Local Network approval are keyed on. Without it a
// launchd worker on a headless Mac gets EHOSTUNREACH for every LAN address.

/*
#cgo LDFLAGS: -Wl,-sectcreate,__TEXT,__info_plist,${SRCDIR}/Info.plist
*/
import "C"
