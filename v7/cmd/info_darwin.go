//go:build darwin && cgo

package main

// The embedded Info.plist names the Mac binary and gives macOS the text for
// its Local Network prompt. The approval itself follows the signing
// identifier (io.github.1kuna.mycelium, set by codesign) and the installed
// path; see v7/install/macos_identity.go for how upgrades keep it.

/*
#cgo LDFLAGS: -Wl,-sectcreate,__TEXT,__info_plist,${SRCDIR}/Info.plist
*/
import "C"
