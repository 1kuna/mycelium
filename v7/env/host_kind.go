package env

import (
	"os/exec"
	"runtime"
	"strings"
	"sync"
)

// HostKind names the machines that can run each other's built images: the
// OS, architecture, and the macOS major or C library version uv chose
// wheels for and source builds linked against. It is empty, and nothing is
// shared, when that version cannot be read.
var HostKind = sync.OnceValue(func() string {
	command := []string{"/usr/bin/getconf", "GNU_LIBC_VERSION"} // glibc 2.39
	if runtime.GOOS == "darwin" {
		command = []string{"/usr/bin/sw_vers", "-productVersion"} // 27.0.1
	}
	out, err := exec.Command(command[0], command[1:]...).Output()
	version := strings.TrimSpace(string(out))
	if err != nil || version == "" {
		return ""
	}
	if runtime.GOOS == "darwin" {
		version, _, _ = strings.Cut(version, ".")
	}
	return runtime.GOOS + "/" + runtime.GOARCH + "/" + version
})
