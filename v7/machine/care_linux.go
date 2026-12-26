package machine

import (
	"errors"
	"io"
	"os"
	"strings"
	"time"
)

const linuxState = "/var/lib/myce-dedicate"

// Care runs on the worker heartbeat. Only the root timer runs system probes.
func Care() string {
	if msg, err := os.ReadFile(linuxState + "/undoing"); err == nil {
		return string(msg)
	}
	if _, err := os.Stat(linuxState + "/original"); errors.Is(err, os.ErrNotExist) {
		return ""
	}
	f, err := os.Open(linuxState + "/status")
	if err != nil {
		return "machine checks have not reported"
	}
	defer f.Close()
	st, err := f.Stat()
	// Same four missed five-minute checks as the Mac helper.
	if err != nil || time.Since(st.ModTime()) > 4*5*time.Minute {
		return "machine checks stopped; inspect myce-care.timer"
	}
	data, err := io.ReadAll(f)
	if err != nil || len(data) == 0 {
		return "machine checks unreadable"
	}
	return strings.TrimSpace(string(data))
}
