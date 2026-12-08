package runtime

import (
	"bytes"
	"os"
	"strconv"
	"testing"

	"mycelium/v7/contract"
)

// enforcers is every Linux confiner this host can run, each forced.
func enforcers(*testing.T) map[string]contract.Runner {
	exe, _ := os.Executable()
	out := map[string]contract.Runner{}
	if m := sandboxMode(); m.enforcer == "bwrap" {
		r := &Runner{cfg: Config{Slice: testSlice()}}
		r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: m.tool} })
		out["bwrap"] = r
	}
	if landlockABI() >= 1 {
		r := &Runner{cfg: Config{}}
		r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "landlock"} })
		out["landlock"] = r
	}
	return out
}

func procEnv(pid int) (argv, env []string, err error) {
	dir := "/proc/" + strconv.Itoa(pid)
	cmdline, err := os.ReadFile(dir + "/cmdline")
	if err != nil {
		return nil, nil, err
	}
	environ, err := os.ReadFile(dir + "/environ")
	if err != nil {
		return nil, nil, err
	}
	split := func(b []byte) []string {
		var out []string
		for _, f := range bytes.Split(bytes.TrimRight(b, "\x00"), []byte{0}) {
			if len(f) > 0 {
				out = append(out, string(f))
			}
		}
		return out
	}
	return split(cmdline), split(environ), nil
}
