package runtime

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func enforcers(*testing.T) map[string]contract.Runner {
	if len(Sandboxes()) == 0 {
		return nil
	}
	return map[string]contract.Runner{"seatbelt": New(Config{})}
}

// procEnv reads a same-user process's arguments and environment
// (KERN_PROCARGS2: argc, the executable path, then argv and envp).
func procEnv(pid int) (argv, env []string, err error) {
	b, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return nil, nil, err
	}
	if len(b) < 4 {
		return nil, nil, fmt.Errorf("procargs2 of %d: short", pid)
	}
	argc := int(binary.LittleEndian.Uint32(b))
	b = b[4:]
	i := bytes.IndexByte(b, 0) // the executable path
	if i < 0 {
		return nil, nil, fmt.Errorf("procargs2 of %d: no path", pid)
	}
	b = bytes.TrimLeft(b[i:], "\x00")
	for _, f := range bytes.Split(b, []byte{0}) {
		if len(argv) < argc {
			argv = append(argv, string(f))
			continue
		}
		if len(f) == 0 {
			break
		}
		env = append(env, string(f))
	}
	return argv, env, nil
}
