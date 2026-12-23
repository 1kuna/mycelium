package carry

import (
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func ready() string {
	if err := unix.Access("/dev/kvm", unix.R_OK|unix.W_OK); err != nil {
		return "this account can't open /dev/kvm"
	}
	return ""
}

func totalMemory() int64 {
	var s unix.Sysinfo_t
	unix.Sysinfo(&s)
	return int64(s.Totalram) * int64(s.Unit)
}

func start(g guestConfig, console io.Writer) (*exec.Cmd, error) {
	type m = map[string]any
	b, err := json.Marshal(m{
		"boot-source":    m{"kernel_image_path": g.kernel, "initrd_path": g.initrd, "boot_args": g.cmdline("ttyS0") + " reboot=k"},
		"drives":         []m{{"drive_id": "c", "path_on_host": g.disk, "is_root_device": false, "is_read_only": false, "cache_type": "Writeback"}},
		"machine-config": m{"vcpu_count": g.cpus, "mem_size_mib": g.memory},
		"vsock":          m{"guest_cid": 3, "uds_path": g.sock},
	})
	if err != nil {
		return nil, err
	}
	at := filepath.Join(g.dir, "vm.json")
	if err := os.WriteFile(at, b, 0o600); err != nil {
		return nil, err
	}
	// A stop is for the command's save, not for the machine under it.
	c := exec.Command("/bin/sh", "-c", `trap "" TERM; exec "$0" --no-api --config-file "$1" --level Error`, filepath.Join(Kit(), Tool), at)
	c.Stdout, c.Stderr = console, console
	c.SysProcAttr = &unix.SysProcAttr{Pdeathsig: unix.SIGKILL}
	return c, c.Start()
}

// holds has nothing to do: the guest is in the job's own process tree, and stops with it.
func holds(string, *os.Process) {}
