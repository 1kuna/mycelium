package probe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// keptFor is how long cache that a drop left behind counts as impossible to
// free. It may only have been in use at that moment.
const keptFor = 10 * time.Minute

// keptCache is what the last drop could not free, so that the next plan does
// not count on it.
type keptCache struct {
	sync.Mutex
	bytes uint64
	at    time.Time
}

var kept keptCache

func (k *keptCache) set(bytes uint64, now time.Time) {
	k.Lock()
	defer k.Unlock()
	k.bytes, k.at = bytes, now
}

// outOf is the part of clean that a drop would free now.
func (k *keptCache) outOf(clean uint64, now time.Time) uint64 {
	k.Lock()
	defer k.Unlock()
	if now.Sub(k.at) > keptFor {
		k.bytes = 0
	}
	k.bytes = min(k.bytes, clean)
	return clean - k.bytes
}

// cleanCache is the file cache that no program has mapped and that needs no
// writing first. Shared memory is not on these lists.
func cleanCache(meminfo map[string]uint64) (uint64, bool) {
	for _, key := range [...]string{"Active(file)", "Inactive(file)", "Mapped", "Dirty", "Writeback"} {
		if _, ok := meminfo[key]; !ok {
			return 0, false
		}
	}
	cache := contract.AddBytes(meminfo["Active(file)"], meminfo["Inactive(file)"])
	unavailable := contract.AddBytes(contract.AddBytes(meminfo["Mapped"], meminfo["Dirty"]), meminfo["Writeback"])
	return cache - min(cache, unavailable), true
}

func mayDrop() bool { return unix.Access(dropSocket(os.Getuid()), unix.W_OK) == nil }

// CacheAdvice says how an administrator lets this user's worker have file
// cache dropped, or "" where it can or would never need to.
func CacheAdvice(ctx context.Context) string {
	inv, err := CurrentInventory(ctx, "")
	if err != nil || mayDrop() || !slices.ContainsFunc(inv.Devices, contract.Device.UnifiedCUDA) {
		return ""
	}
	return contract.CacheNeedsPermission
}

// DropCache has the machine's helper drop all clean file cache that no program
// has mapped. Programs keep their memory, and read files again as they need
// them.
func (p *local) DropCache(ctx context.Context) error {
	err := askForDrop(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	m, readErr := meminfo()
	if clean, ok := cleanCache(m); readErr == nil && ok {
		// What is left can't be freed now, also where the helper failed.
		kept.set(clean, time.Now())
	}
	return errors.Join(err, readErr)
}

func askForDrop(ctx context.Context) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", dropSocket(os.Getuid()))
	if err != nil {
		return fmt.Errorf("ask for the file cache to be dropped: %w", err)
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	conn.SetDeadline(time.Now().Add(time.Minute))       // other launches wait for this one
	said, err := io.ReadAll(io.LimitReader(conn, 1024)) // the helper closes it when it is done
	if text := strings.TrimSpace(string(said)); err != nil || text != dropped {
		return fmt.Errorf("the file cache was not dropped: the helper said %q: %v", text, err)
	}
	return nil
}

const dropped = "dropped"

func dropUnit(uid int) string   { return fmt.Sprintf("myce-drop-cache-%d", uid) }
func dropSocket(uid int) string { return "/run/" + dropUnit(uid) + ".sock" }

// dropUnits let user uid have the file cache dropped and nothing else: a
// connection starts the helper, which reads nothing from it. It doesn't write
// unsaved files out first (sync): that waits for every disk, a stalled one too.
func dropUnits(uid int) map[string]string {
	name := filepath.Join("/etc/systemd/system", dropUnit(uid))
	return map[string]string{
		name + ".socket": fmt.Sprintf(`[Unit]
Description=Lets a Mycelium worker have clean file cache dropped

[Socket]
ListenStream=%s
SocketUser=%d
SocketMode=0600
Accept=yes
RemoveOnStop=yes

[Install]
WantedBy=sockets.target
`, dropSocket(uid), uid),
		name + "@.service": fmt.Sprintf(`[Unit]
Description=Drop clean file cache for a Mycelium worker
CollectMode=inactive-or-failed

[Service]
Type=oneshot
TimeoutStartSec=60
ExecStart=/bin/sh -c 'echo 1 > /proc/sys/vm/drop_caches && echo %s'
StandardInput=null
StandardOutput=socket
CapabilityBoundingSet=
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateNetwork=yes
`, dropped),
	}
}

// UndoDrops is the shell command that removes user uid's helper as root, or ""
// where there is none. The socket's file goes last, so a repeat finishes it.
func UndoDrops(uid int) string {
	base := filepath.Join("/etc/systemd/system", dropUnit(uid))
	if _, err := os.Stat(base + ".socket"); errors.Is(err, os.ErrNotExist) {
		return ""
	}
	return fmt.Sprintf("systemctl disable --now %s.socket && rm -f %s@.service && rm -f %s.socket && systemctl daemon-reload", dropUnit(uid), base, base)
}

// AllowDrops sets the helper up for user uid's worker, or removes it. It runs
// as root.
func AllowDrops(ctx context.Context, uid int, allow bool) error {
	do := UndoDrops(uid)
	if allow {
		for path, text := range dropUnits(uid) {
			if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
				return err
			}
		}
		socket := dropUnit(uid) + ".socket"
		do = fmt.Sprintf("systemctl daemon-reload && systemctl enable %s && systemctl restart %s", socket, socket)
	}
	if out, err := exec.CommandContext(ctx, "/bin/sh", "-c", do).CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", do, err, out)
	}
	return nil
}
