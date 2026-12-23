package wsl

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/windows/registry"
)

const ubuntuImage = "https://releases.ubuntu.com/noble/ubuntu-24.04.5-wsl-amd64.wsl"
const ubuntuSHA256 = "bb415d824822c4b878125729af451a5d18fb13d1cf5cbed9a7393ad64ac6039e"

const wslConf = `[automount]
enabled=false
mountFsTab=false
[interop]
enabled=false
appendWindowsPath=false
[boot]
systemd=true
`

const service = `[Unit]
Description=Mycelium Linux runtime bridge
ConditionPathIsMountPoint=/mnt/mycelium
[Service]
Type=simple
ExecStart=/usr/local/libexec/myce _wsl-bridge serve
Delegate=yes
`

// Location finds only the controller's own registration under the current
// Windows account. The registry stores the VHD location selected by WSL.
func Location(name string) (string, error) {
	if !strings.HasPrefix(name, "Mycelium-") {
		return "", errors.New("expected a Mycelium distro name")
	}
	base, err := registry.OpenKey(registry.CURRENT_USER, `Software\Microsoft\Windows\CurrentVersion\Lxss`, registry.ENUMERATE_SUB_KEYS)
	if err != nil {
		return "", err
	}
	defer base.Close()
	keys, err := base.ReadSubKeyNames(-1)
	if err != nil {
		return "", err
	}
	for _, key := range keys {
		child, err := registry.OpenKey(base, key, registry.QUERY_VALUE)
		if err != nil {
			return "", err
		}
		dist, _, _ := child.GetStringValue("DistributionName")
		location, _, err := child.GetStringValue("BasePath")
		child.Close()
		if dist == name {
			return strings.TrimPrefix(location, `\\?\`), err
		}
	}
	return "", os.ErrNotExist
}

// ErrRestart: Windows turns WSL2 on at its next start.
var ErrRestart = errors.New("restart Windows to finish turning on WSL2; Mycelium then carries on by itself")

// Enable turns on WSL2 where Windows doesn't have it yet. wsl.exe asks for
// administrator approval itself, and exits 0 even when a restart is due, so
// what counts is whether WSL2 is there afterwards.
func Enable(ctx context.Context, report func(string)) error {
	if enabled(ctx) {
		return nil
	}
	report("Installing WSL2 from Microsoft. Approve the Windows prompt")
	if err := wslRun(CommandLine(ctx, "--install", "--no-distribution"), "install WSL2 (Windows needs your approval)"); err != nil {
		return err
	}
	if !enabled(ctx) {
		return ErrRestart
	}
	return nil
}

// enabled: the inbox wsl.exe stub fails --version until WSL is installed,
// and WSL2 itself needs the Virtual Machine Platform's compute service.
func enabled(ctx context.Context) bool {
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, `SYSTEM\CurrentControlSet\Services\vmcompute`, registry.QUERY_VALUE)
	if err != nil {
		return false
	}
	key.Close()
	return CommandLine(ctx, "--version").Run() == nil
}

// Progress reports what Provision is doing; done and total count bytes
// while the image downloads and are zero otherwise.
type Progress func(detail string, done, total int64)

func Provision(ctx context.Context, distro, path, worker string, report Progress) error {
	vhd := filepath.Join(path, "wsl")
	location, err := Location(distro)
	if errors.Is(err, os.ErrNotExist) {
		image, err := rootFS(ctx, path, report)
		if err != nil {
			return err
		}
		report("Importing the Mycelium WSL2 distro", 0, 0)
		if err := wslRun(CommandLine(ctx, "--import", distro, vhd, image, "--version", "2"), "import the Mycelium WSL2 distro"); err != nil {
			return err
		}
		location, err = Location(distro)
		if err != nil {
			return err
		}
		_ = os.Remove(image)
	} else if err != nil {
		return err
	}
	if !strings.EqualFold(filepath.Clean(location), filepath.Clean(vhd)) {
		return errors.New("the Mycelium distro is registered on a different data drive")
	}

	// The first boot only writes the distro policy. Stop this new dedicated
	// guest so WSL applies the policy before we mount job storage.
	report("Configuring the WSL2 distro", 0, 0)
	cmd := GuestCommand(ctx, distro, "/bin/sh", "-ec", "cat > /etc/wsl.conf")
	cmd.Stdin = strings.NewReader(wslConf)
	if err := wslRun(cmd, "configure the Mycelium WSL2 distro"); err != nil {
		return err
	}
	if err := Terminate(ctx, distro); err != nil {
		return err
	}
	report("Installing the Linux runtime", 0, 0)
	if err := RefreshRuntime(ctx, distro, worker); err != nil {
		return err
	}
	unit := GuestCommand(ctx, distro, "/bin/sh", "-ec", "cat > /etc/systemd/system/mycelium-bridge.service && systemctl daemon-reload")
	unit.Stdin = strings.NewReader(service)
	if err := wslRun(unit, "install the Linux runtime service"); err != nil {
		return err
	}
	report("Installing Linux packages (bubblewrap, python3)", 0, 0)
	packages := GuestCommand(ctx, distro, "/bin/sh", "-ec",
		"apt-get update && DEBIAN_FRONTEND=noninteractive apt-get -y --no-install-recommends install bubblewrap ca-certificates python3")
	if err := wslRun(packages, "install WSL confinement dependencies"); err != nil {
		return err
	}
	return Terminate(ctx, distro)
}

// RefreshRuntime replaces the bundled bridge's binary while the worker has
// no custody. Keep the current bridge if writing the new binary fails.
func RefreshRuntime(ctx context.Context, distro, worker string) error {
	tool := GuestCommand(ctx, distro, "/bin/sh", "-ec", `
install -d /usr/local/libexec
tmp=$(mktemp /usr/local/libexec/.myce.XXXXXX)
trap 'rm -f "$tmp"' EXIT
cat >"$tmp"
chmod 0755 "$tmp"
if ! cmp -s "$tmp" /usr/local/libexec/myce; then
    if systemctl is-active --quiet mycelium-bridge.service; then
        systemctl stop mycelium-bridge.service
    fi
    mv -f "$tmp" /usr/local/libexec/myce
fi
`)
	bin, err := os.Open(worker)
	if err != nil {
		return err
	}
	defer bin.Close()
	tool.Stdin = bin
	return wslRun(tool, "refresh the bundled Linux runtime")
}

type combinedOutput interface {
	CombinedOutput() ([]byte, error)
}

func wslRun(cmd combinedOutput, what string) error {
	if out, err := cmd.CombinedOutput(); err != nil {
		text := strings.TrimSpace(strings.ReplaceAll(string(out), "\x00", ""))
		if strings.Contains(text, "HCS_E_HYPERV_NOT_INSTALLED") || strings.Contains(text, "0x80370102") {
			return errors.New("virtualization is off on this PC: turn on Intel VT-x or AMD SVM in its BIOS setup, then try again")
		}
		return fmt.Errorf("could not %s: %w: %s", what, err, text)
	}
	return nil
}

func Terminate(ctx context.Context, distro string) error {
	if _, err := Location(distro); err != nil {
		return err
	}
	return wslRun(CommandLine(ctx, "--terminate", distro), "stop the dedicated WSL distro")
}

func Move(ctx context.Context, distro, to string) error {
	if _, err := Location(distro); err != nil {
		return err
	}
	if err := wslRun(CommandLine(ctx, "--manage", distro, "--move", to), "move the dedicated WSL virtual disk"); err != nil {
		return err
	}
	got, err := Location(distro)
	if err != nil {
		return err
	}
	if !strings.EqualFold(filepath.Clean(got), filepath.Clean(to)) {
		return errors.New("WSL did not register the virtual disk at the destination")
	}
	return nil
}

func rootFS(ctx context.Context, dir string, report Progress) (string, error) {
	file := filepath.Join(dir, "ubuntu.wsl")
	report("Checking the Ubuntu image", 0, 0)
	if err := checkImage(file); err == nil {
		return file, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ubuntuImage, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download Ubuntu WSL image: %s", resp.Status)
	}
	out, err := os.CreateTemp(dir, "ubuntu-*.download")
	if err != nil {
		return "", err
	}
	defer os.Remove(out.Name())
	h := sha256.New()
	counter := &downloadCount{report: report, total: resp.ContentLength}
	_, copyErr := io.Copy(io.MultiWriter(out, h, counter), io.LimitReader(resp.Body, 512<<20))
	if err := errors.Join(copyErr, out.Close()); err != nil {
		return "", err
	}
	if hex.EncodeToString(h.Sum(nil)) != ubuntuSHA256 {
		return "", errors.New("Ubuntu WSL image checksum does not match the bundled checksum")
	}
	return file, os.Rename(out.Name(), file)
}

func checkImage(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != ubuntuSHA256 {
		return errors.New("WSL image checksum mismatch")
	}
	return nil
}

// downloadCount reports download progress at most every half second.
type downloadCount struct {
	report Progress
	done   int64
	total  int64
	last   time.Time
}

func (d *downloadCount) Write(p []byte) (int, error) {
	d.done += int64(len(p))
	if now := time.Now(); now.Sub(d.last) >= 500*time.Millisecond || d.done == d.total {
		d.last = now
		d.report("Downloading the Ubuntu image", d.done, max(d.total, 0))
	}
	return len(p), nil
}
