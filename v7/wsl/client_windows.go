package wsl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"net/rpc/jsonrpc"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
	"mycelium/v7/contract"
)

func CommandLine(ctx context.Context, args ...string) *exec.Cmd {
	dir, err := windows.GetSystemDirectory()
	if err != nil {
		dir = `C:\Windows\System32`
	}
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "wsl.exe"), args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: windows.CREATE_NO_WINDOW}
	return cmd
}

func GuestCommand(ctx context.Context, distro string, args ...string) *exec.Cmd {
	return CommandLine(ctx, append([]string{"--distribution", distro, "--user", "root", "--cd", "/", "--exec"}, args...)...)
}

func Open(ctx, lifetime context.Context, distro, root string) (*Client, error) {
	// The only Windows mount is the chosen runtime directory. Other drives
	// remain unavailable to the dedicated distro and its sandboxed jobs.
	run := GuestCommand(ctx, distro, "/bin/sh", "-euc",
		`mkdir -p "$2"
if ! mountpoint -q "$2"; then
    mount -t drvfs -o metadata "$1" "$2"
fi
systemctl start mycelium-bridge.service`, "mycelium-mount", root, Mount)
	if out, err := run.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("start the dedicated WSL runtime: %w: %s", err, strings.TrimSpace(string(out)))
	}
	c := &Client{root: root, distro: distro, lifetime: lifetime}
	if _, err := c.connection(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// WithBridgeLog adds the guest's own account of why the runtime bridge did
// not start (its last journal lines) to err.
func WithBridgeLog(ctx context.Context, distro string, err error) error {
	logCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	out, logErr := GuestCommand(logCtx, distro, "journalctl", "--unit", "mycelium-bridge.service", "--lines", "12", "--no-pager", "--output", "cat").Output()
	if text := strings.TrimSpace(string(out)); logErr == nil && text != "" {
		return fmt.Errorf("%w\nThe WSL2 runtime reported:\n%s", err, text)
	}
	return err
}

type Client struct {
	root, distro string
	lifetime     context.Context
	mu           sync.Mutex
	conn         *rpc.Client
	closed       bool
}

type pipes struct {
	io.WriteCloser
	reader io.ReadCloser
}

func (p pipes) Read(b []byte) (int, error) { return p.reader.Read(b) }
func (p pipes) Close() error               { return errors.Join(p.reader.Close(), p.WriteCloser.Close()) }

func (c *Client) connection(ctx context.Context) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, rpc.ErrShutdown
	}
	if c.conn != nil {
		return c.conn, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cmd := GuestCommand(c.lifetime, c.distro, Binary, Command, "connect")
		cmd.Stderr = os.Stderr
		in, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			in.Close()
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			in.Close()
			out.Close()
			return nil, err
		}
		r := rpc.NewClientWithCodec(jsonrpc.NewClientCodec(pipes{in, out}))
		finished := make(chan error, 1)
		go func() { finished <- cmd.Wait() }()
		reply := r.Go("Guest.Ping", false, new(bool), make(chan *rpc.Call, 1))
		select {
		case v := <-reply.Done:
			if v.Error == nil {
				c.conn = r
				return r, nil
			}
		case <-finished:
		case <-ctx.Done():
		}
		r.Close()
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("connect to the WSL runtime: %w", ctx.Err())
		case <-time.After(250 * time.Millisecond): // systemd Type=simple starts before the socket exists
		}
	}
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *Client) Call(ctx context.Context, method string, in, out any) error {
	dial, cancel := context.WithTimeout(ctx, 3*time.Second)
	conn, err := c.connection(dial)
	cancel()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wait := conn.Go("Guest."+method, in, out, make(chan *rpc.Call, 1))
	select {
	case result := <-wait.Done:
		var serverErr rpc.ServerError
		if result.Error != nil && !errors.As(result.Error, &serverErr) {
			c.mu.Lock()
			if c.conn == conn {
				c.conn = nil
				_ = conn.Close()
			}
			c.mu.Unlock()
		}
		return result.Error
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) Sample(ctx context.Context, gpu bool) (Guest, error) {
	var g Guest
	err := c.Call(ctx, "Sample", gpu, &g)
	return g, err
}

func (c *Client) translate(v string) string {
	if v == "" || !filepath.IsAbs(v) {
		return v
	}
	rel, err := filepath.Rel(c.root, v)
	if err != nil || rel == ".." || strings.HasPrefix(rel, `..\`) {
		return v
	}
	return path.Join(Mount, filepath.ToSlash(rel))
}

func (c *Client) dirs(d contract.AttemptDirs) contract.AttemptDirs {
	return contract.AttemptDirs{Root: c.translate(d.Root), Work: c.translate(d.Work), Tmp: c.translate(d.Tmp),
		Scratch: c.translate(d.Scratch), Checkpoint: c.translate(d.Checkpoint)}
}

func (c *Client) custody(custody contract.Custody) contract.Custody {
	custody.Group = strings.TrimPrefix(custody.Group, groupPrefix)
	custody.Dirs = c.dirs(custody.Dirs)
	return custody
}
