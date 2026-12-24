package install

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"

	"mycelium/v7/probe"
)

// forgetCache takes the helper away with the worker, or says how where that
// needs a password.
func forgetCache(ctx context.Context, stderr io.Writer) {
	undo := probe.UndoDrops(os.Getuid())
	if undo == "" {
		return
	}
	if err := exec.CommandContext(ctx, "sudo", "-n", "/bin/sh", "-c", undo).Run(); err != nil {
		fmt.Fprintf(stderr, "The helper that drops file cache is still here. To remove it: sudo sh -c '%s'\n", undo)
	}
}

// allowCacheCmd is the administrator's half of CacheNeedsPermission.
func allowCacheCmd(ctx context.Context, args []string, stdout, _ io.Writer) error {
	uid, err := strconv.Atoi(os.Getenv("SUDO_UID"))
	undo := len(args) == 1 && args[0] == "--undo"
	if len(args) > 0 && !undo || os.Geteuid() != 0 || err != nil || uid <= 0 {
		return errors.New(`usage: sudo "$(command -v myce)" allow-cache [--undo], as the user the worker runs as`)
	}
	if err := probe.AllowDrops(ctx, uid, !undo); err != nil {
		return err
	}
	done := "The worker can now drop file cache when that lets a waiting job start."
	if undo {
		done = "The worker can no longer drop file cache."
	}
	_, err = fmt.Fprintln(stdout, done)
	return err
}
