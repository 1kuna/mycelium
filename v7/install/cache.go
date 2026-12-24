package install

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	workrt "mycelium/v7/runtime"
)

// allowCacheCmd is the administrator's half of CacheNeedsPermission.
func allowCacheCmd(ctx context.Context, args []string, stdout, _ io.Writer) error {
	uid, err := strconv.Atoi(os.Getenv("SUDO_UID"))
	undo := len(args) == 1 && args[0] == "--undo"
	if len(args) > 0 && !undo || os.Geteuid() != 0 || err != nil || uid <= 0 {
		return errors.New(`usage: sudo "$(command -v myce)" allow-cache [--undo], as the user the worker runs as`)
	}
	if err := workrt.AllowCache(ctx, uid, !undo); err != nil {
		return err
	}
	done := "The worker can now free file cache that ended login sessions left behind."
	if undo {
		done = "The worker can no longer free file cache that ended login sessions left behind."
	}
	_, err = fmt.Fprintln(stdout, done)
	return err
}
