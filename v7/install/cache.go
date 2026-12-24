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
	if len(args) > 0 || os.Geteuid() != 0 || err != nil || uid <= 0 {
		return errors.New(`usage: sudo "$(command -v myce)" allow-cache, as the user the worker runs as`)
	}
	if err := workrt.AllowCache(ctx, uid); err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, "The worker can now free file cache that other programs left behind.")
	return err
}
