package cli

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
)

func (a CLI) leave(ctx context.Context, args []string) error {
	f, auth := a.flags("leave")
	hostname, _ := os.Hostname()
	name := f.String("name", hostname, "worker to stop lending")
	now := f.Bool("now", false, "stop all running attempts")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("leave accepts flags only")
	}
	auth.ForegroundWorker = true
	explicitName := false
	f.Visit(func(option *flag.Flag) {
		explicitName = explicitName || option.Name == "name"
		auth.ExplicitAddress = auth.ExplicitAddress || option.Name == "queue"
	})
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	if !explicitName && c.Worker != "" {
		*name = c.Worker
	}
	waiting, err := c.RequestWorkerLeave(ctx, *name, *now)
	if err != nil || !waiting {
		return err
	}
	if _, err := fmt.Fprint(a.Out, "A non-resumable job is running. Wait for it to finish, or stop and restart it? [wait/stop]: "); err != nil {
		return err
	}
	answer, err := bufio.NewReader(a.In).ReadString('\n')
	if err != nil {
		return fmt.Errorf("worker is leaving and waiting for its job. Use --now to stop it: %w", err)
	}
	switch strings.TrimSpace(answer) {
	case "wait", "":
		return nil
	case "stop":
		_, err := c.RequestWorkerLeave(ctx, *name, true)
		return err
	default:
		return errors.New("expected wait or stop. Worker remains leaving and waiting")
	}
}
