package command

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"mycelium/internal/myce"
)

func inviteCommand(args []string) error {
	f := flag.NewFlagSet("invite", flag.ContinueOnError)
	ttl := f.Duration("expires", 15*time.Minute, "how long the line stays valid, at most one hour")
	address := f.String("queue", "", "HTTPS joining origin the new machine can reach, when this machine's own is loopback or unreachable from there")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: myce invite [--expires DURATION] [--queue HTTPS_ORIGIN]")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	line, err := myce.IssueInvite(context.Background(), home, *address, *ttl)
	if err != nil {
		return err
	}
	fmt.Println(line)
	return nil
}
