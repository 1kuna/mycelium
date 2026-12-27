package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"time"

	"mycelium/v7/files"
)

const quietUsage = `usage: myce quiet 20m [--rate MB_PER_SECOND]   Slow submissions from this computer for a set time, at most 1h
       myce quiet off                          End it now
       myce quiet                              Show it`

// quiet slows what is submitted from this computer, for work that needs its network.
func quiet(_ context.Context, s stdio, args []string) error {
	f := flag.NewFlagSet("quiet", flag.ContinueOnError)
	f.SetOutput(s.err)
	rate := f.Float64("rate", 5, "megabytes a second, shared by all submissions from this computer")
	f.Usage = func() {
		fmt.Fprintln(s.err, quietUsage)
		f.PrintDefaults()
	}
	if err := parseMixed(f, args); err != nil {
		return err
	}
	var q files.Quiet
	switch {
	case f.NArg() == 0 && !isSet(f, "rate"):
		var err error
		if q, err = files.ReadQuietStatus(); err != nil {
			return fmt.Errorf("read quiet state: %w", err)
		}
		if q == (files.Quiet{}) {
			fmt.Fprintln(s.out, "off")
			return nil
		}
	case f.NArg() == 1 && f.Arg(0) == "off" && !isSet(f, "rate"):
		if err := files.SetQuiet(q); err != nil {
			return err
		}
		fmt.Fprintln(s.out, "off")
		return nil
	case f.NArg() == 1:
		length, err := time.ParseDuration(f.Arg(0))
		if err != nil || length < time.Second || length > files.MaxQuiet {
			return errors.New("give a time from 1s to 1h, such as 20m. Run it again to extend it\n" + quietUsage)
		}
		if !(*rate >= 0.1 && *rate <= 10000) {
			return errors.New("--rate is in megabytes a second, at least 0.1")
		}
		q = files.Quiet{Until: time.Now().Add(length + time.Second - 1).Unix(), BytesPerSecond: int64(*rate * 1e6)}
		if err := files.SetQuiet(q); err != nil {
			return err
		}
	default:
		return errors.New(quietUsage)
	}
	fmt.Fprintln(s.out, "on: "+q.String())
	return nil
}
