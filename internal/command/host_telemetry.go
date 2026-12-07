package command

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"mycelium/internal/myce"
)

// This command never constructs a client or reads installed authority/state.
func hostTelemetryCommand(ctx context.Context, args []string, probe myce.MachineProbe, out io.Writer) error {
	if len(args) == 0 || args[0] != "capture" {
		return errors.New("usage: myce telemetry capture --run-id ID --host-ref LABEL --worker-pid PID --duration D --interval D [--queue-pid PID] [--card LABEL=PCI]")
	}
	f := flag.NewFlagSet("myce telemetry capture", flag.ContinueOnError)
	c := myce.HostTelemetryCapture{Probe: probe}
	f.StringVar(&c.RunID, "run-id", "", "benchmark run identity")
	f.StringVar(&c.HostRef, "host-ref", "", "opaque host alias; never a host name/address")
	f.IntVar(&c.QueuePID, "queue-pid", 0, "optional local queue daemon PID; omit on worker-only hosts")
	f.IntVar(&c.WorkerPID, "worker-pid", 0, "local worker daemon PID")
	f.BoolVar(&c.NativeWorkerOnly, "native-worker-only", false, "assert every managed attempt runs inside the worker tree; otherwise external attribution is missing")
	duration := f.Duration("duration", 0, "required finite capture duration, including probe time")
	interval := f.Duration("interval", 0, "required sampling cadence; use the same cadence in baseline and candidate")
	f.Func("card", "opaque card alias=physical PCI identity; repeat for every card", func(s string) error {
		ref, pci, ok := strings.Cut(s, "=")
		if !ok {
			return errors.New("card requires LABEL=PCI")
		}
		c.Cards = append(c.Cards, myce.HostTelemetryCard{Ref: ref, PCI: pci})
		return nil
	})
	if err := parseExactArgs(f, args[1:], 0, "capture requires no positional arguments"); err != nil {
		return err
	}
	if *duration <= 0 || *interval <= 0 || *interval > *duration {
		return errors.New("capture requires 0 < interval <= duration and no positional arguments")
	}
	if err := c.Init(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	encoder := json.NewEncoder(out)
	return c.Capture(ctx, *duration, *interval, func(sample myce.HostTelemetrySample) error { return encoder.Encode(sample) })
}
