package command

import (
	"context"
	"flag"
	"io"

	"mycelium/internal/myce"
)

func gpuTelemetryClientCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("myce gpu-telemetry-client", flag.ContinueOnError)
	socket := f.String("socket", myce.DefaultGPUTelemetryBrokerSocket, "operator-owned read-only telemetry broker Unix socket")
	if err := parseExactArgs(f, args, 0, "usage: myce gpu-telemetry-client [--socket PATH]"); err != nil {
		return err
	}
	return myce.GPUTelemetryBrokerClient(ctx, *socket, out)
}
