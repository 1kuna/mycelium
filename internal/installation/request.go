package installation

import (
	"errors"
	"flag"
	"io"
	"strings"
	"time"
)

// ServiceRequest keeps the installed launcher argv separate from the saved
// settings. Legacy Linux units may carry the complete worker or queue argv.
type ServiceRequest struct {
	Config, Custodian string
	Runtime           []string
}

var ErrLegacyLocalDisableReceipts = errors.New("--local-disable-receipts is retired; reinstall the queue without this option using myce install queue")

func ParseService(args []string, diagnostics io.Writer) (ServiceRequest, error) {
	var request ServiceRequest
	flags := flag.NewFlagSet("service", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.StringVar(&request.Config, "config", "", "private installed configuration")
	flags.StringVar(&request.Custodian, "attempt-custodian", "", "internal detached attempt owner")
	if err := flags.Parse(args); err != nil {
		return request, err
	}
	if request.Config == "" {
		return request, errors.New("service requires --config")
	}
	request.Runtime = flags.Args()
	for _, arg := range request.Runtime {
		name, _, _ := strings.Cut(arg, "=")
		if name == "--local-disable-receipts" {
			return request, ErrLegacyLocalDisableReceipts
		}
	}
	return request, nil
}

// BootstrapRequest describes the released one-line worker enrollment.
type BootstrapRequest struct {
	Queue, Pin, Version, Digest string
	Root, Config                string
	Timeout                     time.Duration
	TicketStdin, AllowDowngrade bool
}

func ParseBootstrap(args []string, currentVersion string, diagnostics io.Writer) (BootstrapRequest, error) {
	var request BootstrapRequest
	flags := flag.NewFlagSet("install worker", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	for _, arg := range args {
		name, _, _ := strings.Cut(arg, "=")
		if name == "--ticket" || name == "-ticket" {
			return request, errors.New("enrollment ticket requires --ticket-stdin")
		}
	}
	enroll := flags.Bool("enroll", false, "enroll with pinned authority")
	flags.StringVar(&request.Queue, "queue", "", "queue origin")
	flags.StringVar(&request.Pin, "pin", "", "joining authority fingerprint")
	flags.StringVar(&request.Version, "release-version", currentVersion, "expected release version")
	flags.StringVar(&request.Digest, "release-sha", "", "expected release checksum")
	flags.StringVar(&request.Root, "root", "", "installation root")
	flags.StringVar(&request.Config, "config", "", "installed worker configuration")
	flags.DurationVar(&request.Timeout, "enrollment-timeout", 2*time.Minute, "timeout per enrollment phase")
	flags.BoolVar(&request.TicketStdin, "ticket-stdin", false, "read the private enrollment ticket from stdin")
	flags.BoolVar(&request.AllowDowngrade, "allow-downgrade", false, "allow an older enrollment release")
	if err := flags.Parse(args); err != nil {
		return request, err
	}
	if !*enroll || flags.NArg() != 0 || request.Timeout <= 0 {
		return request, errors.New("invalid enrollment request")
	}
	return request, nil
}

func (request BootstrapRequest) ReadTicket(input io.Reader) (string, error) {
	if !request.TicketStdin {
		return "", nil
	}
	data, err := io.ReadAll(io.LimitReader(input, 66))
	ticket := strings.TrimSpace(string(data))
	if err != nil || len(data) > 65 || len(ticket) != 64 {
		return "", errors.New("invalid enrollment ticket input")
	}
	return ticket, nil
}

// FleetRequest selects the approved release and limits the optional host
// scope. Queue authentication is supplied separately from this request.
type FleetRequest struct {
	Release, Host, Urgency string
}

func ParseFleetUpgrade(args []string, diagnostics io.Writer) (FleetRequest, error) {
	var request FleetRequest
	flags := flag.NewFlagSet("fleet upgrade", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.StringVar(&request.Release, "release", "", "approved release")
	flags.StringVar(&request.Host, "host", "", "upgrade one worker host")
	flags.StringVar(&request.Urgency, "urgency", "normal", "normal or critical")
	if err := flags.Parse(args); err != nil {
		return request, err
	}
	if flags.NArg() != 0 || request.Urgency != "normal" && request.Urgency != "critical" {
		return request, errors.New("invalid fleet upgrade request")
	}
	return request, nil
}
