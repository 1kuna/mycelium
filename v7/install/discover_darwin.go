package install

import (
	"bufio"
	"context"
	"log"
	"net"
	"os/exec"
	"strings"
	"sync"
)

// Discover streams https addresses of queues announcing themselves until
// ctx ends. It grants no trust: callers check the pinned identity.
//
// It asks through Apple's dns-sd: multicast sent by this program raises a
// Local Network alert that nobody answers on a Mac with no display.
func Discover(ctx context.Context) (<-chan string, error) {
	out := make(chan string)
	browse, err := dnssd(ctx, "-B", mdnsService, "local.")
	if err != nil {
		return nil, err
	}
	go func() {
		defer close(out)
		var wait sync.WaitGroup
		defer wait.Wait()
		seen := map[string]bool{}
		for line := range browse {
			name := browsedInstance(line)
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			wait.Go(func() { resolve(ctx, name, out) })
		}
	}()
	return out, nil
}

// browsedInstance is the name in one "Add" row of dns-sd -B.
func browsedInstance(line string) string {
	if f := strings.Fields(line); len(f) < 7 || f[1] != "Add" {
		return ""
	}
	_, name, _ := strings.Cut(line, mdnsService+".")
	return strings.TrimSpace(name)
}

func resolve(ctx context.Context, name string, out chan<- string) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	found, err := dnssd(ctx, "-L", name, mdnsService, "local.")
	if err != nil {
		return
	}
	for line := range found {
		host, port := resolvedTarget(line)
		if host == "" {
			continue
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return
		}
		for _, ip := range ips {
			if ip.IP.IsLinkLocalUnicast() {
				continue // unusable without a zone
			}
			select {
			case out <- "https://" + net.JoinHostPort(ip.IP.String(), port):
			case <-ctx.Done():
				return
			}
		}
		return
	}
}

// resolvedTarget reads "NAME can be reached at HOST:PORT (interface N)".
func resolvedTarget(line string) (host, port string) {
	_, target, ok := strings.Cut(line, " can be reached at ")
	if !ok {
		return "", ""
	}
	target, _, _ = strings.Cut(target, " ")
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return "", ""
	}
	return host, port
}

func dnssd(ctx context.Context, args ...string) (<-chan string, error) {
	return dnssdLines(ctx, exec.CommandContext(ctx, "/usr/bin/dns-sd", args...))
}

func dnssdLines(ctx context.Context, cmd *exec.Cmd) (<-chan string, error) {
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	lines := make(chan string)
	go func() {
		defer close(lines)
		s := bufio.NewScanner(pipe)
		defer func() {
			if err := cmd.Wait(); err != nil && ctx.Err() == nil && s.Err() == nil {
				log.Printf("queue discovery: DNS-SD helper: %v", err)
			}
		}()
		for s.Scan() {
			select {
			case lines <- s.Text():
			case <-ctx.Done():
				return
			}
		}
		if err := s.Err(); err != nil && ctx.Err() == nil {
			log.Printf("queue discovery: read DNS-SD helper: %v", err)
			_ = cmd.Process.Kill()
		}
	}()
	return lines, nil
}
