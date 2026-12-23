//go:build !windows && !darwin

package install

import (
	"context"
	"net"
	"strconv"

	"github.com/grandcat/zeroconf"
)

// Discover streams https addresses of queues announcing themselves until
// ctx ends. It grants no trust: callers check the pinned identity.
func Discover(ctx context.Context) (<-chan string, error) {
	r, err := zeroconf.NewResolver(nil)
	if err != nil {
		return nil, err
	}
	entries, out := make(chan *zeroconf.ServiceEntry), make(chan string)
	go func() {
		defer close(out)
		for e := range entries {
			for _, ip := range append(e.AddrIPv4, e.AddrIPv6...) {
				if ip.IsLinkLocalUnicast() {
					continue // unusable without a zone
				}
				select {
				case out <- "https://" + net.JoinHostPort(ip.String(), strconv.Itoa(e.Port)):
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, r.Browse(ctx, mdnsService, "local.", entries)
}
