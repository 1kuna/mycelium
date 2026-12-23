package carry

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/rpc"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// listen opens home's endpoint: TLS with an identity made for this one command, which the
// job pins, and a token only the job was given.
func listen(host string) (net.Listener, Address, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, Address{}, err
	}
	t := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(1, 0, 0)}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	if err != nil {
		return nil, Address{}, err
	}
	l, err := tls.Listen("tcp", net.JoinHostPort(host, "0"), &tls.Config{MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	if err != nil {
		return nil, Address{}, err
	}
	return l, Address{Addr: l.Addr().String(), Pin: contract.Fingerprint(der), Token: rand.Text()}, nil
}

func serve(l net.Listener, token string, api *rpc.Server) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		go func() {
			b := make([]byte, len(token))
			c.SetReadDeadline(time.Now().Add(10 * time.Second))
			if _, err := io.ReadFull(c, b); err != nil || subtle.ConstantTimeCompare(b, []byte(token)) != 1 {
				c.Close()
				return
			}
			c.SetReadDeadline(time.Time{})
			api.ServeConn(c)
		}()
	}
}

func (a Address) dial() (*rpc.Client, error) {
	cfg := contract.PinnedTransport(a.Pin).TLSClientConfig
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", a.Addr, cfg)
	if err != nil {
		return nil, err
	}
	if _, err := io.WriteString(c, a.Token); err != nil {
		return nil, err
	}
	return rpc.NewClient(c), nil
}

// link calls the other side, and calls again after a lost connection. Every call it
// carries is safe to repeat. An answer that says no is final.
type link struct {
	dial func() (*rpc.Client, error)
	lost func(error) // told once per outage
	stop <-chan struct{}
	mu   sync.Mutex
	c    *rpc.Client
}

func (l *link) Call(method string, arg, reply any) error {
	told := false
	for {
		l.mu.Lock()
		var err error
		if l.c == nil {
			l.c, err = l.dial()
		}
		c := l.c
		l.mu.Unlock()
		if err == nil {
			err = c.Call(method, arg, reply)
			var said rpc.ServerError
			if err == nil || errors.As(err, &said) {
				return err
			}
			l.mu.Lock()
			if l.c == c {
				l.c = nil
				c.Close()
			}
			l.mu.Unlock()
		}
		if !told && l.lost != nil {
			told = true
			l.lost(err)
		}
		select {
		case <-l.stop:
			return err
		case <-time.After(300 * time.Millisecond):
		}
	}
}
