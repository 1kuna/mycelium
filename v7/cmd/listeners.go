package main

import (
	"cmp"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
)

// The descriptors are always in plain HTTP, then optional pinned TLS order.
// Pass the TCP sockets alone. The new queue loads its own identity and handler.
const queueFDs = "MYCE_QUEUE_LISTEN_FDS"

type queueListeners struct {
	plain, joining *net.TCPListener
	saved          []*os.File
}

func listenQueue(plain, joining string) (*queueListeners, error) {
	raw := os.Getenv(queueFDs)
	os.Unsetenv(queueFDs)
	httpFD, tlsFD, _ := strings.Cut(raw, ",")
	l := &queueListeners{}
	var err error
	l.plain, err = listenTCP(cmp.Or(plain, ":0"), httpFD)
	if err != nil {
		return nil, err
	}
	l.joining, err = listenTCP(joining, tlsFD)
	if err != nil {
		l.close()
		return nil, err
	}
	return l, nil
}

func listenTCP(address, inherited string) (*net.TCPListener, error) {
	if inherited != "" {
		fd, err := strconv.Atoi(inherited)
		if err != nil || fd < 3 {
			return nil, errors.New("invalid inherited queue listener descriptor")
		}
		file := os.NewFile(uintptr(fd), "queue listener")
		listener, err := net.FileListener(file)
		file.Close() // FileListener made its own close-on-exec copy
		if err != nil {
			return nil, err
		}
		if tcp, ok := listener.(*net.TCPListener); ok && matchesAddress(tcp, address) {
			return tcp, nil
		}
		listener.Close() // configuration changed across the upgrade
	}
	if address == "" {
		return nil, nil
	}
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return l.(*net.TCPListener), nil
}

// A wildcard bind may report either IP family. Port zero means the OS
// assigned the port when the original queue bound it.
func matchesAddress(l *net.TCPListener, address string) bool {
	want, err := net.ResolveTCPAddr("tcp", address)
	got := l.Addr().(*net.TCPAddr)
	if err != nil || address == "" || want.Port != 0 && want.Port != got.Port || want.Zone != got.Zone {
		return false
	}
	if len(want.IP) == 0 || want.IP.IsUnspecified() {
		return got.IP.IsUnspecified()
	}
	return want.IP.Equal(got.IP)
}

// save duplicates the sockets before http.Server.Close stops accepting.
func (l *queueListeners) save() error {
	for _, listener := range []*net.TCPListener{l.plain, l.joining} {
		if listener == nil {
			continue
		}
		f, err := listener.File()
		if err != nil {
			return err
		}
		l.saved = append(l.saved, f)
	}
	return nil
}

func (l *queueListeners) close() {
	if l.plain != nil {
		l.plain.Close()
	}
	if l.joining != nil {
		l.joining.Close()
	}
	for _, file := range l.saved {
		file.Close()
	}
}
