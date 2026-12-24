package client

import (
	"errors"

	"golang.org/x/sys/windows"
)

func transientSocketError(err error) bool {
	return errors.Is(err, windows.WSAECONNREFUSED) || errors.Is(err, windows.WSAECONNRESET) ||
		errors.Is(err, windows.WSAECONNABORTED) || errors.Is(err, windows.WSAENETRESET) ||
		errors.Is(err, windows.WSAENETUNREACH) || errors.Is(err, windows.WSAEHOSTUNREACH) ||
		errors.Is(err, windows.WSAEHOSTDOWN)
}
