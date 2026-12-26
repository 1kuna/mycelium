package client

import "golang.org/x/sys/windows"

const tcpMaxRT = 5 // TCP_MAXRT, seconds

func dropUnanswered(fd uintptr) {
	windows.SetsockoptInt(windows.Handle(fd), windows.IPPROTO_TCP, tcpMaxRT, int(lostAfter.Seconds()))
}
