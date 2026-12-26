package client

import "golang.org/x/sys/unix"

func dropUnanswered(fd uintptr) {
	unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_RXT_CONNDROPTIME, int(lostAfter.Seconds()))
}
