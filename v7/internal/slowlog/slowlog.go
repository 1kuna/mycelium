// Package slowlog keeps diagnostic writes off queue and HTTP request paths.
package slowlog

import (
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const Threshold = time.Second
const interval = 10 * time.Second

var started = time.Now()

// Logger allows one line every ten seconds for one kind of diagnostic.
type Logger struct {
	next atomic.Int64
}

var lines = sync.OnceValue(func() chan string {
	c := make(chan string, 8)
	go func() {
		for line := range c {
			log.Print(line)
		}
	}()
	return c
})

// Printf also drops a diagnostic if the log sink falls behind.
func (l *Logger) Printf(format string, args ...any) {
	now := time.Since(started).Nanoseconds()
	next := l.next.Load()
	if now < next || !l.next.CompareAndSwap(next, now+interval.Nanoseconds()) {
		return
	}
	select {
	case lines() <- fmt.Sprintf(format, args...):
	default:
	}
}
