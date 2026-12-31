// Package slowlog keeps diagnostic writes off queue and HTTP request paths.
package slowlog

import (
	"fmt"
	"log"
	"sync"
	"time"
)

const Threshold = time.Second

var lines = sync.OnceValue(func() chan string {
	c := make(chan string, 64)
	go func() {
		for line := range c {
			log.Print(line)
		}
	}()
	return c
})

// Printf drops a diagnostic if the log sink falls behind the bounded buffer.
func Printf(format string, args ...any) {
	select {
	case lines() <- fmt.Sprintf(format, args...):
	default:
	}
}
