package main

import "time"

type fixtureClock struct{ now time.Time }

func (c *fixtureClock) Now() time.Time { return c.now }
