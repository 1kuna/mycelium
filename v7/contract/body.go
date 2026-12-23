package contract

import "time"

// Body is a computer attached to run other machines' processes
// (package body). Its worker reports it every BodyPeriod; the queue hands the
// list to whoever holds the fleet token. It is soft state: a body that stops
// reporting is no longer offered, and that says nothing about what it runs.
type Body struct {
	Machine string `json:"machine"`
	OS      string `json:"os"` // what its guest runs, not what the machine runs
	Arch    string `json:"arch"`
	Places  int    `json:"places"` // processes it could run at once now
	Port    int    `json:"port"`
	Pin     string `json:"pin"`             // Fingerprint of its certificate, new on every start
	Key     string `json:"key"`             // what a home shows it; made with the certificate, known only to homes
	Call    bool   `json:"call,omitempty"`  // a typed command that waits for its result (Typed)
	Donor   bool   `json:"donor,omitempty"` // it serves its tools and environments instead (package follow)
	URL     string `json:"url,omitempty"`   // host:port, set by the queue from where the report came; its own claim counts only on the queue's machine
}

// Lent is the queue's answer to a body that runs other machines' processes.
type Lent struct {
	Places int `json:"places"` // cores that no waiting job wants
}

// Bodies is the reply of GET /api/bodies.
type Bodies struct {
	Bodies []Body `json:"bodies"`
	// Removed are computers whose access the owner took away. A home drops
	// its connections to them; a name that is only missing may be alive.
	Removed []string `json:"removed,omitempty"`
	// Version changes when a computer comes, goes or is removed. Sent back as
	// ?after=, it holds the request until then, so homes hear at once.
	Version int64 `json:"version"`
}

// BodiesWait bounds one held GET /api/bodies.
const BodiesWait = 20 * time.Second

// BodyPeriod is how often an attached computer says it is there.
const BodyPeriod = 2 * time.Second

const (
	RouteBody     = "POST /api/bodies"        // Body -> {}
	RouteBodies   = "GET /api/bodies"         // ?after=Version waits up to BodiesWait -> Bodies
	RouteDonor    = "POST /api/workers/donor" // DonorAsk -> Body, or no_donor
	RouteBodyGone = "DELETE /api/bodies"      // Body{Machine, Pin}: it stops lending -> {}
)

// DonorAsk is a worker looking for a machine whose tools and environments
// its jobs can use.
type DonorAsk struct {
	Machine string `json:"machine"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
	Call    string `json:"call,omitempty"` // only this typed command, wherever it waits
}
