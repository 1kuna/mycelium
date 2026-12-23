package contract

import "time"

// Body is a machine that lends its tools and environments to jobs in guests
// elsewhere (package follow). Its worker reports it every BodyPeriod and the
// queue tells other workers. It is soft state: one that stops reporting is no
// longer offered, and that says nothing about jobs that use it.
type Body struct {
	Machine string `json:"machine"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
	Port    int    `json:"port"`
	Pin     string `json:"pin"`           // Fingerprint of its certificate
	Key     string `json:"key"`           // what a borrower shows it; known only to workers
	URL     string `json:"url,omitempty"` // host:port, set by the queue from where the report came; its own claim counts only on the queue's machine
}

// BodyPeriod is how often a lending machine says it is there.
const BodyPeriod = 2 * time.Second

const (
	RouteBody  = "POST /api/workers/body"  // Body -> {}
	RouteDonor = "POST /api/workers/donor" // DonorAsk -> Body, or no_donor
)

// DonorAsk is a worker looking for a machine whose tools and environments its
// jobs can use.
type DonorAsk struct {
	Machine string `json:"machine"`
	OS      string `json:"os"`
	Arch    string `json:"arch"`
}
