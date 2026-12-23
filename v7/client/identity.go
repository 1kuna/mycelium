package client

import (
	"fmt"
	"net/http"

	"mycelium/v7/contract"
)

// OnlyQueue sends each request to queue alone. An answer from any other
// queue at the same address, such as the one a machine moved away from, is
// an error of the connection: a worker keeps its jobs, results and logs, as
// it does when the queue is down, until the right queue answers.
func OnlyQueue(queue string, next http.RoundTripper) http.RoundTripper {
	return onlyQueue{queue, next}
}

type onlyQueue struct {
	queue string
	next  http.RoundTripper
}

func (o onlyQueue) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set(contract.QueueHeader, o.queue)
	resp, err := o.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if got := resp.Header.Get(contract.QueueHeader); got != o.queue {
		resp.Body.Close()
		return nil, fmt.Errorf("another queue answered at this address (ID %q, and this machine moved to %s)", got, o.queue)
	}
	return resp, nil
}
