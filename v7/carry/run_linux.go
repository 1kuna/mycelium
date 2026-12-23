package carry

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// Spec is the job that runs a command home is serving at a. It holds no part of the command,
// its settings or its files: the job asks home for those.
func Spec(a Address, name string) contract.Spec {
	return contract.Spec{AuthoringOrigin: "command", Name: name, Project: "default", SubmissionKey: "carry-" + rand.Text(),
		Run:       contract.RunSpec{Command: Job, Env: map[string]string{Env: a.JobEnv()}},
		Needs:     contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, Tools: []string{Tool}, Network: true},
		Resumable: true, CheckpointPolicy: "local_files"}
}

// Run runs argv as a job, serves it, and returns its exit code once its writes are here.
func Run(ctx context.Context, c *client.Client, argv []string, say func(string)) (int, error) {
	here, err := addressTo(c.Queue())
	if err != nil {
		return 0, err
	}
	h, at, err := Open(argv, here)
	if err != nil {
		return 0, err
	}
	defer h.Close()
	job, err := c.Submit(ctx, Spec(at, filepath.Base(argv[0])), "")
	if err != nil {
		return 0, err
	}
	lost := make(chan string, 1)
	watch, stop := context.WithCancel(ctx)
	defer stop()
	go follow(watch, c, job, say, lost)
	select {
	case e := <-h.ended:
		if e.Why != "" {
			say(e.Why + ", so it runs here")
			c.Cancel(ctx, job.ID)
			return 0, h.Here()
		}
		if h.unlike {
			say("part of it was run twice and printed something else the second time; both are partly shown")
		}
		return e.Code, nil
	case why := <-lost:
		return 0, errors.New(why)
	case <-ctx.Done():
		done, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		_, err := c.Cancel(done, job.ID)
		return 0, errors.Join(context.Cause(ctx), err)
	}
}

// follow says where the command runs each time that changes, and tells lost if the job ends
// without home having its result.
func follow(ctx context.Context, c *client.Client, job contract.Job, say func(string), lost chan<- string) {
	at := ""
	for ctx.Err() == nil {
		if job.Machine != "" && job.Machine != at && job.State == contract.StateRunning {
			if at != "" {
				say("carrying on on " + job.Machine)
			}
			at = job.Machine
		}
		if job.State.Terminal() {
			select {
			case <-time.After(5 * time.Second): // its result can still be on the way
				why := "the job ended without a result"
				if job.ExecutionCause != nil {
					why += ": " + strings.TrimSpace(job.ExecutionCause.Code+" "+job.ExecutionCause.Reason)
				}
				lost <- why
			case <-ctx.Done():
			}
			return
		}
		_, err := c.Wait(ctx, contract.WaitRequest{IDs: []string{job.ID}, After: map[string]uint64{job.ID: job.Revision}, Seconds: client.WaitSeconds})
		if err == nil {
			var now contract.Job
			if now, err = c.Job(ctx, job.ID, ""); err == nil {
				job = now
			}
		}
		if err != nil {
			time.Sleep(time.Second)
		}
	}
}

// addressTo is this computer's address on the way to the queue, which is also how the
// other machines reach it.
func addressTo(queue string) (string, error) {
	u, err := url.Parse(queue)
	if err != nil {
		return "", err
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	c, err := net.Dial("udp", net.JoinHostPort(u.Hostname(), port))
	if err != nil {
		return "", err
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).IP.String(), nil
}
