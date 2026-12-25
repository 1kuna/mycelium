package install

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/standby"
)

// The queue asks machines to hold a copy of it (#1176). The worker there puts
// a queue role beside itself, and takes it away again.

// SettingsPath is where a member keeps its home's settings.
func SettingsPath(db string) string { return filepath.Join(filepath.Dir(db), "settings.json") }

// HoldQueue asks the queue now and then whether this machine should hold a copy
// of it, and does as it says.
func HoldQueue(ctx context.Context, n contract.NodeConfig, c *client.Client, config string) {
	l, err := localLayout("", "queue")
	worker := l
	worker.Role = "worker"
	if err != nil || n.Personal || n.Here || cmp.Or(config, worker.Config()) != worker.Config() {
		return
	}
	for {
		if err := l.holdQueue(ctx, n, c); err != nil && ctx.Err() == nil {
			log.Printf("worker: this computer's copy of the queue: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(standby.AskEvery):
		}
	}
}

func (l Layout) holdQueue(ctx context.Context, n contract.NodeConfig, c *client.Client) error {
	own, err := readPrevious(l.Config())
	if err != nil || own.Queue != "" && !own.Member { // a queue began here
		return err
	}
	ask, cancel := context.WithTimeout(ctx, standby.AskEvery)
	defer cancel()
	var answer contract.SeatAnswer
	if err := c.Call(ask, http.MethodPost, strings.TrimPrefix(contract.RouteSeatAsk, "POST "), contract.SeatAsk{Machine: n.Host, Holds: own.Member}, &answer); err != nil {
		var api *contract.APIError
		if own.Member && errors.As(err, &api) && api.Code == contract.CodeMachineRemoved { // its owner took this computer out
			return l.dropQueue(ctx, own.NodeConfig)
		}
		return nil // it is away, or a release that has no copies
	}
	switch {
	case answer.End && own.Member:
		log.Printf("worker: this computer no longer holds a copy of the queue")
		return l.dropQueue(ctx, own.NodeConfig)
	case answer.Begin != nil && !own.Member:
		log.Printf("worker: this computer holds a copy of the queue from now on")
		return l.beginQueue(ctx, n, *answer.Begin)
	}
	return nil
}

func (l Layout) beginQueue(ctx context.Context, worker contract.NodeConfig, p contract.SeatPackage) error {
	_, port, err := net.SplitHostPort(p.Listen)
	if err != nil {
		return err
	}
	s, err := Plan(l, contract.NodeConfig{Roles: []string{"queue"}, Role: "node", Host: worker.Host, NASRoot: worker.NASRoot, Path: worker.Path,
		Listen: net.JoinHostPort("127.0.0.1", port), JoiningListen: p.Joining, Standbys: true, Member: true})
	if err != nil {
		return err
	}
	s.Authorize("http://"+s.Node.Listen, p.Token, "")
	identity := IdentityPath(filepath.Dir(s.Node.DB))
	if err := os.MkdirAll(filepath.Dir(identity), 0o700); err != nil {
		return err
	}
	if err := errors.Join(writeFile(identity, p.Identity, 0o600), writeJSON(SettingsPath(s.Node.DB), p.Settings)); err != nil {
		return err
	}
	if err := claim(identity); err != nil {
		log.Printf("worker: other computers won't follow a queue that runs here to a new address: %v", err)
	}
	if err := s.Apply(ctx); err != nil {
		return errors.Join(err, os.Remove(l.Config())) // the next answer begins it again
	}
	return nil
}

// dropQueue takes a member away, never a queue that began here.
func (l Layout) dropQueue(ctx context.Context, n contract.NodeConfig) error {
	if err := l.end(ctx); err != nil {
		return err
	}
	return l.remove(n, true)
}

// OrderQueue has this machine's copy take the queue over, or begin anew.
func OrderQueue(ctx context.Context, rejoin, othersLost bool, stdout io.Writer) error {
	l, err := localLayout("", "queue")
	if err != nil {
		return err
	}
	n, err := client.ReadInstalled(l.Config())
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("this computer holds no copy of the queue")
	}
	if err != nil {
		return err
	}
	token, _, err := client.Authority(n)
	if err != nil {
		return err
	}
	c, err := client.New(client.Config{Queue: "http://" + n.Listen, Token: token, HTTP: &http.Client{Transport: &http.Transport{}}})
	if err != nil {
		return err
	}
	route, done := contract.RouteTakeOver, "This computer runs the queue now. Keep the old one off until you see it here again."
	if rejoin {
		route, done = contract.RouteRejoin, "This computer gets a new copy of the queue."
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	err = c.Call(ctx, http.MethodPost, strings.TrimPrefix(route, "POST "), contract.TakeOver{OthersLost: othersLost}, nil)
	var api *contract.APIError
	if errors.As(err, &api) && api.Status == http.StatusNotFound {
		return errors.New("the queue already runs on this computer")
	}
	if err == nil {
		_, err = fmt.Fprintln(stdout, done)
	}
	return err
}
