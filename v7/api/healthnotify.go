package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Planned restarts took up to 93 seconds, real interruptions 7–9 minutes.
// Wait for steady check-ins before closing a flapping connection.
const (
	downWait   = 5 * time.Minute
	backWait   = 2 * time.Minute
	noticeTick = 5 * time.Second
	noticeKey  = "api.machine.notices"
)

type destination struct {
	Address  string
	Revision int64
}

func noticePath(db string) string { return filepath.Join(filepath.Dir(db), "machine-alerts") }

// Only a local operator can install an executable. Never accept commands
// through the fleet API, replicate the URL or include it in diagnostics.
func SetAlerts(db, address string) error {
	path := noticePath(db)
	if address == "" {
		return os.Remove(path)
	}
	if !filepath.IsAbs(address) && noticeHosts(address).check(address) != nil {
		return errors.New("use an absolute executable path or a webhook URL")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".alerts-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.WriteString(address)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func noticeHosts(address string) destinations {
	// This exact host was selected locally. Allow private webhook receivers.
	u, err := url.Parse(address)
	if err != nil {
		return destinations{}
	}
	return parseAllow([]string{u.Hostname()})
}

func readDestination(db string) (d destination, err error) {
	f, err := os.Open(noticePath(db))
	if err != nil {
		return d, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return d, err
	}
	b, err := io.ReadAll(f)
	return destination{string(b), info.ModTime().UnixNano()}, err
}

func TestAlerts(ctx context.Context, db string) error {
	d, err := readDestination(db)
	if err != nil {
		return errors.New("set a machine alert destination on this queue first")
	}
	n := newNotice(time.Now().UTC(), []contract.HealthMachine{{ID: "test", Name: "Test machine"}})
	n.Kind, n.DeliveryID, n.Title, n.Text = "test", n.OutageID+"/test", "Mycelium test", "This is a test of machine alerts."
	if reason, _ := d.send(ctx, n); reason != "" {
		return fmt.Errorf("test was not accepted (%s)", reason)
	}
	now := time.Now()
	if err := os.Chtimes(noticePath(db), now, now); err != nil {
		return errors.New("test accepted but could not resume alerts")
	}
	return nil
}

func (d destination) send(ctx context.Context, n contract.HealthNotification) (string, bool) {
	if filepath.IsAbs(d.Address) {
		data, _ := json.Marshal(n)
		err := runHook(ctx, d.Address, data)
		if err == nil {
			return "", false
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.Error(), exit.ExitCode() == 78
		}
		return "cannot run executable", false
	}
	reason := noticeHosts(d.Address).post(ctx, d.Address, n)
	switch reason {
	case "receiver_http_400", "receiver_http_401", "receiver_http_403", "receiver_http_404", "receiver_http_422", "receiver_destination_denied":
		return reason, true
	}
	return reason, false
}

func newNotice(since time.Time, machines []contract.HealthMachine) contract.HealthNotification {
	names := make([]string, len(machines))
	for i, m := range machines {
		names[i] = m.Name
	}
	id := fmt.Sprintf("machine/%s/%d", machines[0].ID, since.UnixNano())
	title, text := names[0]+" is offline", names[0]+" stopped checking in."
	if len(names) > 1 {
		title = fmt.Sprintf("%d machines are offline", len(names))
		text = strings.Join(names, ", ") + " stopped checking in together. Check the network or the queue's connection."
	}
	return contract.HealthNotification{DeliveryID: id + "/down", OutageID: id, Kind: "down", Machines: machines, Title: title, Text: text, Since: since}
}

type notices struct {
	Seen     map[string]bool
	Open     []contract.HealthNotification
	Pending  []contract.HealthNotification
	Failure  *contract.AlertFailure
	Revision int64
}

func (s *notices) observe(v contract.View, steady map[string]time.Time) {
	current := map[string]contract.MachineView{}
	seen := map[string]bool{}
	for _, m := range v.Machines {
		current[m.ID] = m
		// A hold that still lets some work run is no planned downtime.
		held := slices.ContainsFunc(m.Holds, func(h contract.HostHold) bool { return len(h.Only) == 0 })
		if m.Off == "" && !held && (!m.LastSeen.IsZero() || s.Seen[m.ID]) {
			seen[m.ID] = true
		}
	}
	s.Seen = seen
	active := map[string]bool{}
	s.Open = slices.DeleteFunc(s.Open, func(n contract.HealthNotification) bool {
		fresh := true
		var returned []contract.HealthMachine
		for _, host := range n.Machines {
			if !seen[host.ID] {
				continue
			}
			active[host.ID] = true
			returned = append(returned, host)
			fresh = fresh && current[host.ID].Fresh
		}
		if !fresh {
			delete(steady, n.OutageID)
			return false
		}
		if len(returned) > 0 {
			start, ok := steady[n.OutageID]
			if !ok {
				steady[n.OutageID] = v.At
				return false
			}
			if v.At.Sub(start) < backWait {
				return false
			}
		}
		delete(steady, n.OutageID)
		// A pending opening was never acknowledged. Do not replay a
		// resolved incident when a destination returns days later.
		before := len(s.Pending)
		s.Pending = slices.DeleteFunc(s.Pending, func(p contract.HealthNotification) bool { return p.DeliveryID == n.DeliveryID })
		if len(s.Pending) != before || len(returned) == 0 {
			return true
		}
		n.Machines = returned
		n.Kind, n.DeliveryID = "back", n.OutageID+"/back"
		n.Title = n.Machines[0].Name + " is back"
		if len(n.Machines) > 1 {
			n.Title = fmt.Sprintf("%d machines are back", len(n.Machines))
		}
		n.Text = n.Title + " and checking in normally."
		s.Pending = append(s.Pending, n)
		return true
	})
	names := watchNames(v.Machines)
	var gone []contract.HealthMachine
	var since, latest time.Time
	for _, m := range v.Machines {
		if !seen[m.ID] || active[m.ID] || !m.Silent {
			continue
		}
		last := m.LastSeen
		// Queue downtime is never evidence of worker downtime.
		if last.Before(v.OpenedAt) {
			last = v.OpenedAt
		}
		// Check-ins are staggered. Wait for the last member of a shared
		// interruption to cross the threshold before sending one message.
		if v.At.Sub(last) < downWait-2*contract.IdlePeriod {
			continue
		}
		if last.After(latest) {
			latest = last
		}
		since = earliest(since, last)
		gone = append(gone, contract.HealthMachine{ID: m.ID, Name: names[m.ID]})
	}
	if len(gone) > 0 && v.At.Sub(latest) >= downWait {
		slices.SortFunc(gone, func(a, b contract.HealthMachine) int { return strings.Compare(a.ID, b.ID) })
		n := newNotice(since, gone)
		s.Open = append(s.Open, n)
		s.Pending = append(s.Pending, n)
	}
}

// RunAlerts holds no queue locks while waiting for a receiver. Commit each
// obligation before sending. A crash before acknowledgement reuses its ID.
func RunAlerts(ctx context.Context, q contract.Queue, db string, clock contract.Clock, snapshot func() contract.View) {
	steady := map[string]time.Time{}
	var s notices
	var saved []byte
	var retry time.Time
	var delay time.Duration
	pass := func() error {
		d, err := readDestination(db)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if saved == nil {
			if err := loadSetting(ctx, q, noticeKey, &s); err != nil {
				return err
			}
			saved = []byte{}
		}
		if s.Revision != d.Revision {
			s.Revision = d.Revision
			s.Failure = nil
			retry, delay = time.Time{}, 0
		}
		v := snapshot()
		s.observe(v, steady)
		save := func() error {
			raw, err := json.Marshal(s)
			if err != nil || bytes.Equal(raw, saved) {
				return err
			}
			if err := q.SetSetting(context.WithoutCancel(ctx), noticeKey, raw); err != nil {
				return err
			}
			saved = raw
			return nil
		}
		if err := save(); err != nil {
			return err
		}
		if v.At.Before(retry) || s.Failure != nil && s.Failure.Paused {
			return nil
		}
		for len(s.Pending) > 0 && ctx.Err() == nil {
			if err := contract.Confirm(q); err != nil {
				return err
			}
			n := s.Pending[0]
			reason, paused := d.send(ctx, n)
			if reason != "" {
				if ctx.Err() != nil {
					return nil
				}
				if s.Failure == nil {
					s.Failure = &contract.AlertFailure{Since: v.At}
				}
				s.Failure.Reason, s.Failure.Paused = reason, paused
				delay = min(5*time.Minute, max(retryBase, 2*delay))
				retry = clock.Now().Add(delay)
				return save()
			}
			s.Failure = nil
			delay = 0
			s.Pending = s.Pending[1:]
			if err := save(); err != nil {
				return err
			}
		}
		return nil
	}
	for ctx.Err() == nil {
		if err := pass(); err != nil && ctx.Err() == nil {
			log.Printf("machine alerts: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-clock.After(noticeTick):
		}
	}
}
