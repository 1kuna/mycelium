package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const workerSleepPath = "/api/workers/sleep"
const workerPowerEpochHeader = "X-Myce-Worker-Power-Epoch"

// Each worker process reserves an incarnation in its spool at startup.
// Odd transitions are sleep notices and even transitions are awake reports.
// A delayed request from before sleep, wake, or service restart cannot undo
// the latest transition. The callback needs no disk I/O.
type workerPowerEpoch struct {
	Incarnation uint64 `json:"incarnation"`
	Transition  uint64 `json:"transition"`
}

func (e workerPowerEpoch) before(other workerPowerEpoch) bool {
	return e.Incarnation < other.Incarnation || e.Incarnation == other.Incarnation && e.Transition < other.Transition
}

func (e workerPowerEpoch) sleeping() bool { return e.Transition%2 != 0 }

func parseWorkerPowerEpoch(value string) (workerPowerEpoch, error) {
	boot, sequence, _ := strings.Cut(value, ".")
	i, bootErr := strconv.ParseUint(boot, 10, 64)
	s, sequenceErr := strconv.ParseUint(sequence, 10, 64)
	if bootErr != nil || sequenceErr != nil || i == 0 || s%2 != 0 {
		return workerPowerEpoch{}, errors.New("invalid awake worker power epoch")
	}
	return workerPowerEpoch{i, s}, nil
}

type workerSleepNotice struct {
	Machine string           `json:"machine"`
	Session string           `json:"session"`
	Epoch   workerPowerEpoch `json:"epoch"`
}

type workerSleepSource func(changed func(sleeping bool)) (close func(), err error)

type workerPower struct {
	mu      sync.Mutex
	epoch   workerPowerEpoch
	session string
	wake    chan struct{}
}

func (p *workerPower) snapshot() workerPowerEpoch {
	if p == nil {
		return workerPowerEpoch{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch
}

func (p *workerPower) setSession(session string) {
	if p != nil {
		p.mu.Lock()
		p.session = session
		p.mu.Unlock()
	}
}

func (w *Worker) watchSleep(ctx context.Context, dir string) (func(), error) {
	source := w.sleepSource
	if source == nil && w.SuperviseProcess {
		source = workerSleepNotifications
	}
	if source == nil {
		return func() {}, nil
	}
	const name = "power-incarnation.json"
	var incarnation uint64
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err == nil {
		err = json.Unmarshal(data, &incarnation)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read worker power incarnation: %w", err)
	}
	incarnation++
	if err := saveWorkerJSON(dir, name, incarnation); err != nil {
		return nil, fmt.Errorf("save worker power incarnation: %w", err)
	}
	p := &workerPower{epoch: workerPowerEpoch{Incarnation: incarnation}, session: w.Machine.Session, wake: make(chan struct{}, 1)}
	w.power, w.awake.power = p, p
	machine, client, awake := w.Machine.ID, w.Client.WithoutRetries(), w.awake
	noticeWindow := min(checkinPeriod(w.Interval), time.Second)
	close, err := source(func(sleeping bool) {
		p.mu.Lock()
		if sleeping == p.epoch.sleeping() {
			p.mu.Unlock()
			return
		}
		p.epoch.Transition++
		notice := workerSleepNotice{Machine: machine, Session: p.session, Epoch: p.epoch}
		p.mu.Unlock()
		if !sleeping {
			select {
			case p.wake <- struct{}{}:
			default:
			}
			return
		}
		awake.permit(false)
		// macOS is waiting for acknowledgement before powering off. Give
		// one normal control round to the notice, then allow sleep even
		// if the network or queue is unavailable.
		request, cancel := context.WithTimeout(ctx, noticeWindow)
		defer cancel()
		if err := client.Call(request, http.MethodPost, workerSleepPath, notice, nil); err != nil {
			log.Print("worker sleep notice was not acknowledged")
		}
	})
	if err != nil {
		// A missing OS notification leaves ordinary quiet-worker recovery
		// available. Keep the incarnation for recovery of an earlier notice.
		log.Printf("worker sleep notifications unavailable: %v", err)
		close = func() {}
	}
	return close, nil
}
