package myce

import (
	"encoding/json"
	"errors"
	"log"
	"os"
)

type joiningRoute struct {
	Fingerprint string
	Anchor      string
	Address     string
}

// SavedJoiningAddress returns the last endpoint that accepted a worker
// check-in, or its provisioned address. Address repair changes the anchor
// and makes any old cache inapplicable without rewriting the trust file.
func (i Invitation) SavedJoiningAddress(path string) string {
	var route joiningRoute
	if path != "" && readJoiningWorkerState(path+".route", &route) &&
		route.Fingerprint == i.Fingerprint && route.Anchor == i.Address && joiningURL(route.Address) == nil {
		return route.Address
	}
	return i.Address
}

func (c Client) saveJoiningAddress() {
	e := c.joining
	if e == nil || e.path == "" {
		return
	}
	address := e.origin.Load().(string)
	if address == e.saved {
		e.saveFailed = false
		return
	}
	route := joiningRoute{Fingerprint: e.invitation.Fingerprint, Anchor: e.invitation.Address, Address: address}
	data, err := json.Marshal(route)
	if err == nil {
		err = writeInstallFile(e.path+".route", data, 0600, installFiles{}, nil)
	}
	if err != nil {
		if !e.saveFailed {
			log.Print("Mycelium could not save the verified queue address for its next restart")
		}
		e.saveFailed = true
		return
	}
	e.saved, e.saveFailed = address, false
}

const JoiningLocalNetworkHint = "Mycelium could not reach the queue over the local network. If access is blocked, approve Mycelium in System Settings > Privacy & Security > Local Network. The worker retries automatically."

type joiningNetworkObservation struct {
	PID   int
	Birth string
}

// JoiningNetworkStatus reports the worker's own route failure to local status.
// Terminal may have Local Network access while the LaunchAgent still needs it.
type JoiningNetworkStatus struct {
	path      string
	blocked   bool
	published bool
}

func NewJoiningNetworkStatus(invitationPath string) *JoiningNetworkStatus {
	return &JoiningNetworkStatus{path: invitationPath + ".local-network"}
}

func (s *JoiningNetworkStatus) Observe(err error) {
	if s == nil {
		return
	}
	blocked := errors.Is(err, ErrLocalNetworkAccess) || localNetworkUnavailable(err)
	if blocked && !s.blocked {
		log.Print(JoiningLocalNetworkHint)
	}
	s.blocked = blocked
	if blocked && !s.published {
		pid := os.Getpid()
		birth, err := processBirth(pid)
		if err == nil {
			data, _ := json.Marshal(joiningNetworkObservation{PID: pid, Birth: birth})
			s.published = writeFileAtomic(s.path, data) == nil
		}
	} else if !blocked && s.published {
		err := os.Remove(s.path)
		s.published = err != nil && !errors.Is(err, os.ErrNotExist)
	}
}

func JoiningLocalNetworkBlocked(invitationPath string) bool {
	var observation joiningNetworkObservation
	if invitationPath == "" || !readJoiningWorkerState(invitationPath+".local-network", &observation) || observation.PID <= 0 || observation.Birth == "" {
		return false
	}
	birth, err := processBirth(observation.PID)
	return err == nil && birth == observation.Birth
}

func readJoiningWorkerState(path string, state any) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return false
	}
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, state) == nil
}
