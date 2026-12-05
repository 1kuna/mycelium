package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const uninstallRetiredFile = "uninstall-retired.json"

// Uninstall uses the installed authority to leave the fleet before removing a
// worker. Queue installations still use the local service removal path.
func Uninstall(ctx context.Context, c ServiceConfig, dry, now bool, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Role != "worker" || dry {
		return uninstallLocal(ctx, c, dry, command, nil, nil)
	}
	if c.Name == "" || c.HostID == "" || c.State == "" {
		return errors.New("uninstall requires the installed worker identity and state directory")
	}
	unlock, err := commandLock(c.State, fleetUpdateLockFile, false)
	if err != nil {
		return err
	}
	defer unlock()

	dir := filepath.Dir(c.Config)
	marker := filepath.Join(dir, uninstallRetiredFile)
	path := "/api/workers/" + url.PathEscape(c.Name) + "/uninstall"
	request := workerRemovalRequest{Host: c.HostID, Now: now}
	var client Client
	retired := false
	beforeStop := func() error {
		if info, err := os.Lstat(marker); err == nil && info.Mode().IsRegular() {
			retired = true
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("invalid uninstall receipt at %s", marker)
		}
		request.Session, err = installedWorkerSession(c.State)
		if err != nil {
			return err
		}
		client, err = uninstallClient(c)
		if err != nil {
			return err
		}
		interval := c.Heartbeat
		if interval <= 0 {
			interval = time.Second
		}
		for {
			var reply workerRemovalReply
			if err := client.Call(ctx, http.MethodPost, path, request, &reply); err != nil {
				return fmt.Errorf("drain worker before uninstall: %w", err)
			}
			if reply.Ready {
				return nil
			}
			if err := enrollmentPause(ctx, interval); err != nil {
				return err
			}
		}
	}
	afterStop := func() error {
		if !retired {
			if request.Session == "" {
				var err error
				request.Session, err = installedWorkerSession(c.State)
				if err != nil {
					return err
				}
			}
			request.Stopped = true
			var reply workerRemovalReply
			if err := client.Call(ctx, http.MethodPost, path, request, &reply); err != nil {
				return fmt.Errorf("retire stopped worker: %w", err)
			}
			if !reply.Ready {
				return errors.New("queue did not confirm worker retirement")
			}
			// Cleanup may need a retry after the credentials have been removed.
			if err := saveWorkerJSON(dir, uninstallRetiredFile, request.Session); err != nil {
				return err
			}
		}
		for _, credential := range []string{c.JoiningFile, c.Credentials} {
			// Installed credential copies live alongside the config. An
			// operator-supplied EnvironmentFile may serve other installations.
			if credential != "" && filepath.Dir(credential) == dir && credential != c.EnvironmentFile {
				if err := os.Remove(credential); err != nil && !errors.Is(err, os.ErrNotExist) {
					return fmt.Errorf("remove installed credential: %w", err)
				}
			}
		}
		return nil
	}
	return uninstallLocal(ctx, c, false, command, beforeStop, afterStop)
}

func installedWorkerSession(dir string) (string, error) {
	data, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var state workerState
	if err := decodeWorkerState(data, &state); err != nil {
		return "", fmt.Errorf("read installed worker session: %w", err)
	}
	return state.Session, nil
}

func uninstallClient(c ServiceConfig) (Client, error) {
	if c.JoiningFile != "" {
		invitation, err := ReadInvitation(c.JoiningFile)
		if err != nil {
			return Client{}, errors.New("cannot read installed joining authority")
		}
		client, err := invitation.Client(invitation.SavedJoiningAddress(c.JoiningFile))
		return client.WithProgressWatch(), err
	}

	if c.EnvironmentFile == "" {
		client, err := fleetClient(c)
		return fleetNoRedirect(client), err
	}
	token, address, err := ReadFleetEnvironment(c.EnvironmentFile)
	if err != nil {
		return Client{}, errors.New("cannot read installed queue credentials")
	}
	if strings.Contains(address, ",") {
		client, err := NewMultiEndpointClient(address, token)
		return client.WithProgressWatch(), err
	}
	client := Client{URL: address, Token: token, HTTP: &http.Client{Transport: clientTransport}}
	return fleetNoRedirect(client.WithProgressWatch()), nil
}
