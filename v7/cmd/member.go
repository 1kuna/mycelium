package main

import (
	"cmp"
	"crypto/tls"
	"encoding/json"
	"log"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/install"
	"mycelium/v7/localfs"
	"mycelium/v7/standby"
)

// homeSettings are the settings of the queue's home, as a member last heard
// them.
func homeSettings(n contract.NodeConfig) (s contract.QueueSettings, err error) {
	data, err := os.ReadFile(install.SettingsPath(n.DB))
	if err == nil {
		err = json.Unmarshal(data, &s)
	}
	return s, err
}

// queueMember is how this queue shares itself with other machines (#1176).
// They hear each other one port above the one other machines join at.
func queueMember(n contract.NodeConfig, token string, cert tls.Certificate, store *contract.SeatStore) (*dev.StandbyConfig, error) {
	w, _ := client.ReadInstalled(client.DefaultConfigs()[0]) // without a worker the queue's own name does
	c := &dev.StandbyConfig{Config: standby.Config{Machine: cmp.Or(w.Host, n.Host), Joins: n.Member}}
	if n.JoiningListen == "" { // nobody else can join
		return c, nil
	}
	_, joining, err := net.SplitHostPort(n.JoiningListen)
	if err != nil {
		return nil, err
	}
	port, err := net.LookupPort("tcp", joining)
	if err != nil {
		return nil, err
	}
	identity, err := os.ReadFile(install.IdentityPath(filepath.Dir(n.DB)))
	if err != nil {
		return nil, err
	}
	c.Listen, c.Identity = ":"+strconv.Itoa(port+1), &cert
	c.Package = contract.SeatPackage{Identity: identity, Token: token, Listen: n.Listen, Joining: ":" + strconv.Itoa(port), Settings: n.Settings()}
	c.Package.Settings.Store = store
	if w.JoiningFile != "" {
		if j, err := client.ReadJoining(w.JoiningFile); err == nil {
			c.Seats = j.Seats()
		}
	}
	if n.Member {
		c.Changed = func(s contract.QueueSettings) {
			if was, err := homeSettings(n); err == nil && reflect.DeepEqual(was, s) {
				return
			}
			data, err := json.Marshal(s)
			if err == nil {
				err = localfs.WriteDurable(install.SettingsPath(n.DB), data)
			}
			if err != nil {
				log.Printf("queue: its home's new settings aren't saved here: %v", err)
			}
		}
	}
	return c, nil
}
