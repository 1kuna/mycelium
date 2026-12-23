package body

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// Identity is how a machine that serves others is recognised, kept over a
// restart so that jobs under way find it again.
type Identity struct {
	Cert, Private []byte
	Key           string // what a caller must know
	Port          int
	Pin           string `json:"-"`
	path          string
	pair          tls.Certificate
}

// LoadIdentity reads the identity at path, or makes one.
func LoadIdentity(path string) (*Identity, error) {
	id := &Identity{path: path}
	b, err := os.ReadFile(path)
	if err == nil && json.Unmarshal(b, id) == nil && len(id.Key) == 64 {
		var key any
		if key, err = x509.ParsePKCS8PrivateKey(id.Private); err == nil {
			id.pair = tls.Certificate{Certificate: [][]byte{id.Cert}, PrivateKey: key}
			id.Pin = contract.Fingerprint(id.Cert)
			return id, nil
		}
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("identity: %w", err)
	}
	if id.pair, id.Pin, err = certificate(); err != nil {
		return nil, err
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, err
	}
	id.Cert, id.Key = id.pair.Certificate[0], hex.EncodeToString(secret)
	if id.Private, err = x509.MarshalPKCS8PrivateKey(id.pair.PrivateKey); err != nil {
		return nil, err
	}
	return id, id.save()
}

func (id *Identity) save() error {
	b, err := json.Marshal(id)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(id.path), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(id.path+".new", b, 0o600); err != nil {
		return err
	}
	return os.Rename(id.path+".new", id.path)
}

// Listen takes the port it had before when it can.
func (id *Identity) Listen() (net.Listener, error) {
	c := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.pair}, NextProtos: []string{"http/1.1"}}
	// A machine that was unplugged says nothing, so its connections are asked.
	how := net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: contract.BodyPeriod, Interval: contract.BodyPeriod, Count: 5}}
	ln, err := how.Listen(context.Background(), "tcp", fmt.Sprintf(":%d", id.Port))
	if err != nil && id.Port != 0 {
		ln, err = how.Listen(context.Background(), "tcp", ":0")
	}
	if err != nil {
		return nil, err
	}
	if p := ln.Addr().(*net.TCPAddr).Port; p != id.Port {
		id.Port = p
		if err := id.save(); err != nil {
			ln.Close()
			return nil, err
		}
	}
	return tls.NewListener(ln, c), nil
}

// certificate makes a new identity. Its pin reaches others only through the
// queue, over the worker's own authenticated channel.
func certificate() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	now := time.Now()
	t := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: "myce body"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(10, 0, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, contract.Fingerprint(der), err
}
