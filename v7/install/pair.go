package install

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/bytemare/opaque"
)

// The new computer and the queue prove to each other that they hold the same
// six digits, with OPAQUE (RFC 9807) from github.com/bytemare/opaque. The new
// computer takes OPAQUE's server part and registers its own code with itself.
// The queue takes the client part once the owner has typed the code.
//
// OPAQUE's context carries the TLS identity each side actually sees, the
// session, the credential's digest and the facts the owner is shown. A relay
// between the two makes those differ, so both sides refuse. What it can still
// do is guess all six digits once towards each side, about 1 in 500,000 for
// each code the owner types. Nothing on the wire can be searched afterwards.
//
// The library's authors ask for: its default configuration, a confidential
// transport, KE3 checked before the result is used, and limits on attempts
// from the application. Each code answers one KE1 and one KE2, then ends.

var errPair = errors.New("the codes did not match")

const queueIdentity = "mycelium queue"

func pairConfig(pin, session, passkey string, k Knock) (*opaque.Configuration, error) {
	if !sixDigits.MatchString(passkey) {
		return nil, errors.New("a code is eight digits")
	}
	c := opaque.DefaultConfiguration()
	var err error
	c.Context, err = json.Marshal(struct {
		Protocol, Pin, Session string
		Facts                  Knock
	}{"mycelium attach v2", pin, session, k})
	return c, err
}

// newcomer is the new computer's side of one code.
type newcomer struct {
	server *opaque.Server
	record *opaque.ClientRecord
	mac    []byte // the queue's proof, expected in KE3
}

func newNewcomer(pin, session, passkey string, k Knock) (*newcomer, error) {
	conf, err := pairConfig(pin, session, passkey, k)
	if err != nil {
		return nil, err
	}
	s, err := conf.Server()
	if err != nil {
		return nil, err
	}
	private, public := conf.KeyGen()
	if err := s.SetKeyMaterial(&opaque.ServerKeyMaterial{Identity: []byte(k.Credential), PrivateKey: private,
		PublicKeyBytes: public.Encode(), OPRFGlobalSeed: conf.GenerateOPRFSeed()}); err != nil {
		return nil, err
	}
	c, err := conf.Client()
	if err != nil {
		return nil, err
	}
	defer c.ClearState()
	id := opaque.RandomBytes(64)
	ask, err := c.RegistrationInit([]byte(passkey))
	if err != nil {
		return nil, err
	}
	answer, err := s.RegistrationResponse(ask, id, nil)
	if err != nil {
		return nil, err
	}
	record, _, err := c.RegistrationFinalize(answer, []byte(queueIdentity), []byte(k.Credential))
	if err != nil {
		return nil, err
	}
	return &newcomer{server: s, record: &opaque.ClientRecord{RegistrationRecord: record, CredentialIdentifier: id,
		ClientIdentity: []byte(queueIdentity)}}, nil
}

// answer takes the queue's KE1 and returns KE2. A code answers only once.
func (n *newcomer) answer(ke1 []byte) ([]byte, error) {
	if n.record == nil {
		return nil, errPair
	}
	record := n.record
	n.record = nil
	m, err := n.server.Deserialize.KE1(ke1)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errPair, err)
	}
	ke2, out, err := n.server.GenerateKE2(m, record)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errPair, err)
	}
	n.mac = out.ClientMAC
	return ke2.Serialize(), nil
}

// proven checks the queue's KE3. Only then may the new computer use it.
func (n *newcomer) proven(ke3 []byte) error {
	m, err := n.server.Deserialize.KE3(ke3)
	if err != nil || len(n.mac) == 0 || n.server.LoginFinish(m, n.mac) != nil {
		return errPair
	}
	return nil
}

// approver is the queue's side, once the owner has typed the code.
type approver struct {
	client     *opaque.Client
	credential string
	ke1        []byte
}

func newApprover(pin, session, passkey string, k Knock) (*approver, error) {
	conf, err := pairConfig(pin, session, passkey, k)
	if err != nil {
		return nil, err
	}
	c, err := conf.Client()
	if err != nil {
		return nil, err
	}
	ke1, err := c.GenerateKE1([]byte(passkey))
	if err != nil {
		return nil, err
	}
	return &approver{client: c, credential: k.Credential, ke1: ke1.Serialize()}, nil
}

// finish proves the new computer from its KE2 and returns KE3, the queue's
// own proof. It works once.
func (a *approver) finish(ke2 []byte) ([]byte, error) {
	if a.client == nil {
		return nil, errPair
	}
	c := a.client
	a.client = nil
	defer c.ClearState()
	m, err := c.Deserialize.KE2(ke2)
	if err != nil {
		return nil, errPair
	}
	ke3, _, _, err := c.GenerateKE3(m, []byte(queueIdentity), []byte(a.credential))
	if err != nil {
		return nil, errPair
	}
	return ke3.Serialize(), nil
}
