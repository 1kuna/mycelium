package contract

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net/http"
)

// Fingerprint is the pin of a TLS identity: hex SHA-256 of its certificate
// (DER), r6.77's form, which existing joining files hold.
func Fingerprint(certDER []byte) string {
	sum := sha256.Sum256(certDER)
	return hex.EncodeToString(sum[:])
}

// PinnedTransport trusts exactly the TLS identity with this fingerprint.
// Discovery may find the address; only the pin grants trust.
func PinnedTransport(pin string) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // replaced by the exact pin check below
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return errors.New("tls identity: no certificate")
			}
			if Fingerprint(raw[0]) != pin {
				return ErrIdentity
			}
			return nil
		},
	}
	return t
}

// ErrIdentity: the TLS endpoint is not the pinned identity. Never retried.
var ErrIdentity = errors.New("tls identity: the endpoint's certificate does not match the pinned fingerprint")
