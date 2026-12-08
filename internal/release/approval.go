package release

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"mycelium/internal/myce"
)

// ReadApproval verifies a local manifest and constructs the public approval request.
func ReadApproval(manifest, key, origin, ca string, force bool) (myce.EnrollmentReleaseApproval, string, error) {
	data, err := os.ReadFile(manifest)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	pub, err := myce.ReadReleasePublicKey(key)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	var cert []byte
	if ca != "" {
		if cert, err = os.ReadFile(ca); err != nil {
			return myce.EnrollmentReleaseApproval{}, "", err
		}
	}
	return approval(data, pub, origin, string(cert), force)
}

// FetchApproval builds the approval for version from the queue's approved
// release: each release is published in a directory named for its version
// beside the current one, signed by the publisher key the queue already holds.
func FetchApproval(ctx context.Context, current myce.EnrollmentRelease, version string, force bool) (myce.EnrollmentReleaseApproval, error) {
	u, err := url.Parse(strings.TrimRight(current.Origin, "/"))
	if err != nil || u.Path == "" {
		return myce.EnrollmentReleaseApproval{}, fmt.Errorf("queue release URL %q has no release directory", current.Origin)
	}
	u.Path = path.Join(path.Dir(u.Path), version)
	origin := u.String()
	trust := &tls.Config{MinVersion: tls.VersionTLS12} // Ordinary HTTPS trust unless the queue holds a CA.
	if current.CACert != "" {
		trust.RootCAs = x509.NewCertPool()
		trust.RootCAs.AppendCertsFromPEM([]byte(current.CACert))
	}
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, TLSClientConfig: trust}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, "GET", origin+"/release.json", nil)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return myce.EnrollmentReleaseApproval{}, fmt.Errorf("%s/release.json: HTTP %d", origin, resp.StatusCode)
	}
	approved, published, err := approval(data, ed25519.PublicKey(current.PublisherKey), origin, current.CACert, force)
	if err == nil && published != version {
		err = fmt.Errorf("%s/release.json is signed for %s", origin, published)
	}
	return approved, err
}

func approval(data []byte, pub ed25519.PublicKey, origin, ca string, force bool) (myce.EnrollmentReleaseApproval, string, error) {
	m, err := myce.VerifyRelease(data, pub)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	approval := myce.EnrollmentReleaseApproval{SignedRelease: data, PublicKey: pub, Origin: origin, CACert: ca, AllowDowngrade: force}
	if err = (myce.EnrollmentRelease{Manifest: m, Origin: approval.Origin, CACert: approval.CACert}).Validate(); err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	return approval, m.Version, nil
}
