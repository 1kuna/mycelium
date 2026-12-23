package install

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/mod/semver"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/store"
	"mycelium/v7/worker"
)

// Targets are the release builds, with whether each needs cgo (native Mac
// owner sensing).
var Targets = []struct {
	OS, Arch string
	Cgo      bool
}{{"linux", "amd64", false}, {"linux", "arm64", false}, {"darwin", "arm64", true}}

type Artifact struct {
	OS     string `json:"os"`
	Arch   string `json:"arch"`
	File   string `json:"file"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// Manifest is what the publisher signs: one artifact per target.
type Manifest struct {
	Version        string     `json:"version"`
	WorkerProtocol string     `json:"worker_protocol"`
	Artifacts      []Artifact `json:"artifacts"`
}

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (m Manifest) Validate() error {
	if !semver.IsValid(m.Version) || m.WorkerProtocol != contract.WorkerProtocol {
		return errors.New("release version or worker protocol incompatible")
	}
	if len(m.Artifacts) != len(Targets) {
		return errors.New("release requires exactly one artifact per target")
	}
	for _, t := range Targets {
		if a, ok := m.Artifact(t.OS, t.Arch); !ok || a.File != "myce-"+t.OS+"-"+t.Arch || !hex64.MatchString(a.SHA256) || a.Size <= 0 {
			return fmt.Errorf("release artifact for %s/%s missing or invalid", t.OS, t.Arch)
		}
	}
	return nil
}

func (m Manifest) Artifact(goos, arch string) (Artifact, bool) {
	for _, a := range m.Artifacts {
		if a.OS == goos && a.Arch == arch {
			return a, true
		}
	}
	return Artifact{}, false
}

// Signed is release.json: the manifest bytes and their Ed25519 signature.
type Signed struct {
	Manifest  json.RawMessage `json:"manifest"`
	Signature []byte          `json:"signature"`
}

// Verify checks a signed release against the publisher key.
func Verify(data []byte, key ed25519.PublicKey) (Manifest, error) {
	var s Signed
	var m Manifest
	if len(key) != ed25519.PublicKeySize || json.Unmarshal(data, &s) != nil || !ed25519.Verify(key, s.Manifest, s.Signature) {
		return m, errors.New("release manifest signature refused")
	}
	if err := json.Unmarshal(s.Manifest, &m); err != nil {
		return m, errors.New("invalid release manifest")
	}
	return m, m.Validate()
}

// Release is the approved fleet target (the contract.SettingRelease value).
// Targets is the part the queue core reads (contract.FleetRelease).
type Release struct {
	contract.FleetRelease
	Signed   []byte   `json:"signed_release"`
	Key      []byte   `json:"publisher_key"`
	Manifest Manifest `json:"manifest"`
	Origin   string   `json:"origin"` // publisher HTTPS directory of this version
	CACert   string   `json:"ca_cert,omitempty"`
}

// Target is the check-in directive for a machine of this OS and arch.
func (r Release) Target(goos, arch string) *contract.ReleaseTarget {
	a, ok := r.Manifest.Artifact(goos, arch)
	if !ok {
		return nil
	}
	return &contract.ReleaseTarget{Version: r.Manifest.Version, SHA256: a.SHA256,
		URL: "/api/fleet/artifact?os=" + url.QueryEscape(goos) + "&arch=" + url.QueryEscape(arch)}
}

// Approval is POST /api/fleet/release. Provision replaces the publisher key
// (first approval or rotation); otherwise the key must match the held one.
type Approval struct {
	Signed    []byte `json:"signed_release"`
	Key       []byte `json:"public_key"`
	Origin    string `json:"origin"`
	CACert    string `json:"ca_cert,omitempty"`
	Provision bool   `json:"provision,omitempty"`
}

// Self is the queue's own upgrade. The queue runs an approved release
// before any worker is sent it: approval replaces the queue's binary and
// restarts it, and the restarted queue (Converge) then names the release in
// check-in replies. So no worker downloads through a queue that is about to
// restart, and a publisher the queue can't fetch from refuses the approval
// before anything is stored.
type Self struct {
	mu        sync.Mutex
	Followers func(context.Context, string) error
	Running   string // this binary's release
	Exe       string // its installed path, replaced in place
	Restart   func() // the approved binary is at Exe: restart into it
}

func fleetHandler(q contract.Queue, self *Self) http.Handler {
	m := http.NewServeMux()
	current := func(ctx context.Context) (Release, bool, error) {
		var r Release
		raw, err := q.Setting(ctx, contract.SettingRelease)
		if err != nil || len(raw) == 0 {
			return r, false, err
		}
		return r, true, json.Unmarshal(raw, &r)
	}
	m.HandleFunc("GET /api/fleet/release", func(w http.ResponseWriter, req *http.Request) {
		r, ok, err := current(req.Context())
		switch {
		case err != nil:
			apiError(w, 500, "request_failed", "release unreadable")
		case !ok:
			apiError(w, 404, contract.CodeArtifactUnknown, "no release is approved")
		default:
			reply(w, r)
		}
	})
	// Serialize the read, staged file and approval, independently of queue work.
	var approving sync.Mutex
	lock := &approving
	if self != nil {
		lock = &self.mu
	}
	var restarting bool
	m.HandleFunc("POST /api/fleet/release", func(w http.ResponseWriter, req *http.Request) {
		var a Approval
		if !decode(w, req, &a) {
			return
		}
		lock.Lock()
		defer lock.Unlock()
		old, ok, err := current(req.Context())
		if err != nil {
			apiError(w, 500, "request_failed", "release unreadable")
			return
		}
		r, err := Approve(a, old, ok)
		if err != nil {
			apiError(w, 409, "release_refused", err.Error())
			return
		}
		// Versions order by their date. One from a clock that ran ahead would
		// refuse every later release.
		if at, ok := releaseTime(r.Manifest.Version); ok && at.After(time.Now()) {
			apiError(w, 409, "release_refused", fmt.Sprintf("release %s is dated after this queue's clock; correct the signing machine's clock and build it again", r.Manifest.Version))
			return
		}
		same := ok && r.sameTarget(old)
		if restarting && !same {
			apiError(w, 409, "release_refused", "queue restart in progress")
			return
		}
		upgrade := !restarting && self != nil && r.Manifest.Version != self.Running
		if upgrade {
			r.Targets = nil // workers are sent it once the queue runs it
		}
		status, code, reason := 502, "release_refused", "the queue cannot install this release: "
		commit := func() error {
			if !same {
				value, _ := json.Marshal(r)
				if err := q.SetSetting(req.Context(), contract.SettingRelease, value); err != nil {
					status, code, reason = 500, "request_failed", "release not stored: "
					return err
				}
			}
			if self != nil && !restarting && len(r.Targets) == 0 && self.Followers != nil {
				if err := self.Followers(req.Context(), r.Manifest.Version); err != nil {
					status, code, reason = 503, "release_pending", "approved; queue voters pending: "
					return err
				}
			}
			if same && !restarting && self != nil && self.Running == r.Manifest.Version && len(r.Targets) == 0 {
				if err := enableWorkers(req.Context(), q, r); err != nil {
					status, code, reason = 503, "release_pending", "approved; worker targets pending: "
					return err
				}
			}
			status, code, reason = 500, "request_failed", "release stored, but the queue binary was not replaced: "
			return nil
		}
		if upgrade {
			err = self.install(req.Context(), r, commit)
		} else {
			err = commit()
		}
		if err != nil {
			apiError(w, status, code, reason+err.Error())
			return
		}
		// A sized reply is whole once flushed, so the restart that closes
		// every connection can't cut it short.
		body, _ := json.Marshal(map[string]string{"approved_version": r.Manifest.Version, "origin": r.Origin})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		if upgrade && req.ProtoMajor == 1 {
			// A retry must not reuse a connection the restart is about to close.
			w.Header().Set("Connection", "close")
		}
		w.Write(body)
		if upgrade {
			http.NewResponseController(w).Flush()
			restarting = true
			self.Restart()
		}
	})
	m.HandleFunc("GET /api/fleet/artifact", func(w http.ResponseWriter, req *http.Request) {
		r, ok, err := current(req.Context())
		a, found := r.Manifest.Artifact(req.URL.Query().Get("os"), req.URL.Query().Get("arch"))
		if err != nil || !ok || !found || len(r.Targets) == 0 {
			apiError(w, 404, contract.CodeArtifactUnknown, "no approved artifact for that target")
			return
		}
		serveArtifact(w, req, r, a)
	})
	return m
}

// releaseTime is the date in a version like v7.0.20261222030405-gCOMMIT.
func releaseTime(version string) (time.Time, bool) {
	patch, _, _ := strings.Cut(strings.TrimPrefix(version, semver.MajorMinor(version)+"."), "-")
	at, err := time.Parse("20060102150405", patch)
	return at, err == nil
}

func serveArtifact(w http.ResponseWriter, req *http.Request, r Release, a Artifact) {
	etag := `"` + a.SHA256 + `"`
	var offset int64
	partial := false
	if match := req.Header.Get("If-Range"); match == "" || match == etag {
		// GetPath in both releases resumes with a single open-ended range.
		if start, ok := strings.CutPrefix(req.Header.Get("Range"), "bytes="); ok {
			if start, ok := strings.CutSuffix(start, "-"); ok {
				if n, err := strconv.ParseUint(start, 10, 63); err == nil {
					offset, partial = int64(n), true
				}
			}
		}
	}
	if offset >= a.Size {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", a.Size))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	get, err := http.NewRequestWithContext(req.Context(), http.MethodGet, r.Origin+"/"+a.File, nil)
	if err != nil {
		apiError(w, 502, "request_failed", "invalid artifact publisher URL")
		return
	}
	get.Header.Set("Accept-Encoding", "identity")
	contentRange := fmt.Sprintf("bytes %d-%d/%d", offset, a.Size-1, a.Size)
	if partial {
		get.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := publisher(r.CACert).Do(get)
	if err != nil {
		apiError(w, 502, "request_failed", "publisher unreachable")
		return
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		// Some publishers only serve whole files. Skip the prefix without
		// buffering it or claiming a partial response before it arrives.
		if _, err := io.CopyN(io.Discard, resp.Body, offset); err != nil {
			apiError(w, 502, "request_failed", "publisher artifact was cut short before the requested range")
			return
		}
	case partial && resp.StatusCode == http.StatusPartialContent:
		if resp.Header.Get("Content-Range") != contentRange {
			apiError(w, 502, "request_failed", "publisher returned an invalid artifact range")
			return
		}
	default:
		apiError(w, 502, "request_failed", fmt.Sprintf("publisher answered HTTP %d", resp.StatusCode))
		return
	}
	w.Header().Set("Content-Length", fmt.Sprint(a.Size-offset))
	w.Header().Set("ETag", etag)
	if partial {
		w.Header().Set("Content-Range", contentRange)
		w.WriteHeader(http.StatusPartialContent)
	}
	io.CopyN(w, resp.Body, a.Size-offset) // the worker verifies size and digest
}

func (r Release) sameTarget(other Release) bool {
	return bytes.Equal(r.Signed, other.Signed) && bytes.Equal(r.Key, other.Key) &&
		r.Origin == other.Origin && r.CACert == other.CACert
}

// Approve checks an approval against the release already held.
func Approve(a Approval, old Release, held bool) (Release, error) {
	if held && !a.Provision && string(a.Key) != string(old.Key) {
		return Release{}, errors.New("publisher key differs from the provisioned key; rotate with --release-key")
	}
	m, err := Verify(a.Signed, a.Key)
	if err != nil {
		return Release{}, err
	}
	if u, err := url.Parse(a.Origin); err != nil || u.Scheme != "https" || u.Host == "" {
		return Release{}, errors.New("release origin must be an https directory")
	}
	r := Release{Signed: a.Signed, Key: a.Key, Manifest: m, Origin: strings.TrimRight(a.Origin, "/"), CACert: a.CACert}
	if held && r.sameTarget(old) {
		return old, nil
	}
	if held && semver.Compare(m.Version, old.Manifest.Version) <= 0 {
		return Release{}, fmt.Errorf("release %s is not newer than approved %s", m.Version, old.Manifest.Version)
	}
	r.EnableTargets()
	return r, nil
}

// targets is the check-in directive for every artifact in the release.
func (r *Release) EnableTargets() {
	t := map[string]contract.ReleaseTarget{}
	for _, art := range r.Manifest.Artifacts {
		t[art.OS+"/"+art.Arch] = *r.Target(art.OS, art.Arch)
	}
	r.Targets = t
}

// Converge runs before the queue serves. When the approved release is newer
// than the one running, it puts the approved binary at Exe and returns true:
// restart into it. Workers are only ever sent the release this queue runs.
func (s *Self) Converge(ctx context.Context, q contract.Queue) (restart bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := q.Setting(ctx, contract.SettingRelease)
	if err != nil || len(raw) == 0 {
		return false, err
	}
	var r Release
	if err := json.Unmarshal(raw, &r); err != nil {
		return false, err
	}
	verified, err := Verify(r.Signed, r.Key)
	if err != nil {
		return false, err
	}
	r.Manifest = verified
	if r.Manifest.Version != s.Running && len(r.Targets) > 0 {
		// The approved release got as far as naming itself to workers, and then
		// this queue was recovered with another build: it could not serve.
		r.Targets = nil
		if err := storeRelease(ctx, q, r); err != nil {
			return false, err
		}
	}
	// A queue recovered with a newer build keeps it, and workers are sent
	// nothing until a release passes it.
	if semver.Compare(r.Manifest.Version, s.Running) < 0 {
		return false, nil
	}
	if s.Followers != nil && len(r.Targets) == 0 {
		if err := s.Followers(ctx, r.Manifest.Version); err != nil {
			return false, err
		}
	}
	if r.Manifest.Version != s.Running {
		err := s.install(ctx, r, nil)
		return err == nil, err
	}
	if len(r.Targets) > 0 {
		return false, nil
	}
	return false, enableWorkers(ctx, q, r)
}

func enableWorkers(ctx context.Context, q contract.Queue, r Release) error {
	r.EnableTargets()
	return storeRelease(ctx, q, r)
}

func storeRelease(ctx context.Context, q contract.Queue, r Release) error {
	value, _ := json.Marshal(r)
	return q.SetSetting(ctx, contract.SettingRelease, value)
}

// InstallFollower only consumes the voter's locally committed approval.
// Recheck leadership after the download before replacing its executable.
func (s *Self) InstallFollower(ctx context.Context, raw []byte, version string, current func() bool) error {
	var r Release
	if err := json.Unmarshal(raw, &r); err != nil {
		return err
	}
	manifest, err := Verify(r.Signed, r.Key)
	if err != nil {
		return err
	}
	if manifest.Version != version || len(r.Targets) != 0 {
		return errors.New("approval changed")
	}
	r.Manifest = manifest
	return s.install(ctx, r, func() error {
		if !current() {
			return errors.New("queue leader changed")
		}
		return nil
	})
}

// install puts this machine's artifact of r, fetched from the publisher, at Exe.
func (s *Self) install(ctx context.Context, r Release, commit func() error) error {
	a, ok := r.Manifest.Artifact(runtime.GOOS, runtime.GOARCH)
	if !ok {
		return fmt.Errorf("release %s has no %s/%s artifact", r.Manifest.Version, runtime.GOOS, runtime.GOARCH)
	}
	return Ensure(ctx, s.Exe, Build{Version: r.Manifest.Version, SHA256: a.SHA256, Fetch: func(ctx context.Context, path string) error {
		return download(ctx, publisher(r.CACert), r.Origin+"/"+a.File, a, path)
	}}, commit)
}

// download writes the artifact at u to path, checking its size and SHA-256.
func download(ctx context.Context, hc *http.Client, u string, a Artifact, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(resp.Body, a.Size+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if n != a.Size || hex.EncodeToString(h.Sum(nil)) != a.SHA256 {
		return fmt.Errorf("%s does not match the signed manifest", a.File)
	}
	return nil
}

// publisher is an HTTPS client trusting the publisher's CA when one is held.
func publisher(ca string) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if ca != "" {
		t.TLSClientConfig.RootCAs = x509.NewCertPool()
		t.TLSClientConfig.RootCAs.AppendCertsFromPEM([]byte(ca))
	}
	return &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

const releaseUsage = `usage: myce release approve VERSION [--verify-only] [--standalone-only]
       myce release approve --release-manifest FILE --release-key PUBLIC_PEM --release-url HTTPS_DIRECTORY [--release-ca PEM] [--verify-only] [--standalone-only]
       myce release manifest --dir DIR --version VERSION --signing-key PRIVATE_PEM [--commit COMMIT] [--assembly-receipt FILE --assembly-sha256 SHA256]
       myce release build-targets`

func releaseCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	switch {
	case len(args) == 1 && args[0] == "build-targets":
		for _, t := range Targets {
			fmt.Fprintf(stdout, "%s %s %d\n", t.OS, t.Arch, map[bool]int{true: 1}[t.Cgo])
		}
		return nil
	case len(args) > 0 && args[0] == "approve":
		return approveCmd(ctx, args[1:], stdout, stderr)
	case len(args) > 0 && args[0] == "manifest":
		return manifestCmd(args[1:], stderr)
	}
	return errors.New(releaseUsage)
}

func approveCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("release approve", flag.ContinueOnError)
	f.SetOutput(stderr)
	manifest := f.String("release-manifest", "", "signed release JSON, for provisioning or key rotation")
	keyFile := f.String("release-key", "", "publisher Ed25519 public key PEM, for provisioning or rotation")
	origin := f.String("release-url", "", "publisher HTTPS directory, for provisioning or rotation")
	caFile := f.String("release-ca", "", "publisher CA PEM (default ordinary HTTPS trust)")
	verifyOnly := f.Bool("verify-only", false, "verify the signed release without approving it")
	standaloneOnly := f.Bool("standalone-only", false, "require a single queue writer before approval")
	a := authorityFlags(f)
	if err := parseMixed(f, args); err != nil {
		return err
	}
	provisioned := *manifest == "" && *keyFile == "" && *origin == "" && *caFile == ""
	if !(provisioned && f.NArg() == 1 || f.NArg() == 0 && *manifest != "" && *keyFile != "" && *origin != "") {
		return errors.New("usage: myce release approve VERSION, or with --release-manifest, --release-key and --release-url")
	}
	var c *client.Client
	var err error
	ap := Approval{Origin: strings.TrimRight(*origin, "/"), Provision: !provisioned}
	if provisioned {
		// The queue's approved release names the publisher key, CA and the
		// directory beside which every version is published.
		c, err = a.client()
		if err != nil {
			return err
		}
		var cur Release
		if err := c.Call(ctx, http.MethodGet, "/api/fleet/release", nil, &cur); err != nil {
			return err
		}
		u, err := url.Parse(cur.Origin)
		if err != nil {
			return err
		}
		u.Path = path.Join(path.Dir(u.Path), f.Arg(0))
		ap.Origin, ap.Key, ap.CACert = u.String(), cur.Key, cur.CACert
		if ap.Signed, err = fetch(ctx, publisher(cur.CACert), ap.Origin+"/release.json"); err != nil {
			return err
		}
	} else {
		if ap.Signed, err = os.ReadFile(*manifest); err != nil {
			return err
		}
		if ap.Key, err = readPublicKey(*keyFile); err != nil {
			return err
		}
		if *caFile != "" {
			ca, err := os.ReadFile(*caFile)
			if err != nil {
				return err
			}
			ap.CACert = string(ca)
		}
	}
	release, err := Approve(ap, Release{}, false)
	if err != nil {
		return err
	}
	m := release.Manifest
	if provisioned && m.Version != f.Arg(0) {
		return fmt.Errorf("%s/release.json is signed for %s", ap.Origin, m.Version)
	}
	if *verifyOnly {
		return json.NewEncoder(stdout).Encode(map[string]string{"verified_version": m.Version, "origin": ap.Origin})
	}
	if c == nil {
		c, err = a.client()
		if err != nil {
			return err
		}
	}
	if *standaloneOnly {
		if err := requireSingleQueueWriter(ctx, c); err != nil {
			return err
		}
	}
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, "/api/fleet/release", ap, &raw); err != nil {
		return err
	}
	_, err = stdout.Write(raw)
	return err
}

func requireSingleQueueWriter(ctx context.Context, c *client.Client) error {
	cluster, err := c.QueueCluster(ctx)
	if err != nil {
		return fmt.Errorf("cannot confirm standalone queue before approval: %w", err)
	}
	if cluster.Cluster == "" && len(cluster.SealKey) == 0 {
		return nil // The original standalone authority has no cluster profile.
	}
	if !cluster.Valid() {
		return errors.New("cannot confirm standalone queue before approval: invalid cluster profile")
	}

	// A returned writer serves its signed terminal generation before processing
	// a worker report. A Raft member rejects a nonempty generation at the
	// same point. Use an impossible generation and no worker identity so this
	// probe cannot enter reconciliation, even against a standalone queue.
	proof, err := c.Checkin(ctx, contract.Checkin{
		Round:              1,
		TerminalGeneration: strings.Repeat("0", store.MaxIdentityBytes+1),
	})
	const blocked = "replicated queue approval stopped: the first rollout requires a mixed-version voter upgrade path"
	if err != nil {
		return fmt.Errorf("%s: cannot confirm signed retirement: %w", blocked, err)
	}
	if proof.Seal == nil || !proof.Seal.Valid(cluster.SealKey, cluster.Cluster, 1) {
		return errors.New(blocked + ": no valid signed retirement")
	}
	return nil
}

func fetch(ctx context.Context, hc *http.Client, u string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 1<<20))
}

func readPublicKey(file string) (ed25519.PublicKey, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	p, _ := pem.Decode(b)
	if p == nil {
		return nil, errors.New("release key must be an Ed25519 public key PEM")
	}
	k, err := x509.ParsePKIXPublicKey(p.Bytes)
	key, ok := k.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, errors.New("release key must be an Ed25519 public key PEM")
	}
	return key, nil
}

// manifestCmd signs the manifest of the artifacts in a release directory.
func manifestCmd(args []string, stderr io.Writer) error {
	f := flag.NewFlagSet("release manifest", flag.ContinueOnError)
	f.SetOutput(stderr)
	dir := f.String("dir", "", "release artifacts directory")
	version := f.String("version", "", "release version")
	keyFile := f.String("signing-key", "", "private Ed25519 PKCS8 PEM (mode 0600)")
	f.String("commit", "", "release source commit")
	receipt := f.String("assembly-receipt", "", "assembly receipt")
	receiptSum := f.String("assembly-sha256", "", "independently retained SHA-256 of the assembly receipt")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *dir == "" || *keyFile == "" || (*receipt == "") != (*receiptSum == "") {
		return errors.New(releaseUsage)
	}
	if *receipt != "" {
		ref, err := client.Identify(*receipt)
		if err != nil || ref.SHA256 != *receiptSum {
			return errors.New("assembly receipt does not match its retained SHA-256")
		}
	}
	m := Manifest{Version: *version, WorkerProtocol: contract.WorkerProtocol}
	for _, t := range Targets {
		name := "myce-" + t.OS + "-" + t.Arch
		ref, err := client.Identify(filepath.Join(*dir, name))
		if err != nil {
			return err
		}
		m.Artifacts = append(m.Artifacts, Artifact{t.OS, t.Arch, name, ref.SHA256, ref.SizeBytes})
	}
	signed, err := Sign(m, *keyFile)
	if err != nil {
		return err
	}
	return writeFile(filepath.Join(*dir, "release.json"), signed, 0o644)
}

// Sign signs a valid manifest with a private key file nobody else can read.
func Sign(m Manifest, keyFile string) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	st, err := os.Stat(keyFile)
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("release signing key must be a private file (chmod 600)")
	}
	b, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	p, _ := pem.Decode(b)
	if p == nil {
		return nil, errors.New("release signing key must be PKCS8 Ed25519 PEM")
	}
	k, err := x509.ParsePKCS8PrivateKey(p.Bytes)
	key, ok := k.(ed25519.PrivateKey)
	if err != nil || !ok {
		return nil, errors.New("release signing key must be PKCS8 Ed25519 PEM")
	}
	raw, _ := json.Marshal(m)
	return json.Marshal(Signed{Manifest: raw, Signature: ed25519.Sign(key, raw)})
}

// Upgrade makes the myce at exe the release the queue names for this machine.
// It reads the signed release from the queue, verifies it with the publisher
// key and fetches the artifact through the queue. A worker then re-executes
// and adopts its running attempts (MY-55).
func Upgrade(ctx context.Context, c *client.Client, target contract.ReleaseTarget, exe string) error {
	var r Release
	if err := c.Call(ctx, http.MethodGet, "/api/fleet/release", nil, &r); err != nil {
		return err
	}
	return r.upgrade(ctx, c, target, exe)
}

func (r Release) upgrade(ctx context.Context, c *client.Client, target contract.ReleaseTarget, exe string) error {
	m, err := Verify(r.Signed, r.Key)
	if err != nil {
		return fmt.Errorf("%w: %w", worker.ErrReleaseRefused, err)
	}
	if m.Version != target.Version {
		return errors.New("approved version changed during upgrade")
	}
	a, ok := m.Artifact(runtime.GOOS, runtime.GOARCH)
	if !ok {
		return fmt.Errorf("%w: release %s has no %s/%s artifact", worker.ErrReleaseRefused, m.Version, runtime.GOOS, runtime.GOARCH)
	}
	if target.SHA256 != a.SHA256 {
		return errors.New("approved artifact differs from check-in")
	}
	r.Manifest = m
	err = Ensure(ctx, exe, Build{Version: m.Version, SHA256: a.SHA256, Fetch: func(ctx context.Context, path string) error {
		return c.GetPath(ctx, r.Target(a.OS, a.Arch).URL, contract.FileRef{SHA256: a.SHA256, SizeBytes: a.Size}, path)
	}}, nil)
	if errors.Is(err, errNewerInstalled) {
		return fmt.Errorf("%w: %w", worker.ErrReleaseRefused, err)
	}
	return err
}

// upgradeCmd brings this machine's myce to the fleet's release. Workers and
// the queue upgrade themselves; a machine that only submits runs this.
func upgradeCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("upgrade", flag.ContinueOnError)
	f.SetOutput(stderr)
	a := authorityFlags(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("upgrade accepts flags only")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return err
	}
	var r Release
	if err := c.Call(ctx, http.MethodGet, "/api/fleet/release", nil, &r); err != nil {
		return err
	}
	target, ok := r.Targets[runtime.GOOS+"/"+runtime.GOARCH]
	if !ok {
		return fmt.Errorf("the queue has not finished installing release %s, or it has no %s/%s build", r.Manifest.Version, runtime.GOOS, runtime.GOARCH)
	}
	if err := r.upgrade(ctx, c, target, exe); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%s is release %s\n", exe, target.Version)
	return err
}

func parseMixed(f *flag.FlagSet, args []string) error {
	var options, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		options = append(options, arg)
		name, _, inline := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if o := f.Lookup(name); o != nil && !inline && i+1 < len(args) {
			if b, ok := o.Value.(interface{ IsBoolFlag() bool }); !ok || !b.IsBoolFlag() {
				i++
				options = append(options, args[i])
			}
		}
	}
	return f.Parse(append(options, positional...))
}
