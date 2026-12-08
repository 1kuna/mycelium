// Package client is the Go HTTP client for the queue: every consumer route,
// the worker protocol (contract.WorkerAPI) and verified file transfer
// (contract.Transfer). A call has no fixed timeout. It fails with
// queue_stalled only when GET /api/ping shows the queue stopped making
// progress while the call waited.
package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Config names the queue and its credential. Empty fields are filled from
// the joining file, then from the installed configuration (see Resolve).
type Config struct {
	Queue, Token, JoiningFile string
	HTTP                      *http.Client
}

// Joining is the private joining file (mode 0600): where the queue is, the
// pinned identity of its TLS endpoint, and the fleet token.
type Joining struct {
	Queue       string `json:"queue"`
	Fingerprint string `json:"fingerprint"`
	Token       string `json:"token,omitempty"`
}

// Installed is the installed configuration file: the contract's NodeConfig
// plus the pinned fingerprint of the queue's TLS identity.
type Installed struct {
	contract.NodeConfig
	Fingerprint string `json:"fingerprint,omitempty"`
}

// Client talks to one queue. It is safe for concurrent use.
type Client struct {
	base   *url.URL
	token  string
	hc     *http.Client
	period time.Duration // transport recovery period (RFC 6298's one second)
}

// New builds a client from explicit values, filling empty ones from the
// joining file when one is named.
func New(c Config) (*Client, error) {
	pin, err := joining(&c)
	if err != nil {
		return nil, err
	}
	return build(c, pin)
}

func joining(c *Config) (pin string, err error) {
	if c.JoiningFile == "" {
		return "", nil
	}
	j, err := ReadJoining(c.JoiningFile)
	c.Queue, c.Token = cmpOr(c.Queue, j.Queue), cmpOr(c.Token, j.Token)
	return j.Fingerprint, err
}

func build(c Config, pin string) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(c.Queue, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("queue address must be an http or https URL (set --queue or MYCE_QUEUE, or install this machine)")
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Transport: http.DefaultTransport}
		if pin != "" {
			hc.Transport = PinnedTransport(pin)
		}
	}
	return &Client{base: u, token: c.Token, hc: hc, period: time.Second}, nil
}

// FromInstalled builds the client this machine's installation uses. An
// empty path reads the installed worker, then the installed queue.
func FromInstalled(configPath string) (*Client, error) {
	return Resolve(configPath, Config{})
}

// Resolve fills each empty field of c from the joining file, then from the
// installed configuration. Explicit values always win.
func Resolve(configPath string, c Config) (*Client, error) {
	pin, err := joining(&c)
	if err != nil {
		return nil, err
	}
	if c.Queue == "" || c.Token == "" || configPath != "" {
		cfg, err := ReadInstalled(configPath)
		if err != nil && (configPath != "" || c.Queue == "") {
			return nil, err
		}
		if err == nil {
			if c.Token == "" {
				data, err := os.ReadFile(cfg.TokenFile)
				if err != nil {
					return nil, fmt.Errorf("installed token file unreadable: %w", err)
				}
				c.Token = strings.TrimSpace(string(data))
			}
			if c.Queue == "" {
				c.Queue, pin = cfg.Queue, cmpOr(pin, cfg.Fingerprint)
			}
		}
	}
	return build(c, pin)
}

// DefaultConfigs are the installed configuration paths, worker first.
func DefaultConfigs() []string {
	home, _ := os.UserHomeDir()
	root := filepath.Join(home, ".local", "share", "mycelium")
	return []string{filepath.Join(root, "worker", "config.json"), filepath.Join(root, "queue", "config.json")}
}

// ReadInstalled reads an installed configuration; "" tries DefaultConfigs.
func ReadInstalled(path string) (Installed, error) {
	paths := []string{path}
	if path == "" {
		paths = DefaultConfigs()
	}
	var last error
	for _, p := range paths {
		var cfg Installed
		data, err := os.ReadFile(p)
		if err == nil {
			err = json.Unmarshal(data, &cfg)
		}
		if err == nil {
			return cfg, nil
		}
		last = err
	}
	if path == "" && errors.Is(last, os.ErrNotExist) {
		return Installed{}, errors.New("no queue configured: set --queue or MYCE_QUEUE, or install this machine")
	}
	return Installed{}, last
}

func ReadJoining(path string) (Joining, error) {
	var j Joining
	data, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(data, &j)
	}
	if err != nil {
		return j, fmt.Errorf("joining file: %w", err)
	}
	return j, nil
}

// Fingerprint is the pin of a TLS identity: base64 SHA-256 of its public key
// (curl's --pinnedpubkey sha256// form).
func Fingerprint(spki []byte) string {
	sum := sha256.Sum256(spki)
	return base64.StdEncoding.EncodeToString(sum[:])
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
			cert, err := x509.ParseCertificate(raw[0])
			if err != nil || Fingerprint(cert.RawSubjectPublicKeyInfo) != pin {
				return ErrIdentity
			}
			return nil
		},
	}
	return t
}

// ErrIdentity: the TLS endpoint is not the pinned queue. Never retried.
var ErrIdentity = errors.New("tls identity: the queue's certificate does not match the pinned fingerprint")

// Queue is the base address; Redact hides the token in text.
func (c *Client) Queue() string { return c.base.String() }

func (c *Client) Redact(s string) string {
	if c.token == "" {
		return s
	}
	return strings.ReplaceAll(s, c.token, "[redacted]")
}

// request is one logical call. Replay marks calls that are safe to resend
// after a lost reply: reads, keyed submissions and idempotent cancels. Hold
// is how long the queue holds the reply on purpose (a long-poll).
type request struct {
	method, path string
	body         []byte
	header       http.Header
	replay       bool
	hold         time.Duration
}

// Call sends one JSON request and decodes the reply into out: an io.Writer
// receives the raw body, *[]byte gets it, anything else is JSON-decoded.
func (c *Client) Call(ctx context.Context, method, path string, in, out any) error {
	r := request{method: method, path: path, replay: method == http.MethodGet}
	if in != nil {
		var err error
		if r.body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	return c.do(ctx, r, out)
}

func (c *Client) do(ctx context.Context, r request, out any) error {
	return c.exchange(ctx, r, func(resp *http.Response) error {
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		switch out := out.(type) {
		case nil:
		case io.Writer:
			_, err = out.Write(data)
		case *[]byte:
			*out = data
		default:
			if err = json.Unmarshal(data, out); err != nil {
				err = fmt.Errorf("%s %s: reply not understood: %w", r.method, r.path, err)
			}
		}
		return err
	})
}

// exchange runs one call under the stall rule and hands read a 2xx response
// while the call is still watched. Replayable calls are resent after a lost
// reply, and any call after a 429 or 503 (honouring Retry-After).
func (c *Client) exchange(ctx context.Context, r request, read func(*http.Response) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if r.path != "/api/ping" {
		go func() {
			if err := c.watch(ctx, r); err != nil {
				cancel(err)
			}
		}()
	}
	stalled := func(err error) error {
		var stall *StalledError
		if errors.As(context.Cause(ctx), &stall) {
			return stall.api(r)
		}
		return err
	}
	for {
		resp, err := c.attempt(ctx, r)
		if err == nil {
			defer resp.Body.Close()
			return stalled(read(resp))
		}
		var api *contract.APIError
		retry := r.replay && !errors.As(err, &api) && !errors.Is(err, ErrIdentity) && ctx.Err() == nil
		pause := c.period
		if errors.As(err, &api) && (api.Status == 429 || api.Status == 503) {
			retry, pause = true, max(api.RetryAfter, c.period)
		}
		if !retry {
			return stalled(err)
		}
		select {
		case <-ctx.Done():
			return stalled(err)
		case <-time.After(pause):
		}
	}
}

func (c *Client) attempt(ctx context.Context, r request) (*http.Response, error) {
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, c.base.String()+r.path, body)
	if err != nil {
		return nil, err
	}
	maps.Copy(req.Header, r.header)
	if r.body != nil && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if strings.HasPrefix(r.path, "/api/workers/") {
		req.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err // transport errors never carry the Authorization header
	}
	if resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	return nil, decodeError(resp)
}

func decodeError(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	e := &contract.APIError{Status: resp.StatusCode}
	if json.Unmarshal(data, e) != nil || e.Code == "" {
		e.Code, e.Message = "request_failed", fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode == http.StatusGone && e.Code == "request_failed" {
		e.Code = contract.CodeResultExpired
	}
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s >= 0 {
		e.RetryAfter = time.Duration(s) * time.Second
	}
	return e
}

// StalledError is the queue_stalled finding: the queue made no progress for
// a whole window while this call waited. The request may still complete.
type StalledError struct {
	Waited, Window time.Duration
	Unanswered     bool // the queue gave no progress answer at all
}

func (e *StalledError) Error() string { return "queue stalled" }

func (e *StalledError) api(r request) error {
	cause := "the queue committed nothing while callers waited"
	if e.Unanswered {
		cause = "the queue did not answer progress checks"
	}
	return &contract.APIError{Code: contract.CodeQueueStalled, Message: fmt.Sprintf(
		"%s %s waited %s; %s for %s; the request may still complete. Check the queue with `myce status`; reads and keyed submissions are safe to repeat",
		r.method, r.path, e.Waited.Round(time.Millisecond), cause, e.Window.Round(time.Millisecond))}
}

// watch is the stall rule. It returns nil when ctx ends and a StalledError
// once the queue's committed counters stayed still, with callers waiting,
// for four of its own measured request periods (never under four transport
// recovery periods). An unanswered ping is no progress. A long-poll is
// watched only after the queue's own hold would have ended.
func (c *Client) watch(ctx context.Context, r request) error {
	started := time.Now()
	progressAt, window, wait := started, 4*c.period, c.period+r.hold
	var last map[string]float64
	unanswered := false
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		probe, cancel := context.WithTimeout(ctx, window)
		sent := time.Now()
		var ping struct {
			Progress map[string]float64 `json:"queue_progress"`
		}
		err := c.do(probe, request{method: http.MethodGet, path: "/api/ping"}, &ping)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		now := time.Now()
		if unanswered = err != nil; err == nil {
			rtt := now.Sub(sent)
			window = max(4*c.period, 4*(time.Duration(ping.Progress["p99_ms"]*float64(time.Millisecond))+rtt))
			if last == nil || advanced(last, ping.Progress) || ping.Progress["waiting"] == 0 {
				progressAt = now
			}
			last = ping.Progress
		}
		quiet := now.Sub(progressAt)
		if quiet >= window {
			return &StalledError{Waited: now.Sub(started), Window: window, Unanswered: unanswered}
		}
		wait = max(c.period, min(window/4, window-quiet))
	}
}

// advanced reports whether any committed counter moved. Waiting callers and
// the latency percentile describe load, not progress.
func advanced(before, after map[string]float64) bool {
	for k, v := range after {
		if k != "waiting" && k != "p99_ms" && before[k] != v {
			return true
		}
	}
	return false
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
