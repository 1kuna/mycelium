// Package client is the Go HTTP client for the queue: every consumer route,
// the worker protocol (contract.WorkerAPI) and verified file transfer
// (contract.Transfer). Healthy calls have no fixed timeout. Wait uses the
// caller's deadline for recovery. Other replay-safe calls use a bounded window.
package client

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// Config names the queue and its credential. Empty fields are filled from
// the joining file, then from the installed configuration (see Resolve).
type Config struct {
	Queue, Token, JoiningFile string
	HTTP                      *http.Client
	// RetryOutput receives queue restart notices. It defaults to os.Stderr.
	RetryOutput io.Writer
	// SlowedOutput is told when myce quiet slows an upload. It defaults to
	// RetryOutput.
	SlowedOutput io.Writer
}

// Joining is the private joining file (mode 0600) in r6.77's format, so the
// files consumers and the Python client already hold keep working: the
// queue's HTTPS address, the pin of its TLS certificate and the fleet token.
type Joining struct {
	Version     int    `json:"version"`
	Fingerprint string `json:"fingerprint"` // hex SHA-256 of the queue's certificate (DER)
	Token       string `json:"token"`
	Address     string `json:"address,omitempty"`

	Others []string `json:"others,omitempty"` // every address the queue may run at (seats.go)
}

// Client talks to one queue. It is safe for concurrent use.
type Client struct {
	base         *url.URL
	token        string
	pin          string
	hc           *http.Client
	retryOutput  io.Writer
	slowedOutput io.Writer
	retryMu      sync.Mutex
	period       time.Duration // transport recovery period (RFC 6298's one second)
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

// savedAddress reaches the queue where the joining file says it is now: when
// the queue's address changes, this machine's worker finds it and saves that,
// and a command already waiting goes on.
func savedAddress(queue, file, pin string) http.RoundTripper {
	t := contract.PinnedTransport(pin)
	ToSeats(t, func(addr string) []string {
		if j, err := ReadJoining(file); err == nil && "https://"+addr == queue {
			return j.Seats()
		}
		return nil
	}, nil)
	return NoteSeats(file, t)
}

func joining(c *Config) (pin string, err error) {
	if c.JoiningFile == "" {
		return "", nil
	}
	j, err := ReadJoining(c.JoiningFile)
	c.Queue, c.Token = cmp.Or(c.Queue, j.Address), cmp.Or(c.Token, j.Token)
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
		if pin != "" && c.JoiningFile != "" {
			hc.Transport = savedAddress(c.Queue, c.JoiningFile, pin)
		} else if pin != "" {
			hc.Transport = contract.PinnedTransport(pin)
		}
	}
	if c.RetryOutput == nil {
		c.RetryOutput = os.Stderr
	}
	if c.SlowedOutput == nil {
		c.SlowedOutput = c.RetryOutput
	}
	return &Client{base: u, token: c.Token, pin: pin, hc: hc, retryOutput: c.RetryOutput, slowedOutput: c.SlowedOutput, period: time.Second}, nil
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
			// Keep the installed address and its pin together. An
			// invitation may be the only copy of the queue address.
			if c.Queue == "" && c.JoiningFile == "" && cfg.JoiningFile != "" {
				c.Queue, c.JoiningFile = cfg.Queue, cfg.JoiningFile
				return New(c)
			}
			token, installedPin, err := Authority(cfg)
			if c.Token == "" {
				if err != nil {
					return nil, fmt.Errorf("installed authority unreadable: %w", err)
				}
				c.Token = token
			}
			if c.Queue == "" {
				c.Queue, pin = cfg.Queue, cmp.Or(pin, installedPin)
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
func ReadInstalled(path string) (contract.NodeConfig, error) {
	paths := []string{path}
	if path == "" {
		paths = DefaultConfigs()
	}
	var last error
	for _, p := range paths {
		var cfg contract.NodeConfig
		data, err := os.ReadFile(p)
		if err == nil {
			err = json.Unmarshal(data, &cfg)
			if err != nil {
				err = fmt.Errorf("read config %s: %w", p, err)
			}
		}
		if err == nil {
			// A setting this release doesn't know may be a misspelled limit
			// on what is rebuilt, so then nothing is.
			strict := json.NewDecoder(bytes.NewReader(data))
			strict.DisallowUnknownFields()
			if e := strict.Decode(new(contract.NodeConfig)); e != nil {
				cfg.Unknown, cfg.RebuildFor = strings.TrimPrefix(e.Error(), "json: unknown field "), []string{}
			}
			return cfg, nil
		}
		if last == nil || errors.Is(last, os.ErrNotExist) {
			last = err
		}
	}
	if path == "" && errors.Is(last, os.ErrNotExist) {
		return contract.NodeConfig{}, errors.New("no queue configured: set --queue or MYCE_QUEUE, or install this machine")
	}
	return contract.NodeConfig{}, last
}

// Authority reads an installation's fleet token, and its pin when the
// installation joined through the pinned endpoint: from the joining file
// when it names one, else from its credentials file.
func Authority(cfg contract.NodeConfig) (token, pin string, err error) {
	if cfg.JoiningFile != "" {
		j, err := ReadJoining(cfg.JoiningFile)
		return j.Token, j.Fingerprint, err
	}
	if cfg.Credentials == "" {
		return "", "", errors.New("the installation names no credentials or joining file")
	}
	env, err := ReadCredentials(cfg.Credentials)
	if err == nil && env[contract.EnvToken] == "" {
		err = errors.New("credentials: no " + contract.EnvToken)
	}
	return env[contract.EnvToken], "", err
}

// ReadJoining reads and checks a joining file.
func ReadJoining(path string) (Joining, error) {
	var j Joining
	data, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(data, &j)
	}
	if err != nil {
		return j, fmt.Errorf("joining file: %w", err)
	}
	if pin, err := hex.DecodeString(j.Fingerprint); j.Version != 1 || err != nil || len(pin) != sha256.Size || j.Token == "" {
		return j, errors.New("joining file: needs version 1, a hex SHA-256 fingerprint and a token")
	}
	return j, nil
}

// ReadCredentials reads KEY="value" lines: r6.77's credentials file and
// the operator's fleet environment file. Values never reach an error.
func ReadCredentials(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("credentials: %w", err)
	}
	env := map[string]string{}
	for n, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		if !ok {
			return nil, fmt.Errorf("credentials: line %d is not KEY=value", n+1)
		}
		v = strings.TrimSpace(v)
		if u, err := strconv.Unquote(v); err == nil {
			v = u
		} else if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
			v = v[1 : len(v)-1]
		}
		env[strings.TrimSpace(k)] = v
	}
	return env, nil
}

// CredentialsText is a credentials file's content.
func CredentialsText(token, queue string) []byte {
	return []byte(contract.EnvToken + "=" + strconv.Quote(token) + "\n" + contract.EnvQueue + "=" + strconv.Quote(queue) + "\n")
}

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
	method, path  string
	body          []byte
	header        http.Header
	replay        bool
	singleAttempt bool
	wrote         *atomic.Bool // optional record of the current attempt's completed HTTP write
	hold          time.Duration
	download      *downloadProgress
}

func (r request) isWait() bool {
	route := r.method + " " + r.path
	return route == contract.RouteWait || route == contract.RouteCheckinHint
}

// RawResponse receives an undecoded body and its headers.
type RawResponse struct {
	Body   []byte
	Header http.Header
}

// Call sends one JSON request. An io.Writer or *[]byte receives the raw
// body, *RawResponse also receives headers, and other outputs are decoded.
func (c *Client) Call(ctx context.Context, method, path string, in, out any) error {
	r := request{method: method, path: path, replay: method == http.MethodGet || method == http.MethodHead}
	if in != nil {
		var err error
		if r.body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	return c.do(ctx, r, out)
}

func (c *Client) do(ctx context.Context, r request, out any) error {
	var data []byte
	if err := c.exchange(ctx, r, func(resp *http.Response) error {
		var err error
		data, err = io.ReadAll(resp.Body)
		if raw, ok := out.(*RawResponse); ok && err == nil {
			raw.Body, raw.Header = data, resp.Header.Clone()
		}
		return err
	}); err != nil {
		return err
	}
	switch out := out.(type) {
	case nil, *RawResponse:
	case io.Writer:
		_, err := out.Write(data)
		return err
	case *[]byte:
		*out = data
	default:
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("%s %s: reply not understood: %w", r.method, r.path, err)
		}
	}
	return nil
}

// exchange gives each attempt its own progress watch. Only replay-safe
// requests are resent after an ambiguous failure. A 429 is a refusal and
// can be retried even for writes, and so can one that waits for file copies.
func (c *Client) exchange(ctx context.Context, r request, read func(*http.Response) error) error {
	delay := c.period
	reported := false
	for {
		err := c.watchedAttempt(ctx, r, read)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var api *contract.APIError
		var retryAfter time.Duration
		if errors.As(err, &api) {
			retryAfter = api.RetryAfter
		}
		rateLimited := api != nil && (api.Status == http.StatusTooManyRequests || api.Code == contract.CodeFileCopyPending)
		if r.singleAttempt {
			return err
		}
		if !rateLimited && (!r.replay || !r.queueUnavailable(err)) {
			return err
		}
		if !rateLimited && !reported {
			reported = true
			notice := "myce: queue stalled or unreachable, still waiting for job status"
			if !r.isWait() {
				notice = "myce: queue appears to be restarting; retrying"
			}
			c.say(notice)
		}
		pause := max(delay, retryAfter)
		if rateLimited {
			pause = max(c.period, retryAfter)
		} else {
			delay = min(10*time.Second, 2*delay)
		}
		// Wait clients can lose their polls together. Spread the next round
		// over one recovery period without retrying before Retry-After.
		if r.method+" "+r.path == contract.RouteWait && c.period > 0 {
			pause += min(rand.N(c.period), time.Duration(math.MaxInt64)-pause)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

func (c *Client) say(notice string)       { c.tell(c.retryOutput, notice) }
func (c *Client) saySlowed(notice string) { c.tell(c.slowedOutput, notice) }

func (c *Client) tell(w io.Writer, notice string) {
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	fmt.Fprintln(w, notice)
}

func (r request) queueUnavailable(err error) bool {
	var api *contract.APIError
	if errors.As(err, &api) {
		if r.isWait() && api.Code == contract.CodeQueueStalled {
			return true
		}
		switch api.Status {
		case http.StatusRequestTimeout:
			return r.isWait()
		case http.StatusBadGateway, http.StatusGatewayTimeout:
			return true
		case http.StatusServiceUnavailable:
			// Custody requires check-in, and a missing input requires upload.
			return r.isWait() || api.Code != contract.CodeCustodyPending && api.Code != contract.CodeFileStoreBusy
		}
		return false
	}
	var netErr net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		transientSocketError(err) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}

func (c *Client) watchedAttempt(ctx context.Context, r request, read func(*http.Response) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	if r.path == "/api/ping" {
		defer cancel(nil)
	} else {
		done := make(chan struct{})
		defer func() {
			cancel(nil)
			<-done
		}()
		go func() {
			defer close(done)
			if err := c.watch(ctx, r); err != nil {
				cancel(err)
			}
		}()
	}
	resp, err := c.attempt(ctx, r)
	if err == nil {
		err = read(resp)
		resp.Body.Close()
	}
	var stall *StalledError
	if err != nil && errors.As(context.Cause(ctx), &stall) {
		// A failed wait probe can carry a permanent error (e.g. auth).
		// Only a genuine lack of progress is a retryable stall.
		if r.replay && stall.cause != nil && (r.isWait() || r.queueUnavailable(stall.cause)) {
			return stall.cause
		}
		return stall.api(r)
	}
	return err
}

func (c *Client) attempt(ctx context.Context, r request) (*http.Response, error) {
	if r.wrote != nil {
		r.wrote.Store(false)
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				if info.Err == nil {
					r.wrote.Store(true)
				}
			},
		})
	}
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
	cause          error
}

func (e *StalledError) Error() string { return "queue stalled" }

func (e *StalledError) api(r request) error {
	cause := "the queue committed nothing while callers waited"
	if e.Unanswered {
		cause = "the queue did not answer progress checks"
	}
	if r.method+" "+r.path == contract.RouteCheckin {
		return &contract.APIError{Code: contract.CodeQueueStalled, Message: fmt.Sprintf(
			"check-in has no reply after %s (measured reply allowance %s); the request may still complete",
			e.Waited.Round(time.Millisecond), e.Window.Round(time.Millisecond))}
	}
	return &contract.APIError{Code: contract.CodeQueueStalled, Message: fmt.Sprintf(
		"%s %s waited %s; %s for %s; the request may still complete. Check the queue with `myce status`; reads and keyed submissions are safe to repeat",
		r.method, r.path, e.Waited.Round(time.Millisecond), cause, e.Window.Round(time.Millisecond))}
}

// watch is the stall rule. It returns nil when ctx ends and a StalledError
// once the queue's committed counters stayed still, with callers waiting,
// for four of its own measured request periods (never under four transport
// recovery periods). A check-in instead uses the measured reply allowance
// from the start of the exchange. A long-poll is watched only after its hold.
// While the queue answers others but not this call, it says so, less and less
// often: the call may be far back in a long line, or its reply lost.
func (c *Client) watch(ctx context.Context, r request) error {
	started := time.Now()
	progressAt, window, wait := started, 4*c.period, c.period+r.hold
	checkin := r.method+" "+r.path == contract.RouteCheckin
	var said time.Duration
	var last *contract.QueueProgress
	var received int64
	var downloadAt, lastDownloadNotice time.Time
	var downloadPaused bool
	noteDownload := func(now time.Time) bool {
		if r.download == nil {
			return false
		}
		n := r.download.bytes.Load()
		if n <= received {
			return false
		}
		downloadAt, progressAt, received, wait = now, now, n, c.period
		if downloadPaused || now.Sub(lastDownloadNotice) >= 5*time.Second {
			c.say("myce: downloading: " + r.download.amount(n))
			lastDownloadNotice = now
		}
		downloadPaused = false
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		if noteDownload(time.Now()) {
			continue
		}
		probe, cancel := context.WithTimeout(ctx, window)
		sent := time.Now()
		var ping struct {
			Progress contract.QueueProgress `json:"queue_progress"`
		}
		err := c.do(probe, request{method: http.MethodGet, path: "/api/ping"}, &ping)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		now := time.Now()
		// The response can advance while the independent queue probe waits.
		if noteDownload(now) {
			continue
		}
		if err == nil {
			rtt := now.Sub(sent)
			p := ping.Progress
			window = max(4*c.period, 4*(time.Duration(p.P99MS*float64(time.Millisecond))+rtt))
			// Global activity cannot attest to this worker's check-in.
			// Use measured latency, then hand control back to the worker
			// so it can log and reconcile or retry its durable round.
			if !checkin && (last == nil || p.Releases != last.Releases || p.Waiting == 0) {
				progressAt = now
			}
			last = &p
		}
		if waited := now.Sub(started) - r.hold; received == 0 && progressAt.Equal(now) && waited >= max(window, 2*said) && !strings.HasPrefix(r.path, "/api/workers/") {
			said = waited
			c.say(fmt.Sprintf("myce: no answer after %s, still waiting. The queue itself is working", waited.Round(time.Second)))
		}
		if idle := now.Sub(downloadAt); received > 0 && idle >= window && !downloadPaused {
			c.say(fmt.Sprintf("myce: download stalled at %s (no new data for %s)", r.download.amount(received), idle.Round(time.Second)))
			downloadPaused = true
		}
		quiet := now.Sub(progressAt)
		if quiet >= window {
			return &StalledError{Waited: now.Sub(started), Window: window, Unanswered: err != nil, cause: err}
		}
		wait = max(c.period, min(window/4, window-quiet))
	}
}
