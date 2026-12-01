package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const startGateProtocol = "host-launch-v3"

// publicErrorCode reports whether a typed HTTPError code reaches callers with
// its server-written reason. Every HTTPError the queue builds carries its own
// public message, so any well-formed code passes; untyped internal errors have
// no HTTPError code and stay request_failed (#593).
func publicErrorCode(code string) bool {
	if code == "" || code == "request_failed" || len(code) > 64 {
		return false
	}
	for _, r := range code {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}

// knownServerRefusal reports whether a 5xx code is a queue-authored refusal
// with a fixed public reason (queue_stopping, file_store_unavailable, release
// unavailability). Any other 5xx is an internal failure whose message may
// carry private causes, so it stays request_failed (#593 follow-up).
func knownServerRefusal(code string) bool {
	return code == "request_capacity_unavailable" || code == "projection_capacity_exceeded" || rejectionMessages[code] != "" || fileStoreRefusalCode(code)
}

// No installation-specific dial/handshake/request deadline. The operating
// system handles transport liveness; the caller owns the operation deadline.
var clientTransport = &http.Transport{Proxy: http.ProxyFromEnvironment}

type Client struct {
	// SharedQueueProof requires durable acceptance of worker control decisions
	// through the worker's local member.
	SharedQueueProof bool
	// sharedWire lets a worker follow a cutover or rollback without a
	// restart: a shared member advertises its control protocol on refusal,
	// and only a single queue answers worker control without a turn.
	sharedWire       *atomic.Bool
	publication      *publicationProgress
	publicationWire  *atomic.Bool
	inventoryWire    *atomic.Bool
	stagingWire      *atomic.Bool
	launchTimingWire *atomic.Bool
	faultWire        *atomic.Bool
	stopTimelineWire *atomic.Bool
	hostRAMGateWire  *atomic.Bool
	memoryShadowWire *atomic.Bool
	memoryStopWire   *atomic.Bool
	measuredLinuxRAM *atomic.Bool
	URL              string
	Token            string
	endpoints        *queueEndpoints
	joining          *joiningEndpoints
	HTTP             *http.Client // Its Timeout bounds API calls; file transfers use progress budgets.
	// Tests shorten the file transfer budgets; zero uses the defaults.
	transferIdle   time.Duration
	uploadTiming   *uploadTiming
	Clock          Clock // Optional observation clock.
	Pause          func(context.Context, time.Duration) error
	Jitter         func() float64
	singleAttempt  bool
	watch          bool // see WithProgressWatch
	devWorkerTrace *DevWorkerTrace
}

func (c Client) Call(ctx context.Context, method, path string, in, out any) error {
	if c.devWorkerTrace != nil {
		var done func()
		ctx, done = c.devWorkerTrace.begin(ctx, path, in)
		defer done()
	}
	done := c.publication.request(c.clock(), method, path)
	defer done()
	ctx, cancel := c.apiContext(ctx)
	defer cancel()
	clock := c.clock()
	pace := ClientPace{}
	var last error
	for {
		started := clock.Now()
		prepared, stagingFields := stagingWireInput(in, c.stagingWire != nil && c.stagingWire.Load())
		prepared, launchFields := launchTimingWireInput(prepared, c.launchTimingWire != nil && c.launchTimingWire.Load())
		prepared, ramFields := hostRAMGateWireInput(prepared, c.hostRAMGateWire != nil && c.hostRAMGateWire.Load())
		wireIn, faultFields := faultWireInput(prepared, c.faultWire != nil && c.faultWire.Load())
		wireIn, stopFields := stopTimelineWireInput(wireIn, c.stopTimelineWire != nil && c.stopTimelineWire.Load())
		err := c.callWatched(ctx, method, path, wireIn, out)
		if stopFields && requestDecodeRefused(err) && !c.stopTimelineWire.Load() {
			wireIn, _ = stopTimelineWireInput(wireIn, false)
			err = c.callWatched(ctx, method, path, wireIn, out)
		}
		if (faultFields || stagingFields || launchFields || ramFields) && requestDecodeRefused(err) {
			// A staging-capable predecessor can reject launch timings alone.
			launchDowngrade := launchFields && !c.launchTimingWire.Load()
			keepStaging := launchDowngrade && c.stagingWire != nil && c.stagingWire.Load()
			keepFaults := launchDowngrade && c.faultWire != nil && c.faultWire.Load()
			if c.faultWire != nil && !keepFaults {
				c.faultWire.Store(false)
			}
			if c.stagingWire != nil && !keepStaging {
				c.stagingWire.Store(false)
			}
			if c.launchTimingWire != nil {
				c.launchTimingWire.Store(false)
			}
			if c.hostRAMGateWire != nil {
				c.hostRAMGateWire.Store(false) // The newest fields go with any refusal.
			}
			legacy, _ := hostRAMGateWireInput(wireIn, false)
			legacy, _ = faultWireInput(legacy, keepFaults)
			legacy, _ = stagingWireInput(legacy, keepStaging)
			legacy, _ = launchTimingWireInput(legacy, false)
			err = c.callWatched(ctx, method, path, legacy, out)
		}
		if err == nil {
			c.publication.failed(nil) // A complete, acknowledged request clears history.
			if release, ok := in.(Result); c.publication != nil && method == http.MethodPost && path == "/api/workers/complete" && ok && release.ReleaseOnly && !release.ReleasePending {
				// Before its first upload, this attempt has already measured a
				// durable acknowledgement through the same queue writer.
				c.publication.timing.completed(durableAckRoute, clock.Now().Sub(started), 0, 0, 0, false, clock.Now())
			}
		}
		var api *HTTPError
		safe := method == "GET" || method == "HEAD" || method == "POST" && replaySafePost[path]
		var transport *url.Error
		var stalled *QueueStalledError
		_, streaming := out.(io.Writer)
		// Never replay a response whose bytes have already reached a caller.
		broken := !streaming && !errors.As(err, &stalled) && !IsTLSIdentityError(err) && (errors.As(err, &transport) || errors.Is(err, io.ErrUnexpectedEOF))
		overload := errors.As(err, &api) && api.Code != scopedCoordinatorRequiredCode && (api.Status == 429 || api.Status == 503)
		if c.singleAttempt || !safe || (!broken && !overload) {
			if last != nil && ctx.Err() != nil {
				return &clientRetryStopped{last, ctx.Err()}
			}
			return err
		}
		last = err
		pace.Observe(clock.Now().Sub(started), false)
		if stopped := c.pause(ctx, pace.Delay(clock.Now(), time.Time{}, err, c.Jitter)); stopped != nil {
			return &clientRetryStopped{err, stopped}
		}
	}
}

func requestDecodeRefused(err error) bool {
	var rejected *HTTPError
	return errors.As(err, &rejected) && rejected.Status == http.StatusBadRequest && rejected.Code == "request_invalid"
}

// These POSTs change nothing, or replay identically (an extension registration
// is keyed by its digest), so overload refusals retry under Retry-After.
var replaySafePost = map[string]bool{"/api/resolve": true, "/api/files/preflight": true, "/api/extensions": true}

func (c Client) callOnce(ctx context.Context, method, path string, in, out any) error {
	return c.queueRequestClient().callOnceShared(ctx, method, path, in, out, "")
}

const workerAwakeHeader = "X-Myce-Worker-Awake"

func (c Client) callOnceShared(ctx context.Context, method, path string, in, out any, handover string) error {
	checkin, workerCheckin := in.(Checkin)
	workerCheckin = workerCheckin && path == "/api/workers/checkin"
	var payloadDiskUnit uint64
	var awake *bool
	if workerCheckin {
		// The queue's status fields are not part of the strict check-in body.
		checkin.Machine.EphemeralRefusal = ""
		awake, checkin.Machine.AwakeAssertion = checkin.Machine.AwakeAssertion, nil
		checkin, payloadDiskUnit = payloadDiskCheckinWire(checkin)
		in = checkin
	}
	// Optional completion evidence travels beside the strict Result body,
	// so earlier queues can still accept the exact completion and cleanup.
	bodyInput := in
	cpuFinalWindow := false
	var diskPressure []byte
	if path == "/api/workers/complete" {
		var result Result
		switch v := in.(type) {
		case Result:
			result = v
		case *Result:
			if v != nil {
				result = *v
			}
		}
		if result.PayloadDiskPressure != nil {
			diskPressure, _ = json.Marshal(result.PayloadDiskPressure)
			result.PayloadDiskPressure = nil
			bodyInput = result
		}
		if result.Resources != nil && result.Resources.CPUFinalWindow {
			resources := *result.Resources
			resources.CPUFinalWindow = false
			result.Resources = &resources
			bodyInput, cpuFinalWindow = result, true
		}
	}
	var body io.Reader
	if bodyInput != nil {
		data, err := json.Marshal(bodyInput)
		if err != nil {
			return err
		}
		body = strings.NewReader(string(data))
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, body)
	if err != nil {
		return err
	}
	if evidence, ok := ctx.Value(stalledRequestKey{}).(stalledRequest); ok {
		req.Header.Set(logRequestIDHeader, evidence.RequestID)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if c.devWorkerTrace != nil {
		if request, ok := ctx.Value(devWorkerRequestKey{}).(devWorkerRequest); ok {
			req.Header.Set(devWorkerTraceHeader, strconv.FormatUint(request.id, 10))
		}
	}
	fileStoreSubmissionHeaders(ctx, req)
	if path == completionSubmitPath {
		req.Header.Set(completionTargetHeader, CompletionTarget(ctx))
	}
	if wait, ok := in.(WaitRequest); ok && wait.Collect {
		req.Header.Set(completionCollectHeader, "1")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "myce/"+BuildVersion)
	if path == "/api/workers/complete" {
		if cpuFinalWindow {
			req.Header.Set(cpuFinalWindowHeader, "1")
		}
		if len(diskPressure) > 0 {
			req.Header.Set(payloadDiskPressureHeader, string(diskPressure))
		}
		if value := c.publication.timingHeader(); value != "" {
			req.Header.Set(publicationTimingsHeader, value)
		}
	}
	if workerCheckin {
		if epoch := checkin.powerEpoch; epoch.Incarnation != 0 {
			req.Header.Set(workerPowerEpochHeader, fmt.Sprintf("%d.%d", epoch.Incarnation, epoch.Transition))
		}
		if awake != nil {
			value := "released"
			if *awake {
				value = "held"
			}
			req.Header.Set(workerAwakeHeader, value)
		}
		if payloadDiskUnit > 0 {
			req.Header.Set(payloadDiskAllocationHeader, strconv.FormatUint(payloadDiskUnit, 10))
		}
		if checkin.Machine.MemoryShadow != nil && c.memoryStopWire != nil && c.memoryStopWire.Load() {
			req.Header.Set(memoryStopHeader, memoryStopProtocol)
			if at := checkin.Machine.MemoryShadow.sampledAt; !at.IsZero() && c.Clock != nil {
				req.Header.Set(memoryStopSampleAgeHeader, c.Clock.Now().Sub(at).String())
			}
		}
		if checkin.period > 0 {
			req.Header.Set(checkinPeriodHeader, checkin.period.String())
		}
		if issue := safeFleetProofIssue(checkin.fleetProofIssue); issue != "" {
			req.Header.Set(fleetProofIssueHeader, string(issue))
		}
		if refusal := safeEphemeralRefusal(checkin.ephemeralRefusal); refusal != "" {
			req.Header.Set(ephemeralRefusalHeader, string(refusal))
		}
	}
	if workerProtocolEndpoint(path) {
		req.Header.Set("X-Myce-Start-Gate", startGateProtocol)
	}
	control, effect := sharedWorkerControl(path)
	shared := c.SharedQueueProof || c.sharedWire != nil && c.sharedWire.Load()
	proposal, mutation := shared && control, shared && effect
	confirm := shared && method == http.MethodPost && path == sharedTurnPath
	if proposal || mutation || confirm {
		req.Header.Set(sharedVerifyHeader, sharedControlProtocol)
	}
	if handover != "" {
		req.Header.Set(sharedTurnHeader, handover)
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Transport: clientTransport}
	}
	spec, submit := in.(Spec)
	replaySafe := method == http.MethodGet || method == http.MethodHead ||
		method == http.MethodPost && (replaySafePost[path] || path == "/api/wait" || (path == "/api/jobs" || path == completionSubmitPath) && submit && spec.SubmissionKey != "")
	res, err := c.doQueueRequest(hc, req, replaySafe)
	if c.devWorkerTrace != nil {
		if err != nil {
			devWorkerStage(ctx, "transport failed")
		} else {
			devWorkerStage(ctx, "response status "+strconv.Itoa(res.StatusCode))
		}
	}
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if c.sharedWire != nil && !c.SharedQueueProof && (control || effect) {
		if !shared && res.StatusCode == http.StatusUpgradeRequired && res.Header.Get(sharedVerifyHeader) == sharedControlProtocol {
			// The endpoint is now a shared member. Repeat under its protocol.
			c.sharedWire.Store(true)
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
			return c.callOnceShared(ctx, method, path, in, out, "")
		}
		if shared && res.StatusCode < 300 && res.Header.Get(sharedTurnHeader) == "" {
			// A member always names its turn here; this reply is a single
			// queue's own decision, so take it as one.
			c.sharedWire.Store(false)
			proposal, mutation = false, false
		}
	}
	advertisesWorkerProtocol := workerProtocolEndpoint(path) && !(mutation && handover == "")
	if c.stagingWire != nil && advertisesWorkerProtocol {
		c.stagingWire.Store(res.Header.Get(stagingPhasesHeader) == stagingPhasesProtocol)
	}
	if c.launchTimingWire != nil && advertisesWorkerProtocol {
		c.launchTimingWire.Store(res.Header.Get(launchTimingsHeader) == launchTimingsWire)
	}
	if c.faultWire != nil && advertisesWorkerProtocol {
		c.faultWire.Store(res.Header.Get(faultEvidenceHeader) == faultEvidenceProtocol)
	}
	if c.stopTimelineWire != nil && advertisesWorkerProtocol {
		c.stopTimelineWire.Store(res.Header.Get(stopTimelineHeader) == stopTimelineProtocol)
	}
	if c.memoryShadowWire != nil && advertisesWorkerProtocol {
		c.memoryShadowWire.Store(res.Header.Get(memoryShadowHeader) == memoryShadowProtocol)
	}
	if c.memoryStopWire != nil && advertisesWorkerProtocol {
		c.memoryStopWire.Store(res.Header.Get(memoryStopHeader) == memoryStopProtocol)
	}
	if c.measuredLinuxRAM != nil && advertisesWorkerProtocol {
		c.measuredLinuxRAM.Store(res.Header.Get(measuredLinuxRAMHeader) == measuredLinuxRAMCapability)
	}
	if c.hostRAMGateWire != nil && workerProtocolEndpoint(path) {
		c.hostRAMGateWire.Store(res.Header.Get(hostRAMGateHeader) == hostRAMGateProtocol)
	}
	if res.StatusCode >= 300 {
		e := &HTTPError{Status: res.StatusCode, RetryAfter: retryAfter(res.Header.Get("Retry-After"), c.clock().Now()), Message: "request failed"}
		if code := res.Header.Get("X-Myce-Error-Code"); code == scopedCoordinatorRequiredCode {
			e.Code, e.Message = code, rejectionMessages[code]
		}
		var body struct {
			Cause           *RuntimeCause   `json:"cause"`
			PathDiagnostic  *PathDiagnostic `json:"path_diagnostic"`
			Code            string          `json:"code"`
			Error           string          `json:"error"`
			CurrentRevision *uint64         `json:"current_revision"`
		}
		if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&body) == nil && (publicErrorCode(body.Code) || body.Code == "request_failed") {
			e.Code, e.Message = body.Code, body.Error
			e.Cause = safeRuntimeCause(body.Cause)
			e.PathDiagnostic = body.PathDiagnostic
			e.CurrentRevision = body.CurrentRevision
			// These endpoints return their own sanitized validation reasons.
			specificValidation := method == http.MethodPost && (path == "/api/jobs" || path == completionSubmitPath || path == "/api/resolve" ||
				body.Code == "file_release_invalid" && (path == "/api/files/release/plan" || path == "/api/files/release/apply" || path == "/api/files/release/claim"))
			if message := rejectionMessages[body.Code]; message != "" && body.Code != "extension_version_conflict" && body.Code != "policy_revision_conflict" && body.Code != "shared_input_cache_capacity" && !specificValidation {
				e.Message = message
			}
		}
		if res.StatusCode == http.StatusNotFound && body.Code == "" && path == completionSubmitPath {
			e.Code = "queue_upgrade_required"
			e.Message = "queue does not support completion webhooks; upgrade the queue first"
		}
		if res.StatusCode == http.StatusNotFound && body.Code == "" && method == http.MethodGet && strings.HasPrefix(path, "/api/jobs/") && !strings.Contains(strings.TrimPrefix(path, "/api/jobs/"), "/") {
			e.Code = "queue_upgrade_required"
			e.Message = "queue too old for this client; upgrade the queue first"
		}
		return e
	}
	turn := res.Header.Get(sharedTurnHeader)
	if confirm {
		if res.StatusCode != http.StatusNoContent || turn != handover {
			return queueStopping()
		}
		return nil
	}
	if proposal || mutation {
		if number, err := strconv.ParseUint(turn, 10, 63); err != nil || number == 0 {
			return queueStopping()
		}
	}
	if mutation {
		if handover == "" {
			if res.StatusCode != http.StatusNoContent {
				return queueStopping()
			}
			return c.callOnceShared(ctx, method, path, in, out, turn)
		}
		if turn != handover || res.StatusCode == http.StatusNoContent {
			return queueStopping()
		}
	}
	if proposal {
		if out == nil {
			// Discard-only callers do not act on a directive.
			_, err = io.Copy(io.Discard, res.Body)
			return err
		}
		dest := reflect.ValueOf(out)
		if dest.Kind() != reflect.Pointer || dest.IsNil() {
			return errors.New("shared queue control requires a response pointer")
		}
		next := reflect.New(dest.Elem().Type())
		if err := json.NewDecoder(res.Body).Decode(next.Interface()); err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, res.Body); err != nil {
			return err
		}
		// A delayed proposal cannot spend a newer turn. Expose it only
		// after a fresh read confirms the original turn in PostgreSQL.
		if err := c.callOnceShared(ctx, http.MethodPost, sharedTurnPath, nil, nil, turn); err != nil {
			return err
		}
		dest.Elem().Set(next.Elem())
		return nil
	}
	if out != nil {
		if stream, ok := out.(io.Writer); ok {
			return copyJSONDocument(stream, res.Body)
		}
		// Keep a truncated reply from contaminating a retry's destination.
		dest := reflect.ValueOf(out)
		if dest.Kind() == reflect.Pointer && !dest.IsNil() {
			next := reflect.New(dest.Elem().Type())
			if err := json.NewDecoder(res.Body).Decode(next.Interface()); err != nil {
				return err
			}
			dest.Elem().Set(next.Elem())
			return nil
		}
		return json.NewDecoder(res.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, res.Body)
	return err
}

// Forward a JSON document with bounded decoder scratch. Token validation makes
// a truncated successful HTTP body an error even after bytes reached stdout.
func copyJSONDocument(dst io.Writer, src io.Reader) error {
	decoder := json.NewDecoder(io.TeeReader(src, dst))
	first, err := decoder.Token()
	if err != nil {
		return err
	}
	if first != json.Delim('{') && first != json.Delim('[') {
		return errors.New("expected a JSON document")
	}
	depth := 1
	for depth > 0 {
		token, err := decoder.Token()
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		if delimiter, ok := token.(json.Delim); ok {
			switch delimiter {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("multiple JSON documents")
	}
	return nil
}

type HTTPError struct {
	Cause           *RuntimeCause
	RetryAfter      time.Duration // Server not-before delay, including HTTP-date form.
	PathDiagnostic  *PathDiagnostic
	CurrentRevision *uint64
	JobID           string // Requested or failed job identity, when applicable.
	Code            string
	Status          int
	Message         string
	observation     *observationRefusal
	reason          string // Server-side only: logged with the rejection, never sent.
}

func (e *HTTPError) Error() string {
	interval := ""
	if e.RetryAfter > 0 {
		interval = fmt.Sprintf("; retry after %s (Retry-After)", e.RetryAfter)
	}
	if e.Code == "job_failed" || e.Code == "job_cancelled" {
		return e.Code + ": " + e.Message
	}
	if e.Code != "" {
		return fmt.Sprintf("queue: HTTP %d: %s: %s", e.Status, e.Code, e.Message) + interval
	}
	return fmt.Sprintf("queue: HTTP %d: %s", e.Status, e.Message) + interval
}
func stale(err error) bool {
	var e *HTTPError
	return errors.As(err, &e) && e.Status == http.StatusConflict
}

// Checkpoint publication is a worker report too; GET event streams also bind
// to the current worker protocol. Authentication always runs before this gate.
func workerProtocolEndpoint(path string) bool {
	return strings.HasPrefix(path, "/api/workers/") || path == "/api/files/checkpoint" || path == "/api/files/checkpoint/status"
}
