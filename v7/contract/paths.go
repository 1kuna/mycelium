package contract

import (
	"strconv"
	"strings"
)

// JobsHolder is the subgroup of the process that keeps a jobs unit alive.
const JobsHolder = "holder"

// JobsUnit names the systemd unit that holds the jobs of the worker's unit.
func JobsUnit(worker string) string {
	return strings.TrimSuffix(worker, ".service") + "-jobs.service"
}

// HTTP routes. "Consumer" routes are the compatibility surface: same paths,
// methods, bodies and error codes as r6.77, because the Python client and
// consumer projects call them. Operator and worker routes are v7's own.
const (
	// Consumer.
	RoutePing         = "GET /api/ping"             // {"version":1,"fingerprint":..,"queue_progress":{..}}; liveness, no lock
	RouteSubmit       = "POST /api/jobs"            // Spec + submission_key -> Job
	RouteSubmitNotify = "POST /api/jobs/notify"     // same, with X-Myce-Completion-Target
	RouteReplicas     = "POST /api/jobs/replicas"   // all initial interactive grants or 409
	RouteSubmission   = "POST /api/submissions"     // lookup only, never creates a job
	RouteJob          = "GET /api/jobs/{id}"        // ?view=wait|status -> Job (spec.run emptied)
	RouteJobLedger    = "GET /api/jobs/{id}/ledger" // ?after=&high_water=&limit=
	RouteJobLogs      = "GET /api/jobs/{id}/logs"   // ?after=SEQ -> []Log
	RouteAttachNotify = "POST /api/jobs/{id}/notify"
	RoutePriority     = "POST /api/jobs/{id}/priority"
	RoutePause        = "POST /api/jobs/{id}/pause"  // PauseJobRequest -> Job
	RouteResume       = "POST /api/jobs/{id}/resume" // ResumeJobRequest -> Job
	RouteCancel       = "POST /api/jobs/{id}/cancel" // -> Cancellation
	RouteCancelKey    = "POST /api/jobs/cancel"      // {project, submission_key} -> Cancellation
	RouteWait         = "POST /api/wait"             // WaitRequest -> WaitReply
	RouteStatus       = "GET /api/status"            // CompactStatus; ?sections=..&jobs=..&detail=full
	RouteHealth       = "GET /api/health"
	RouteStatusPage   = "GET /{$}"               // web status page
	RouteWatch        = "GET /api/watch"         // what the page draws, from the newest plan
	RouteFeedback     = "POST /api/feedback"     // private storage-host inbox
	RouteIdleRelease  = "POST /api/idle-release" // advisory, no queue mutation
	RouteResolve      = "POST /api/resolve"      // read-only: which targets could run this
	RoutePortability  = "POST /api/portability"  // read-only portability advice
	RouteExtensionAdd = "POST /api/extensions"   // Extension -> ExtensionRegistration
	RouteExtensionGet = "GET /api/extensions/{digest}"
	RouteExtensions   = "GET /api/extensions" // -> []Extension, files left out
	RouteReceiver     = "PUT /api/notify/receivers/{project}/{name}"
	RouteUploads      = "/api/files/uploads/"                // tus 1.0: POST create, HEAD offset, PATCH append
	RouteBlob         = "GET /api/files/blobs/{hash}"        // also HEAD; ETag "\"sha256\"", Content-Length exact
	RouteBlobChunks   = "GET /api/files/blobs/{hash}/chunks" // its content-defined chunks after ?from=OFFSET, a stretch at a time: 32-byte SHA-256, 4-byte big-endian length
	RouteInputClaim   = "POST /api/files/input-claims"       // {project,class,file} -> {id,...}; any claim is good
	RoutePreflight    = "POST /api/files/preflight"          // FileManifest -> {ok}; 507 file_store_capacity
	RouteHoldings     = "POST /api/files/holdings"           // Holdings -> HoldingsReply; GET -> HoldingsSummary
	RouteLeaving      = "POST /api/files/leaving"            // Leaving -> LeavingReply
	RouteHolders      = "GET /api/files/holders/{hash}"      // -> FileHolders: machines serving the file to peers
	RouteSuspects     = "POST /api/files/holders/{hash}"     // FileSuspects: holders whose bytes failed the digest

	RouteEnvironmentImage    = "GET /api/files/environment-images/{id}" // -> EnvironmentImage: a published image or a want
	RouteEnvironmentImagePut = "PUT /api/files/environment-images/{id}" // EnvironmentImage; without an archive, WantedBy asks for one

	RouteQueueReplicas   = "POST /api/jobs/replicas/queue"        // place interactive copies as room opens
	RouteWithdrawReplica = "POST /api/jobs/{id}/withdraw-replica" // only before its first grant

	// Worker (v7 protocol; WorkerProtocolHeader required).
	RouteEvidence       = "POST /api/workers/evidence"
	RoutePrefetch       = "POST /api/workers/prefetch"
	RouteLaunch         = "POST /api/workers/launch"
	RouteDetails        = "POST /api/workers/details"
	RouteDemand         = "POST /api/workers/demand"
	RouteConfirmDemand  = "POST /api/workers/demand/confirm"
	RouteCheckin        = "POST /api/workers/checkin"
	RouteCheckinHint    = "POST /api/workers/checkin-hint" // WorkerSession -> bool
	RoutePipelinePull   = "POST /api/workers/pipeline/pull"
	RoutePipelineSettle = "POST /api/workers/pipeline/settle"
	RouteComplete       = "POST /api/workers/complete"
	RouteCheckpoint     = "POST /api/workers/checkpoint"
	RouteLogBatch       = "POST /api/workers/log-batch"
	RouteSleep          = "POST /api/workers/sleep"
	RouteLeave          = "POST /api/workers/{id}/leave" // {now} -> {ok, waiting_for_non_resumable}

	// Operator.
	RouteHostOff   = "POST /api/hosts/{id}/maintenance"
	RouteHostState = "GET /api/hosts/{id}/maintenance"

	RoutePolicyGet  = "GET /api/policy"
	RoutePolicySet  = "PUT /api/policy"
	RouteParityList = "GET /api/parity"
	RouteParityAdd  = "POST /api/parity"
	RouteParityDel  = "POST /api/parity/remove"
	RouteInvite     = "POST /api/invites"
	RouteRedeem     = "POST /api/invites/redeem" // unauthenticated; pinned TLS joining
	RouteClaim      = "POST /api/invites/claim"  // unauthenticated; join-code proofs over TLS
	RouteRelease    = "GET /api/fleet/release"
	RouteReleaseSet = "POST /api/fleet/release"
	RouteArtifact   = "GET /api/fleet/artifact"
)

// Headers.
const (
	HeaderCompletionTarget    = "X-Myce-Completion-Target"
	HeaderInputClaim          = "X-Myce-Input-Claim"
	HeaderMaintenanceReleased = "X-Myce-Maintenance-Released"
)

// Environment variables a job sees (docs/jobs.md "What a job sees",
// docs/files.md, the Python helper). The worker sets them; nothing else.
const (
	EnvJobID            = "MYCE_JOB_ID"
	EnvAttempt          = "MYCE_ATTEMPT"
	EnvCheckpointDir    = "MYCE_CHECKPOINT_DIR"
	EnvCheckpointProt   = "MYCE_CHECKPOINT_PROTOCOL"             // "checkpoint-local-files-v1" for local_files
	EnvInterruption     = "MYCE_CHECKPOINT_INTERRUPTION_SECONDS" // host's measured mean time between interruptions
	EnvCheckpointNote   = "MYCE_CHECKPOINT_NOTIFY"
	EnvDevice           = "MYCE_DEVICE"   // cpu | cuda | xpu | mps-style selector the helper maps for torch
	EnvDevices          = "MYCE_DEVICES"  // the attempt's cards' selectors, comma-separated; empty on CPU
	EnvPlatform         = "MYCE_PLATFORM" // cuda | xpu | metal | cpu | fake
	EnvGPUCount         = "MYCE_GPU_COUNT"
	EnvMachine          = "MYCE_MACHINE"
	EnvCPUs             = "MYCE_CPUS"
	EnvScratch          = "MYCE_SCRATCH_DIR"
	EnvWorkDir          = "MYCE_WORK_DIR" // real-storage path for tools incompatible with volatile overlays
	EnvProgressFile     = "MYCE_PROGRESS_FILE"
	EnvAttemptProof     = "MYCE_ATTEMPT_PROOF" // interactive sidecars can request a fresh launch identity
	EnvSourceDigest     = "MYCE_SOURCE_DIGEST" // SHA-256 of the staged frozen source archive
	EnvMemoryLimit      = "MYCE_MEMORY_LIMIT_BYTES"
	EnvInputPrefix      = "MYCE_INPUT_"   // + upper-cased shared input name
	EnvModelPrefix      = "MYCE_MODEL_"   // + upper-cased model snapshot name
	EnvSidecarPrefix    = "MYCE_SIDECAR_" // + NAME_PORT
	EnvEnvironmentDir   = "MYCE_ENVIRONMENT_DIR"
	EnvExtensionDir     = "MYCE_EXTENSION_DIR"
	EnvExtensionCache   = "MYCE_EXTENSION_CACHE" // the extension's main environment
	EnvExtensionName    = "MYCE_EXTENSION_NAME"
	EnvExtensionVersion = "MYCE_EXTENSION_VERSION"
	EnvWork             = "MYCE_WORK" // "extension:NAME": the work the baseline is keyed by
	EnvCheckInput       = "MYCE_CHECK_INPUT"
	EnvCheckOutput      = "MYCE_CHECK_OUTPUT"
	EnvCheckWork        = "MYCE_CHECK_WORK" // the check's work, as MYCE_WORK

	// Never passed to a job.
	EnvToken          = "MYCE_TOKEN"
	EnvQueue          = "MYCE_QUEUE"
	EnvJoin           = "MYCE_JOINING_FILE"
	EnvDevSessionRoot = "MYCE_DEV_SESSION_ROOT"
)

// Checkpoint layout (docs/files.md "Resumable jobs"); the worker reads and
// writes these names in MYCE_CHECKPOINT_DIR.
const (
	CheckpointProtocolFiles = "checkpoint-local-files-v1"
	CheckpointMarker        = "generation.json"     // written last, atomically
	CheckpointGenerationDir = "generation-"         // + N, strictly rising
	CheckpointPortableFile  = "myce-torch.pt"       // the Python helper's PyTorch save
	CheckpointProgramFile   = "program.zst"         // a whole frozen program (package follow)
	CheckpointAccepted      = ".myce-accepted.json" // worker writes after the queue accepts
	CheckpointSending       = ".myce-sending.json"  // worker writes the marker it is sending
	CheckpointAwaiting      = ".myce-awaiting.json" // helper's request for acknowledgement
	CheckpointRefused       = ".myce-refused"       // helper: this run can't be saved, and why
	CheckpointWanted        = ".myce-wanted"        // worker: the stop that follows asks for a save, where a signal alone could mean either
	CheckpointWriterLock    = ".myce-writer.lock"
)

// LogSentFile, beside an attempt's folders, says how many bytes of its output
// the queue has.
const LogSentFile = "log.sent"

// LogReclaimedFile fences the prefix of a worker spool whose durable
// queue copy allows its disk blocks to be deallocated.
const LogReclaimedFile = "log.reclaimed"

// LogGapsFile records sparse ranges where the worker could not write output.
const LogGapsFile = "log.gaps"

// LogAheadFile, beside it, is there once the log has lost output that the queue
// has. It says how many bytes.
const LogAheadFile = "log.ahead"

// LogApartFile, beside it, has a line for each piece of the output counted in
// LogSpan.Apart: where it begins and its length, -1 for all that follows.
const LogApartFile = "log.apart"

// LogTailFile, beside it, is there once a job that is copied has ended. It says
// where the output begins that no copy holds: LogSpan.Tail.
const LogTailFile = "log.tail"

// SourceBundle is the Spec.Files name of a frozen source bundle
// (prepare_source): the worker unpacks it into the work folder.
const SourceBundle = ".myce-source.tar"

// SourcePart reports whether name is the frozen source or one part of it. A
// large source travels as several tars, so a change resends and stores only
// the parts it touches. SourceBundle then only records a digest of the parts,
// so its own digest stands for the whole source.
func SourcePart(name string) bool {
	return name == SourceBundle || strings.HasPrefix(name, SourceBundle+".")
}

// FirstSourcePart is in Spec.Files only if the source travels in several parts.
const FirstSourcePart = SourceBundle + ".000000"

// JobBaseEnv is the allow-list of the worker's own environment a job keeps
// (plus LC_*, GPU runtime variables, and proxy/CA variables without "@").
var JobBaseEnv = []string{"PATH", "HOME", "USER", "LOGNAME", "LANG", "TZ", "TMPDIR"}

// PortableCheckpoint reports a generation in the Python helper's PyTorch
// format: generation-N/myce-torch.pt as its one file beside the verified
// marker. It holds a state dictionary, not replay a target's code needs, so
// it resumes on any target (spec §3.5).
func PortableCheckpoint(generation int64, files FileManifest) bool {
	return onlyFile(generation, files, CheckpointPortableFile)
}

// ProgramCheckpoint reports a whole program frozen in the Linux guest. It resumes in the
// same guest under any system, on processors of the same kind. Its files are the
// guest's disk and then what changed on it since, in order, and ProgramOutput
// where what it printed waits for the save.
func ProgramCheckpoint(generation int64, files FileManifest) bool {
	return ProgramParts(generation, files) > 0
}

// ProgramParts counts the parts of such a save. Anything else has none.
func ProgramParts(generation int64, files FileManifest) int {
	n := len(files)
	if _, ok := files[ProgramOutput(generation)]; ok {
		n--
	}
	for i := range n {
		if _, ok := files[ProgramPart(generation, i)]; !ok {
			return 0
		}
	}
	return n
}

// ProgramOutput names what the program printed between the save before and
// this one. It is shown only once the queue has this one, and its machine may
// be lost just then: whoever carries on shows what is missing.
func ProgramOutput(generation int64) string {
	return CheckpointGenerationDir + strconv.FormatInt(generation, 10) + "/output"
}

// ProgramPart is the name of file i of a whole program's save.
func ProgramPart(generation int64, i int) string {
	name := CheckpointGenerationDir + strconv.FormatInt(generation, 10) + "/" + CheckpointProgramFile
	if i > 0 {
		name += "." + strconv.Itoa(i)
	}
	return name
}

func onlyFile(generation int64, files FileManifest, name string) bool {
	_, ok := files[CheckpointGenerationDir+strconv.FormatInt(generation, 10)+"/"+name]
	return ok && len(files) == 1
}
