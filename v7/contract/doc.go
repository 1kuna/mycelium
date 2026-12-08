// Package contract is the one shared vocabulary of Mycelium v7.
//
// Every v7 piece compiles against these types and interfaces and against
// nothing else from another piece. The spec in docs/v7/spec.md says what each
// piece does; this package says how pieces meet. Change a type here only
// through the integration owner, because every piece builds against it.
//
// Rules every piece keeps (docs/v7/spec.md, "Hard constraints"):
//
//   - Queue and scheduling decisions read time only through Clock. No
//     time.Now or time.Sleep in packages core, plan, learn or store.
//   - No network, remote-storage or bulk I/O while holding the queue lock.
//     Snapshot under the lock, work outside it, recheck fences inside it.
//   - Every worker report names an exact AttemptRef. A report for anything
//     but the job's current attempt on its bound machine session is stale
//     and is refused with ErrStale.
//   - MYCE_TOKEN never reaches a job process, and the fleet token is never
//     logged, returned or written into a job's directory.
//   - No piece under v7/ imports mycelium/internal/... (guarded by a test).
//
// Wire types (Spec, Job, WaitReply, Cancellation, FileRef, ...) keep the
// exact JSON field names of r6.77 so consumer projects do not change.
package contract
