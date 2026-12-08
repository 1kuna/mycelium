#!/usr/bin/env bash
# One-time fleet cutover from r6.77 to v7, and its rollback (docs/v7/cutover.md).
#
#   scripts/v7-cutover.sh CONFIG PHASE
#
# PHASE, in order: build preflight drain stop export install verify
# (or: all, which runs drain..verify after a passing preflight), and rollback.
# CONFIG is a private shell file (never commit it); see docs/v7/cutover.md.
# The script runs on the operator's machine and reaches each host through the
# shell prefix the config gives it. It never prints the fleet token: v7's
# installer reads the legacy credential files by path.
set -euo pipefail

usage() { echo "usage: $0 CONFIG build|preflight|drain|stop|export|install|verify|all|rollback" >&2; exit 64; }
[ $# -eq 2 ] || usage
CONFIG=$1 PHASE=$2
# shellcheck disable=SC1090
. "$CONFIG"
: "${WORK:?}" "${R677_REF:?}" "${QUEUE:?}" "${HOSTS:?}"
REASON=${REASON:-v7 cutover}
WINDOW=${WINDOW:-1h}
SRC=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$WORK/bin" && chmod 700 "$WORK"
LEDGER=$WORK/ledger.txt

say() { printf '%s %s\n' "$(date -u +%H:%M:%SZ)" "$*" | tee -a "$LEDGER" >&2; }
die() { say "STOP: $*"; exit 1; }
var() { local n="$1_$2"; printf '%s' "${!n-}"; }
roles() { var ROLES "$1"; }
svc() { local s; s=$(var SVC "$1"); printf '%s' "${s:-auto}"; }

# on HOST SCRIPT: run SCRIPT with sh on HOST, after the shared library below.
on() {
	local h=$1 prefix
	shift
	prefix=$(var SH "$h")
	[ -n "$prefix" ] || die "no SH_$h in $CONFIG"
	{ printf 'SVC=%s\nREASON=%s\n' "$(svc "$h")" "'$REASON'"; printf '%s\n' "$REMOTE_LIB"; printf '%s\n' "$*"; } | eval "$prefix sh -s"
}

# push HOST LOCAL NAME: copy one executable to HOST's stage directory. It
# travels inside the script text, so every kind of shell prefix works.
push() {
	{ printf 'umask 077; d=$HOME/.local/share/mycelium/.v7-cutover; mkdir -p "$d"\nbase64 -d > "$d/%s.tmp" <<"B64"\n' "$3"
		base64 <"$2" | fold -w 76
		printf 'B64\nchmod 700 "$d/%s.tmp" && mv "$d/%s.tmp" "$d/%s"\n' "$3" "$3" "$3"
	} | eval "$(var SH "$1") sh -s"
}

# REMOTE_LIB runs on every host before the phase's script. Paths only; it
# reads configs for non-secret fields and never opens credential files.
IFS= read -r -d '' REMOTE_LIB <<'LIB' || true
set -eu
M=$HOME/.local/share/mycelium
S=$M/.v7-cutover
umask 077
mkdir -p "$S"
field() { python3 -c 'import json,sys; v=json.load(open(sys.argv[1])).get(sys.argv[2]) or ""; print(v if isinstance(v,str) else json.dumps(v))' "$1" "$2"; }
osname() { uname -s | tr A-Z a-z; }
unitname() { if [ "$(osname)" = linux ]; then echo "myce-$1.service"; else echo "local.mycelium.$1"; fi; }
unitfile() { if [ "$(osname)" = linux ]; then echo "$HOME/.config/systemd/user/myce-$1.service"; else echo "$HOME/Library/LaunchAgents/local.mycelium.$1.plist"; fi; }
kind() { if [ "$SVC" != auto ]; then echo "$SVC"; elif [ "$(osname)" = linux ]; then echo systemd; else echo launchd; fi; }
svc_stop() {
	case $(kind) in
	systemd) systemctl --user stop "$(unitname "$1")" ;;
	launchd) launchctl bootout "gui/$(id -u)/$(unitname "$1")" 2>/dev/null || true ;;
	process) pkill -TERM -f "$M/$1/myce" 2>/dev/null || true ;;
	esac
	n=0
	while pgrep -f "$M/$1/myce (service|join|queue)" >/dev/null 2>&1; do
		n=$((n + 1)); [ $n -lt 120 ] || { echo "the $1 service did not stop" >&2; return 1; }
		sleep 1
	done
}
# end_attempts ROLE: v7 attempts outlive their worker by design (the unit
# keeps them for the next worker to adopt). A rollback ends them: SIGTERM
# lets a cooperative job save and exit; no SIGKILL, because killing XPU work
# can wedge the driver. Their work resumes in r6.77 from r6.77's last
# accepted checkpoint.
end_attempts() {
	pkill -TERM -f "$M/$1/myce __myce_runtime" 2>/dev/null || true
	n=0
	while pgrep -f "$M/$1/myce __myce_runtime" >/dev/null 2>&1; do
		n=$((n + 1))
		[ $n -lt 900 ] || { echo "v7 attempts still running after 15 minutes: $(pgrep -f "$M/$1/myce __myce_runtime" | tr "\n" " ")" >&2; return 1; }
		sleep 1
	done
}
# svc_start ROLE: start the role's service the way its installer does. A
# launch agent with RunAtLoad starts on bootstrap; r6.77's personal worker
# (KeepAlive.Crashed, no RunAtLoad) does not, and r6.77's installer
# kickstarts it, so this does too.
svc_start() {
	case $(kind) in
	systemd) systemctl --user daemon-reload && systemctl --user enable --now "$(unitname "$1")" ;;
	launchd)
		launchctl bootstrap "gui/$(id -u)" "$(unitfile "$1")" || return
		[ "$(plutil -extract RunAtLoad raw -o - "$(unitfile "$1")" 2>/dev/null)" = true ] || svc_active "$1" ||
			launchctl kickstart -k "gui/$(id -u)/$(unitname "$1")" ;;
	# rehearsal only: own session, and no descriptor of the caller's, so a
	# caller reading this script's output doesn't wait on the service.
	process) (cd "$M/$1" && exec python3 -c 'import os,sys; os.setsid(); os.execvp("sh", ["sh", "./run.sh"])') </dev/null >>"$M/$1/service.log" 2>&1 & ;;
	esac
}
# svc_active ROLE: the role's service has a live process. A unit manager
# keeps a job loaded after its process exits (launchd answers print for a
# loaded job whatever its state), so it takes the running state and a PID.
svc_active() {
	case $(kind) in
	systemd) systemctl --user show -p ActiveState -p SubState -p MainPID "$(unitname "$1")" 2>/dev/null |
		awk -F= '$1=="ActiveState"{a=$2} $1=="SubState"{s=$2} $1=="MainPID"{p=$2} END{exit !(a=="active" && s=="running" && p+0>0)}' ;;
	launchd) launchctl print "gui/$(id -u)/$(unitname "$1")" 2>/dev/null |
		awk -F' = ' '/^\tstate = /{s=$2} /^\tpid = /{p=$2} END{exit !(s=="running" && p+0>0)}' ;;
	process) pgrep -f "$M/$1/myce" >/dev/null 2>&1 ;;
	esac
}
# svc_up ROLE: wait until a service just started is running. A process-mode
# start returns before its process exists (milliseconds); a unit manager
# answers at once. Ten seconds covers a loaded host.
svc_up() {
	n=0
	until svc_active "$1"; do
		n=$((n + 1)); [ $n -lt 10 ] || { echo "the $1 service did not start" >&2; return 1; }
		sleep 1
	done
}
qcli() { "$M/queue/myce" "$@" --config "$M/queue/config.json"; }
# inflight STATUS: the IDs of the jobs with an attempt in flight in a saved
# `status --json`. It fails on a status it cannot read, never answering "none".
inflight() {
	python3 -c '
import json, sys
print(" ".join(j["id"] for j in json.load(open(sys.argv[1]))["jobs"] or [] if j.get("state") in ("running", "stopping", "preparing", "starting")))' "$1"
}
# Hosts already off at preflight ($S/off-before.txt, their maintenance in
# $S/off-context.json) stay off with their own reason and expected return.
was_off() { grep -qx "$1" "$S/off-before.txt" 2>/dev/null; }
# planned IDS: the hosts the drain turns off, those not already off.
planned() { for id in $1; do was_off "$id" || printf '%s ' "$id"; done; }
# off_flags ID: an already-off host's own reason and expected return, as
# `myce host off` flags: r6.77 replaces both on every maintenance write.
off_flags() {
	python3 - "$S/off-context.json" "$1" <<'PY'
import json, shlex, sys
p = json.load(open(sys.argv[1])).get(sys.argv[2]) or {}
a = ["--reason", p.get("reason") or ""]
if p.get("expected_return"):
    a += ["--expected-return", p["expected_return"]]
print(" ".join(shlex.quote(x) for x in a))
PY
}
# restore_off ID: put an already-off host back as it was. The stop phase
# disabled it with its own reason and expected return; one drained before
# is drained again (r6.77's production check applies only to an enabled host).
restore_off() {
	if [ "$(python3 -c 'import json,sys; print((json.load(open(sys.argv[1])).get(sys.argv[2]) or {}).get("mode",""))' "$S/off-context.json" "$1")" = drained ]; then
		eval "qcli host off \"\$1\" $(off_flags "$1")" >/dev/null
	fi
}
# carried ROLE CONFIG: v7 install flags for the r6.77 settings the installer
# doesn't derive itself: a worker's personal flag from r6.77's daily_use. The
# installer carries listeners, NAS, owner reserve, native roots, role and an
# interactive host's allowances, and the queue's health hook and receiver
# allow-list.
carried() {
	python3 - "$1" "$2" <<'PY'
import json, shlex, sys
role, c = sys.argv[1], json.load(open(sys.argv[2]))
a = []
if role != "queue":
    a += ["--personal=" + ("true" if c.get("daily_use") else "false")]
print(" ".join(shlex.quote(x) for x in a))
PY
}
# r6.77's files the in-place v7 install replaces, kept here for rollback.
KEEP="config.json myce credentials.json joining.json run.sh"
# $S/r6.77/ROLE is a role's rollback record. The stop phase creates it
# before halting the role, so rollback restarts every role the cutover
# stopped, installed or not. "kept" in it means the copy of r6.77's files
# is complete; until then install hasn't touched the role's live files.
LIB

host_ids() { # worker host IDs from the r6.77 (or moved-aside) configs
	local h
	for h in $HOSTS; do
		case " $(roles "$h") " in *" worker "*)
			on "$h" 'c=$M/worker/config.json; python3 -c "import json,sys; c=json.load(open(sys.argv[1])); print(c.get(\"host_id\") or c.get(\"host\"))" "$c"' ;;
		esac
	done
}

phase_build() {
	local rev os arch pairs="" h
	rev=$(git -C "$SRC" rev-parse --short HEAD)
	[ -z "$(git -C "$SRC" status --porcelain -- v7 go.mod go.sum)" ] || die "v7 has uncommitted changes; build from a commit"
	: >"$WORK/hosts.env"
	for h in $HOSTS; do
		os=$(on "$h" 'osname') arch=$(on "$h" 'uname -m | sed "s/x86_64/amd64/;s/aarch64/arm64/"')
		printf 'OS_%s=%s\nARCH_%s=%s\n' "$h" "$os" "$h" "$arch" >>"$WORK/hosts.env"
		case " $pairs " in *" $os/$arch "*) ;; *) pairs="$pairs $os/$arch" ;; esac
	done
	for p in $pairs; do
		os=${p%/*} arch=${p#*/}
		cgo=0; [ "$os" = darwin ] && cgo=1 # the macOS probes use IOKit; build on a Mac
		(cd "$SRC" && GOOS=$os GOARCH=$arch CGO_ENABLED=$cgo go build -trimpath -ldflags "-X main.version=v7-$rev" -o "$WORK/bin/myce-$os-$arch" ./v7/cmd)
		if [ "$os" = darwin ]; then
			# macOS Local Network approval follows the signing identifier of the
			# binary at r6.77's path; the linker's ad-hoc "a.out" loses it.
			[ -n "${MYCE_DEVELOPER_ID:-}" ] || die "MYCE_DEVELOPER_ID is required to sign the Mac binary"
			codesign --force --options runtime --timestamp --identifier io.github.1kuna.mycelium --sign "$MYCE_DEVELOPER_ID" "$WORK/bin/myce-$os-$arch"
			codesign --verify --strict -R='anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists and identifier "io.github.1kuna.mycelium"' "$WORK/bin/myce-$os-$arch"
		fi
		say "built myce v7-$rev for $os/$arch"
	done
	. "$WORK/hosts.env"
	os=$(var OS "$QUEUE") arch=$(var ARCH "$QUEUE")
	(cd "$SRC" && GOOS=$os GOARCH=$arch CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/cutover-$os-$arch" ./v7/cutover/cmd)
	if [ ! -d "$WORK/r677" ]; then git -C "$SRC" worktree add --detach "$WORK/r677" "$R677_REF" >/dev/null; fi
	printf '{"Replace":{"%s":"%s"}}' "$WORK/r677/internal/myce/zz_v7_export_test.go" "$SRC/v7/cutover/export_overlay.go.txt" >"$WORK/overlay.json"
	(cd "$WORK/r677" && GOOS=$os GOARCH=$arch CGO_ENABLED=0 go test -c -trimpath -overlay "$WORK/overlay.json" -o "$WORK/bin/export-$os-$arch" ./internal/myce)
	say "built the r6.77 export ($(git -C "$WORK/r677" describe --tags --always)) and the v7 import for $os/$arch"
	echo "v7-$rev" >"$WORK/version"
}

stage() { # copy this host's binaries to its stage directory
	local h=$1 os arch
	. "$WORK/hosts.env"
	os=$(var OS "$h") arch=$(var ARCH "$h")
	push "$h" "$WORK/bin/myce-$os-$arch" myce
	if [ "$h" = "$QUEUE" ]; then
		push "$h" "$WORK/bin/cutover-$os-$arch" cutover
		push "$h" "$WORK/bin/export-$os-$arch" export
	fi
}

# EXPORT_LIB backs up the queue database and runs r6.77's own code on the
# backup: export_and_import exports it and imports it into a fresh v7 root
# ($1: online|final, $2: the v7 root); drain_check asks r6.77 whether the
# drain may turn off every host in $PLAN.
IFS= read -r -d '' EXPORT_LIB <<'LIB' || true
# These functions run inside `||` lists, where sh ignores errexit, so each
# step checks its own status and a failed step stops the caller.
#
# snapshot MODE: a checked online backup of the r6.77 queue, copied into the
# private directory $e with size-matched stand-ins for its blobs. The
# database must exist: sqlite3 backs up a missing or empty path as a new,
# empty database.
snapshot() {
	c=$M/queue/config.json
	db=$(field "$c" db) && files=$(field "$c" file_store) || { echo "cannot read $c" >&2; return 1; }
	[ -n "$files" ] || files=$db.files
	[ -n "$db" ] && [ -f "$db" ] && [ -s "$db" ] || { echo "the r6.77 queue database ${db:-(no db in $c)} is missing or empty" >&2; return 1; }
	b=$S/$1.db e=$S/export-$1
	rm -rf "$e" "$b" && mkdir -p "$e/files/blobs" || return 1
	# VACUUM INTO copies from one read transaction. The shell's .backup
	# restarts whenever the live queue writes, and on the busy production
	# queue it never finished (it read about 150 copies of the database).
	sqlite3 -bail "$db" "VACUUM INTO '$b'" || { echo "SQLite could not back up $db" >&2; return 1; }
	ok=$(sqlite3 -bail "$b" 'PRAGMA integrity_check') || { echo "SQLite could not check the backup" >&2; return 1; }
	[ "$ok" = ok ] || { echo "backup integrity check: $ok" >&2; return 1; }
	cp "$b" "$e/queue.db" || return 1
	echo v3 >"$e/.myce-format" && echo v3 >"$e/files/.myce-format" || return 1 # r6.77's state-root marker
	python3 - "$files/blobs" "$e" <<'PY' || { echo "could not list r6.77's store $files" >&2; return 1; }
import os, sys
src, e = sys.argv[1], sys.argv[2]
with open(os.path.join(e, "blobs.txt"), "w") as out:
    for name in os.listdir(src) if os.path.isdir(src) else []:
        size = os.lstat(os.path.join(src, name)).st_size
        out.write(f"{name} {size}\n")
        with open(os.path.join(e, "files", "blobs", name), "wb") as f:
            f.truncate(size)  # sparse stand-in; the export reads frozen bundles from the store itself
PY
	at=$(date -u +%Y-%m-%dT%H:%M:%SZ) || return 1
}
# r677 TEST: run one of r6.77's export overlay tests on the snapshot. $PLAN
# is the drain plan: the hosts the cutover drain turns off.
r677() {
	(cd "$e" && MYCE_EXPORT_DIR=$e MYCE_EXPORT_AT=$at MYCE_EXPORT_BLOBS=$e/blobs.txt MYCE_EXPORT_STORE=$files MYCE_EXPORT_DRAIN=${PLAN-} "$S/export" -test.run "^$1\$" -test.timeout 60m >"$e/export.log" 2>&1) ||
		{ tail -20 "$e/export.log" >&2; return 1; }
}
# drain_check: r6.77's own answer, on a fresh backup, to turning off each
# host in $PLAN in turn. Exit 3 names each host it would refuse, before the
# drain touches any.
drain_check() {
	snapshot drain && r677 TestV7DrainPlan || return 1
	refusals=$(cat "$e/drain-refusals.txt") || return 1
	rm -rf "$e" "$b" || return 1
	[ -z "$refusals" ] || { printf '%s\n' "$refusals" | awk -F '\t' '{print "r6.77 refuses to drain host " $1 ": " $2 "; wait for it"}' >&2; return 3; }
}
export_and_import() {
	mode=$1 root=$2
	t0=$(date +%s)
	snapshot "$mode" || return 1
	t1=$(date +%s)
	r677 TestV7Export || return 1
	t2=$(date +%s)
	rc=0
	"$S/cutover" -dump "$e/dump.jsonl" -summary "$e/export-summary.json" -files "$files" -root "$root" -out "$S" -window "$WINDOW" $3 || rc=$?
	t3=$(date +%s)
	rm -f "$e/queue.db" && rm -rf "$e/files" || return 1
	echo "timing: backup+check $((t1 - t0))s, export $((t2 - t1))s, import+files $((t3 - t2))s"
	return $rc
}
LIB

phase_preflight() {
	local h r
	[ -f "$WORK/version" ] || die "run build first"
	for h in $HOSTS; do
		stage "$h"
		for r in $(roles "$h"); do
			on "$h" "r=$r"'
c=$M/$r/config.json
[ -f "$c" ] || { echo "$r: no r6.77 config" >&2; exit 1; }
[ -n "$(field "$c" state_dir)" ] || { echo "$r: $c is not an r6.77 config (a cutover already ran here?)" >&2; exit 1; }
[ ! -e "$M/$r/v7" ] || { echo "$r: $M/$r/v7 exists: a cutover already ran here" >&2; exit 1; }
[ "$(field "$c" role)" = "$r" ] || { echo "$r: config is not a $r install" >&2; exit 1; }
svc_active "$r" || { echo "$r: service is not running" >&2; exit 1; }
echo "$r host_id=$(field "$c" host_id) disk_free_gb=$(df -Pk "$M" | awk "NR==2{print int(\$4/1048576)}") v7 install flags: $(carried "$r" "$c")"
[ "$r" = queue ] || eval "\"\$S/myce\" install worker --dry-run $(carried "$r" "$c")" >/dev/null' | sed "s/^/$h: /"
		done
	done
	# Hosts already off stay off after the cutover, with their own reason
	# and expected return. An unhealthy host answers status with a nonzero
	# exit after its JSON; a host r6.77 has no record of prints nothing.
	on "$QUEUE" "ids='$(host_ids | tr '\n' ' ')'"'
python3 - "$S" $ids <<PY
import json, os, subprocess, sys
s, ids = sys.argv[1], sys.argv[2:]
m = os.environ["HOME"] + "/.local/share/mycelium/queue"
off, ctx = [], {}
for i in ids:
    r = subprocess.run([m + "/myce", "host", "status", i, "--config", m + "/config.json"], capture_output=True, text=True)
    try:
        p = json.loads(r.stdout).get("policy") or {}
    except ValueError:
        continue
    if p.get("mode") in ("drained", "disabled"):
        off.append(i)
        ctx[i] = {k: p.get(k) or "" for k in ("mode", "reason", "expected_return")}
open(s + "/off-before.txt", "w").write("".join(i + "\\n" for i in off))
json.dump(ctx, open(s + "/off-context.json", "w"))
print("already off: " + " ".join(off))
PY'
	say "dry run: online backup, export, import into a scratch root"
	on "$QUEUE" "WINDOW=$WINDOW ids='$(host_ids | tr '\n' ' ')'
$EXPORT_LIB"'
PLAN=$(planned "$ids")
rm -rf "$S/dry-root"
rc=0; export_and_import online "$S/dry-root" -check-only || rc=$?
# Only an accepted import is sealed, and install checks the seal first.
if [ $rc -eq 0 ]; then eval "\"\$S/myce\" install queue --dry-run --db \"\$S/dry-root/queue.db\" $(carried queue "$M/queue/config.json")" >/dev/null || rc=1
elif [ $rc -eq 3 ]; then echo "install dry run waits until the production blockers clear; rerun preflight then" >&2; fi
rm -rf "$S/dry-root" "$S/online.db"
exit $rc'
	say "preflight passed"
}

phase_drain() {
	local id ids
	ids=$(host_ids | tr '\n' ' ')
	say "drain: checking r6.77 lets the drain turn off every host"
	on "$QUEUE" "ids='$ids' WINDOW=$WINDOW
$EXPORT_LIB"'
PLAN=$(planned "$ids")
drain_check' || die "drain: r6.77 would refuse part of the drain; no host was touched. Wait for the production work above, then rerun drain"
	say "drain: no new starts on any host"
	# A refusal can still come from production work submitted since the
	# check: the hosts this drain turned off go back on.
	on "$QUEUE" "ids='$ids'"'
off=""
for id in $(planned "$ids"); do
	if ! out=$(qcli host off "$id" --reason "$REASON" 2>&1 >/dev/null); then
		echo "r6.77 refused to turn $id off: $out" >&2
		for d in $off; do qcli host on "$d" >/dev/null || echo "could not turn $d back on: run myce host on $d" >&2; done
		echo "turned back on:$off; rerun drain once the production work is placed" >&2
		exit 3
	fi
	off="$off $id"
done' || die "drain: stopped before every host was off; see above"
	say "drain: checking no production attempt is running"
	on "$QUEUE" "ids='$ids'"'
undo() { for id in $(planned "$ids"); do qcli host on "$id" >/dev/null; done; }
qcli status --json > "$S/status-drain.json"
running=$(inflight "$S/status-drain.json")
for jid in $running; do
	qcli status "$jid" --json > "$S/status-job.json"
	cls=$(python3 -c "import json,sys; j=json.load(open(sys.argv[1])); j=j.get(\"job\",j); s=j.get(\"spec\") or {}; print(s.get(\"class\") or j.get(\"class\") or s.get(\"priority\") or j.get(\"priority\") or \"\")" "$S/status-job.json")
	if [ "$cls" = production ]; then undo; echo "production job $jid is running: hosts are back on; wait for it, then rerun drain" >&2; exit 3; fi
done'
	say "drain: stop and requeue lower-tier work through the save-and-move path"
	on "$QUEUE" "ids='$ids'"'
for id in $ids; do
	if was_off "$id"; then eval "qcli host off \"\$id\" --stop $(off_flags "$id")"; else qcli host off "$id" --stop --reason "$REASON"; fi >/dev/null
done'
	for id in $(host_ids); do
		on "$QUEUE" "qcli host status '$id' --wait --timeout '${QUIESCE_TIMEOUT:-60m}' >/dev/null" || die "host $id did not quiesce"
		say "drain: $id quiescent"
	done
	# r6.77 can call a host quiescent while a saving attempt is still
	# uploading its last checkpoint (seen in rehearsal), so also wait until
	# the queue lists no attempt in flight.
	on "$QUEUE" 'n=0
while :; do
	qcli status --json > "$S/status-busy.json"
	busy=$(inflight "$S/status-busy.json")
	[ -n "$busy" ] || break
	n=$((n + 1)); [ $n -lt 3600 ] || { echo "still running after an hour: $busy" >&2; exit 1; }
	[ $((n % 30)) -ne 1 ] || echo "waiting for: $busy" >&2
	sleep 1
done'
	say "drain complete"
}

phase_stop() {
	local h
	for h in $HOSTS; do
		case " $(roles "$h") " in *" worker "*) on "$h" 'mkdir -p "$S/r6.77/worker" && svc_stop worker'; say "stopped the worker on $h" ;; esac
	done
	on "$QUEUE" 'mkdir -p "$S/r6.77/queue" && svc_stop queue'
	say "stopped the r6.77 queue"
}

phase_export() {
	say "final backup, export and import into the v7 queue root"
	on "$QUEUE" "WINDOW=$WINDOW
$EXPORT_LIB"'
svc_active queue && { echo "the r6.77 queue is still running" >&2; exit 1; }
[ ! -e "$M/queue/v7" ] || { echo "$M/queue/v7 exists: move it aside first" >&2; exit 1; }
export_and_import final "$M/queue/v7" ""'
	say "export and import passed"
}

phase_install() {
	local h r
	for h in $QUEUE $(for x in $HOSTS; do [ "$x" = "$QUEUE" ] || echo "$x"; done); do
		for r in queue worker; do
			case " $(roles "$h") " in *" $r "*) ;; *) continue ;; esac
			on "$h" "r=$r"'
B=$S/r6.77/$r
[ -d "$B" ] || { echo "$r: the stop phase has not stopped it" >&2; exit 1; }
# A rerun after a partial install finds the roles it already installed
# running v7: the installer writes the staged binary byte for byte and then
# a v7 config (no state_dir), and starts the service.
if [ -f "$B/kept" ] && [ -z "$(field "$M/$r/config.json" state_dir)" ] && cmp -s "$S/myce" "$M/$r/myce" && svc_active "$r"; then
	echo "$r: already runs the staged v7 install"
else
	if svc_active "$r"; then
		if [ -n "$(field "$M/$r/config.json" state_dir)" ]; then echo "the r6.77 $r is still running" >&2
		else echo "$r: a v7 build other than the staged one is running" >&2; fi
		exit 1
	fi
	if [ ! -f "$B/kept" ]; then # first attempt: keep the r6.77 files, never those of a half-installed v7
		[ -n "$(field "$M/$r/config.json" state_dir)" ] || { echo "$r: config is not an r6.77 config and no copy is kept" >&2; exit 1; }
		rm -f "$B/absent"
		for f in $KEEP; do if [ -e "$M/$r/$f" ]; then cp -p "$M/$r/$f" "$B/$f"; else echo "$f" >> "$B/absent"; fi; done
		u=$(unitfile "$r"); [ ! -f "$u" ] || cp -p "$u" "$B/unit"
		: > "$B/kept"
	fi
	root=""; [ "$(kind)" = process ] && root="--root /"
	eval "\"\$S/myce\" install \"\$r\" $root $(carried "$r" "$B/config.json")"
	if [ "$(kind)" = process ]; then printf "exec \"%s\" %s --config \"%s\"\n" "$M/$r/myce" "$( [ $r = queue ] && echo queue || echo join )" "$M/$r/config.json" > "$M/$r/run.sh"; svc_start "$r"; fi
	# A process-mode start returns before its process exists, and a rerun
	# skips only a role whose service is live: report installed once it is.
	svc_up "$r"
fi
# The consumer CLI on this account follows the installed release.
l=$HOME/.local/bin/myce
if [ "$r" = worker ] && [ -L "$l" ]; then
	[ -f "$S/cli-link.r6.77" ] || readlink "$l" > "$S/cli-link.r6.77"
	mkdir -p "$M/clients/v7" && cp "$S/myce" "$M/clients/v7/myce"
	ln -sfn "$M/clients/v7/myce" "$l"
fi'
			say "installed v7 $r on $h"
		done
	done
}

phase_verify() {
	local ids id
	ids=$(host_ids | tr '\n' ' ')
	say "verify: turning the drained hosts back on and waiting for each to check in: $ids"
	on "$QUEUE" "ids='$ids'"'
for id in $(planned "$ids"); do qcli host on "$id" >/dev/null; done
# A host checked in when it reports fresh: state is neither unknown nor silent.
n=0
until qcli status --json > "$S/status-v7.json" 2>/dev/null && python3 - "$S/status-v7.json" "$S/off-before.txt" $ids <<PY
import json, os, sys
s = json.load(open(sys.argv[1]))
off = set(open(sys.argv[2]).read().split()) if os.path.exists(sys.argv[2]) else set()
state = {m.get("id"): m.get("state") for m in (s.get("hyphas") or s.get("machines") or [])}
waiting = [i for i in sys.argv[3:] if i not in off and state.get(i) in (None, "unknown", "silent", "off")]
sys.exit(1 if waiting else 0)
PY
do n=$((n + 1)); [ $n -lt 300 ] || { echo "not every machine checked in; see $S/status-v7.json" >&2; exit 1; }; sleep 1; done
python3 - "$S/cutover-expected-jobs.txt" <<PY
import json, subprocess, sys, os
cli = [os.environ["HOME"] + "/.local/share/mycelium/queue/myce"]
cfg = ["--config", os.environ["HOME"] + "/.local/share/mycelium/queue/config.json"]
bad = 0
rows = [l.split() for l in open(sys.argv[1]) if l.strip()]
for jid, old in rows:
    r = subprocess.run(cli + ["status", jid, "--json"] + cfg, capture_output=True, text=True)
    try:
        j = json.loads(r.stdout); j = j.get("job", j); got = j.get("state")
    except Exception:
        got = None
    # Placement is back on and every carried job is unfinished, so each may
    # already have started, be saving, have finished in any terminal state,
    # or have been paused, resumed or cancelled (by an operator, its parent or
    # its upstream). Every v7 state is one it can reach; what verify proves is
    # that the job is there under its r6.77 ID.
    ok = got in ("queued", "running", "stopping", "paused", "succeeded", "failed", "cancelled")
    bad += not ok
    mark = "ok" if ok else ("MISSING" if got is None else "UNKNOWN STATE")
    print(f"  {jid} r6.77={old} v7={got} {mark}")
print(f"jobs verified: {len(rows) - bad}/{len(rows)}")
sys.exit(1 if bad else 0)
PY'
	say "verify passed: every machine checked in and every carried job is present"
}

phase_rollback() {
	local h r ts out
	ts=$(date -u +%Y%m%dT%H%M%SZ)
	say "rollback: stopping v7 everywhere"
	for h in $HOSTS; do
		case " $(roles "$h") " in *" worker "*) on "$h" 'if [ -f "$S/r6.77/worker/kept" ]; then svc_stop worker; end_attempts worker; fi' ;; esac
	done
	on "$QUEUE" 'if [ -f "$S/r6.77/queue/kept" ]; then svc_stop queue; fi'
	for h in $QUEUE $(for x in $HOSTS; do [ "$x" = "$QUEUE" ] || echo "$x"; done); do
		for r in queue worker; do
			case " $(roles "$h") " in *" $r "*) ;; *) continue ;; esac
			# The record is retired only once r6.77 runs again, so a rollback
			# that stops here restarts this role when it is run again.
			out=$(on "$h" "r=$r ts=$ts"'
B=$S/r6.77/$r
[ -d "$B" ] || { echo "nothing owed: no rollback record (never stopped, or already restarted)"; exit 0; }
svc_stop "$r"
if [ -f "$B/kept" ]; then
	for f in $KEEP; do
		if [ -e "$B/$f" ]; then cp -p "$B/$f" "$M/$r/$f"
		elif grep -qx "$f" "$B/absent" 2>/dev/null && [ -e "$M/$r/$f" ]; then mv "$M/$r/$f" "$M/$r/$f.v7-rolledback-$ts"; fi
	done
	[ ! -f "$B/unit" ] || cp -p "$B/unit" "$(unitfile "$r")"
	how="restored r6.77 files and restarted"
else
	how="restarted (v7 was never installed)"
fi
[ ! -e "$M/$r/v7" ] || mv "$M/$r/v7" "$M/$r/v7.rolledback-$ts"
svc_start "$r"
svc_up "$r"
l=$HOME/.local/bin/myce
if [ "$r" = worker ] && [ -f "$S/cli-link.r6.77" ]; then ln -sfn "$(cat "$S/cli-link.r6.77")" "$l"; fi
mv "$B" "$B.restored-$ts"
echo "$how"') || die "rollback of $r on $h did not finish; fix the cause and run rollback again"
			say "rollback $r on $h: $(printf '%s\n' "$out" | tail -1)"
		done
	done
	local ids id
	ids=$(host_ids | tr '\n' ' ')
	on "$QUEUE" "ids='$ids'"'
n=0
until qcli status --json >/dev/null 2>&1; do n=$((n + 1)); [ $n -lt 300 ] || { echo "the r6.77 queue did not answer" >&2; exit 1; }; sleep 1; done
for id in $ids; do
	if was_off "$id"; then restore_off "$id"; else qcli host on "$id" >/dev/null; fi
done
qcli status'
	say "rollback complete: r6.77 serves its untouched database; v7 state kept as ROLE/v7.rolledback-$ts"
}

case $PHASE in
build) phase_build ;;
preflight) phase_preflight ;;
drain) phase_drain ;;
stop) phase_stop ;;
export) phase_export ;;
install) phase_install ;;
verify) phase_verify ;;
all)
	t0=$(date +%s)
	for p in drain stop export install verify; do
		s=$(date +%s); "phase_$p"; say "phase $p took $(($(date +%s) - s))s"
	done
	say "cutover took $(($(date +%s) - t0))s"
	;;
rollback) t0=$(date +%s); phase_rollback; say "rollback took $(($(date +%s) - t0))s" ;;
*) usage ;;
esac
