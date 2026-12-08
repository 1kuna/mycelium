#!/usr/bin/env python3
"""Bounded release interoperability using real production code on loopback only."""
import argparse
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
import traceback
import urllib.error
import urllib.request
import urllib.parse

REPO = Path(__file__).resolve().parent.parent
# MY-42: exercise the exact adjacent release used during rolling upgrades. The
# release command passes the deployed release; a checkout uses its newest tag.
PREVIOUS = OLD_VERSION = VERSION = None
FIXTURE = REPO / "scripts/testdata/upgrade_compat_test.go.txt"
FIXTURE_SUPPORT = "queue_state_fixture_test.go"
# Top-level source the build needs; `skills` is the consumer skill embedded in
# cmd/myce since #1474. Releases without it simply have no such directory.
SOURCE = ("go.mod", "go.sum", "internal", "cmd", "skills")


def command(args, *, cwd=REPO, timeout=180, env=None):
    # These builds run in a separate process group for timeout cleanup. Keep
    # the gate's cache lease with the Go process if its parent is cancelled.
    lock = os.environ.get("GATE_GOCACHE_LOCK_FD") if args[0] == "go" else None
    child = subprocess.Popen(args, cwd=cwd, env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, start_new_session=True,
                             pass_fds=(int(lock),) if lock is not None else ())
    try:
        output, _ = child.communicate(timeout=timeout)
    except BaseException:
        # Build drivers can have compiler children. Signal only this command's
        # freshly created process group, then join before scratch is removed.
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()
        raise
    if child.returncode:
        raise RuntimeError(f"{args[0]} failed ({child.returncode}):\n{output[-6000:]}")
    return output.strip()


def extract_revision(revision, destination):
    # Fleet source archives have no Git database. Only the pinned public
    # predecessor can be fetched. An explicit candidate must be local.
    with tempfile.TemporaryDirectory(prefix="upgrade-fetch-", dir=destination.parent) as tmp:
        repo = REPO
        found = subprocess.run(["git", "cat-file", "-e", revision + "^{commit}"],
                               cwd=repo, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
        if not found:
            if revision != PREVIOUS:
                raise RuntimeError("candidate revision unavailable in the local checkout")
            repo = Path(tmp)
            command(["git", "init", "--bare"], cwd=repo)
            command(["git", "fetch", "--depth=1", "https://github.com/1kuna/mycelium.git", revision], cwd=repo)
        if command(["git", "rev-parse", revision + "^{commit}"], cwd=repo) != revision:
            raise RuntimeError("previous release source identity mismatch")
        source = Path(tmp) / "source.tar"
        command(["git", "archive", "--format=tar", "-o", str(source), revision], cwd=repo)
        extract(source, destination)


def extract(source, destination):
    with tarfile.open(source) as tar:
        # All archives come from git archive of the verified commit, not a URL tar.
        destination = Path(destination)
        for member in tar:
            parts = Path(member.name).parts
            if not parts or parts[0] not in SOURCE:
                continue
            if member.name.startswith("/") or ".." in parts or not (member.isfile() or member.isdir()):
                raise RuntimeError("unsafe source archive member")
            tar.extract(member, destination)


def binaries(tree, identity, version):
    print(f"upgrade-compat: building source {identity[:12]}", flush=True)
    # Go's cache shares compilation across runs. The source and executables
    # belong to this run and leave with its scratch directory.
    helper, cli = tree.parent / f"{tree.name}.test", tree.parent / f"{tree.name}-myce"
    for path in (tree / "internal/myce").glob("*_test.go"):
        if path.name != FIXTURE_SUPPORT:
            path.unlink()
    shutil.copy2(FIXTURE, tree / "internal/myce/upgrade_compat_test.go")
    flags = f"-X mycelium/internal/myce.BuildVersion={version} -X mycelium/internal/myce.BuildCommit={identity}"
    command(["go", "test", "-c", "-race", "-vet=off", "-ldflags", flags,
             "-o", str(helper), "./internal/myce"], cwd=tree)
    command(["go", "build", "-ldflags", flags, "-o", str(cli), "./cmd/myce"], cwd=tree)
    shutil.rmtree(tree)
    return helper, cli


def candidate_identity(source):
    # Include actual bytes (including dirty edits), not just HEAD. Source archives
    # have no Git metadata. Build constraints are handled by Go, never rewritten.
    digest = hashlib.sha256()
    files = [source / "go.mod", source / "go.sum"]
    for name in ("internal", "cmd", "skills"):
        files.extend(sorted((source / name).rglob("*")))
    for path in files:
        if path.is_file() and (not path.name.endswith("_test.go") or path.name == FIXTURE_SUPPORT):
            digest.update(str(path.relative_to(source)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


@contextlib.contextmanager
def process(binary, mode, root, *, queue="", config="", tools=None, listen=""):
    root.mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("MYCE_") and not k.startswith("UPGRADE_")}
    home = root / "home"
    home.mkdir(exist_ok=True)
    env.update(HOME=str(home), USERPROFILE=str(home), XDG_CONFIG_HOME=str(home / ".config"),
               XDG_CACHE_HOME=str(home / ".cache"), XDG_DATA_HOME=str(home / ".local/share"),
               UPGRADE_MODE=mode, UPGRADE_ROOT=str(root), UPGRADE_QUEUE=queue,
               UPGRADE_CONFIG=str(config or ""), UPGRADE_LISTEN=listen, GORACE="atexit_sleep_ms=0")
    if mode in ("queue", "queue-checkpoint-work", "queue-checkpoint-reopen"):
        (root / "url").unlink(missing_ok=True)
    if tools:
        env["PATH"] = str(tools)  # Worker discovers exactly the authored tools.
    log_path = root / "process.log"
    if log_path.exists():
        generation = len(list(root.glob("process-*.log"))) + 1
        log_path.rename(root / f"process-{generation}.log")
    with log_path.open("w+") as log:
        log.write(f"fixture mode={mode}\n")
        log.flush()
        child = subprocess.Popen([str(binary), "-test.run=^TestUpgradeCompatProcess$", "-test.v", "-test.timeout=45s"],
                                 env=env, stdout=log, stderr=subprocess.STDOUT)
        active_error = None
        try:
            yield child
        except BaseException as error:
            active_error = error
            raise
        finally:
            try:
                if child.poll() is None:
                    child.send_signal(signal.SIGTERM)
                    try:
                        child.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        # Save the fixture's stacks before failing a stuck shutdown.
                        child.send_signal(signal.SIGQUIT)
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait(timeout=5)
                        log.seek(0)
                        raise RuntimeError(f"{mode} fixture shutdown stalled:\n{log.read()[-6000:]}")
                if child.returncode:
                    log.seek(0)
                    raise RuntimeError(f"{mode} fixture exited {child.returncode}:\n{log.read()[-6000:]}")
            except Exception as cleanup_error:
                if active_error is None:
                    raise
                active_error.__notes__ = [*getattr(active_error, "__notes__", ()), str(cleanup_error)]


def await_file(path, child, predicate=bool, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            value = path.read_text()
            if predicate(value):
                return value
        if child.poll() is not None:
            raise RuntimeError("fixture exited before readiness")
        time.sleep(.05)
    raise RuntimeError(f"fixture did not reach {path.name} within {timeout}s")


def pairing(name, queue_build, worker_build, root, tools, *, config=None, allow_additive_retry=False):
    with process(queue_build[0], "queue", root / "queue") as queue:
        url = await_file(root / "queue/url", queue)
        with process(worker_build[0], "worker", root / "worker", queue=url, tools=tools,
                     config=config) as worker:
            def ready(value):
                rows = json.loads(value)
                validate_inventory_receipts(rows, allow_additive_retry)
                return sum(row["status"] == 200 for row in rows) >= 2
            rows = json.loads(await_file(root / "queue/receipts.json", worker, ready))
            # The CLI must be able to read host status from the opposite release.
            env = {k: v for k, v in os.environ.items() if not k.startswith("MYCE_")}
            env.update(HOME=str(root / "worker/home"), XDG_CONFIG_HOME=str(root / "worker/home/.config"))
            result = subprocess.run([str(worker_build[1]), "host", "status", "compat-host",
                                     "--queue", url, "--token", "upgrade-fixture"],
                                    env=env, timeout=10, capture_output=True, text=True)
            assert result.stdout, result.stderr
            host = json.loads(result.stdout)
            worker_status, = host["workers"]
            assert worker_status["fresh"] and worker_status["machine"]["id"] == "compat-worker", host
            # The fixture can report a real probe failure. Status still prints
            # the live worker and uses the exit code for its reported health.
            assert result.returncode == {"healthy": 0, "degraded": 3, "unhealthy": 1}[host["state"]], result.stderr
            # Exercise the bounded history API supported by every predecessor.
            # A full-detail projection of all 6,286 jobs competed with large
            # check-ins and exceeded the request deadline under parallel gates.
            # Traverse every page, preserving the retained-history assertion
            # without requiring one unbounded response to finish in ten seconds.
            seen, before = set(), ""
            while True:
                query = urllib.parse.urlencode(dict(jobs="all", limit=1000, before=before, sections="jobs,machines,work"))
                request = urllib.request.Request(url + "/api/status?" + query,
                                                 headers={"Authorization": "Bearer upgrade-fixture"})
                try:
                    with urllib.request.urlopen(request, timeout=10) as response:
                        status = json.load(response)
                except TimeoutError as error:
                    raise RuntimeError(f"history page timed out after {len(seen)} jobs") from error
                page = status["jobs_page"]
                assert page["total"] == 6286, "retained history total changed"
                ids = {job["id"] for job in status["jobs"]}
                assert ids and not seen.intersection(ids), "history page did not advance"
                assert len(ids) == len(status["jobs"]) == page["returned"], "duplicate history jobs"
                seen.update(ids)
                before = page.get("next_before", "")
                if not before:
                    break
            assert len(seen) == 6286, "retained history missing"
            assert len(status["work_curves"]) == 1655, "curves missing"
            machines = status["machines"]
            assert len(machines) == 1 and machines[0]["session"], "worker did not join"
            assert machines[0]["release"]["version"] in (VERSION, OLD_VERSION), "wrong compiled version"
            assert all(row["attempt_protocol"] == "keyed-attempt-v1" for row in rows), "keyed attempts downgraded"
            print(f"upgrade-compat: PASS {name} (max check-in {max(row['bytes'] for row in rows)} bytes)", flush=True)


def report_case_failure(name, error, scratch, logs):
    details = f"upgrade-compat: FAIL {name}\n" + "".join(traceback.format_exception(type(error), error, error.__traceback__))
    print(details, end="", flush=True)
    fixture_logs = "".join(f"\n== {path.relative_to(scratch)} ==\n{path.read_text(errors='replace')}\n"
                           for path in sorted(logs))
    if failure_report := os.environ.get("GATE_FAILURE_REPORT"):
        destination = Path(failure_report).with_name("upgrade-compat-failure.log")
        with destination.open("a") as output:
            output.write(details + fixture_logs)
    else:
        print(fixture_logs, end="", flush=True)


def run(args):
    scratch_parent = REPO / ".gate"
    scratch_parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="upgrade-compat-", dir=scratch_parent) as tmp:
        scratch = Path(tmp)
        baseline = scratch / "previous"
        extract_revision(PREVIOUS, baseline)
        command(["go", "mod", "download"], cwd=baseline)
        previous = binaries(baseline, PREVIOUS, OLD_VERSION)
        source = scratch / "candidate"
        if args.candidate:
            extract_revision(command(["git", "rev-parse", args.candidate + "^{commit}"]), source)
        else:
            source.mkdir()
            for name in SOURCE:
                src = REPO / name
                if src.is_dir():
                    shutil.copytree(src, source / name)
                else:
                    shutil.copy2(src, source / name)
        candidate = binaries(source, candidate_identity(source), VERSION)
        tools = scratch / "tools"
        tools.mkdir()
        # 2,400 executable names repeated through 40 prepared environments, like
        # the incident. Empty executable fixtures are only statted, never run.
        for i in range(2400):
            (tools / f"native-tool-{i:06d}").write_bytes(b"")
            (tools / f"native-tool-{i:06d}").chmod(0o700)
        failures = []
        cases = [
            ("removed reservation commands across versions", lambda: reservation_lists(candidate, previous, scratch)),
            ("candidate queue + previous worker", lambda: pairing("previous worker", candidate, previous, scratch / "old-worker", tools)),
            ("previous queue + candidate worker", lambda: pairing("previous queue", previous, candidate, scratch / "previous-queue", tools, allow_additive_retry=True)),
            # Workers upgrade first. Previous workers can check in for custody,
            # and the queue refuses to give them fresh assignments.
            ("current worker completes previous work", lambda: first_work(previous[0], candidate[0], scratch / "current-work", tools, allow_additive_retry=True)),
            ("previous worker spool", lambda: previous_worker_spool(candidate[0], scratch / "worker-spool")),
            ("saved config downgrade", lambda: downgrade(previous, candidate, scratch, tools)),
            ("worker + current/previous queue restarts", lambda: inventory_restarts(candidate, previous, scratch, tools)),
            ("running legacy checkpoint across queue upgrade", lambda: running_checkpoint_upgrade(candidate, previous, scratch, tools)),
            ("queue rollback preserves decisions and custody", lambda: queue_rollback(candidate, previous, scratch)),
        ]
        if args.case:
            cases = [(name, case) for name, case in cases if args.case in name]
            if not cases:
                raise ValueError("no compatibility case matches --case")
        for name, case in cases:
            prior_logs = set(scratch.rglob("process*.log"))
            try:
                case()
            except Exception as error:
                failures.append(name)
                report_case_failure(name, error, scratch, set(scratch.rglob("process*.log")) - prior_logs)
        if failures:
            raise RuntimeError("failed cases: " + ", ".join(failures))


def reservation_lists(candidate, previous, scratch):
    # The previous CLI can refuse reserve locally with its own retired-feature
    # error. Check the new queue's generic refusal directly.
    for name, queue, cli in (
        ("previous CLI with candidate queue", candidate, previous),
        ("candidate CLI with previous queue", previous, candidate),
    ):
        root = scratch / name.replace(" ", "-")
        with process(queue[0], "queue-reservations", root) as child:
            url = await_file(root / "url", child)
            env = {key: value for key, value in os.environ.items() if not key.startswith("MYCE_")}
            env.update(HOME=str(root / "home"), XDG_CONFIG_HOME=str(root / "home" / ".config"))
            try:
                command([str(cli[1]), "reserve", "list", "--queue", url, "--token", "upgrade-fixture"], env=env)
            except RuntimeError as error:
                message = str(error).lower()
                locally_retired = cli is previous and "reservation_removed" in message
                assert "unknown command" in message or locally_retired, (name, str(error)[-600:])
            else:
                raise AssertionError(f"{name}: myce reserve list was accepted")
            if queue is candidate:
                retired = urllib.request.Request(url + "/api/reservations", headers={"Authorization": "Bearer upgrade-fixture"})
                try:
                    with urllib.request.urlopen(retired, timeout=10):
                        raise AssertionError("candidate queue accepted the retired reservations route")
                except urllib.error.HTTPError as error:
                    with error:
                        assert error.code == 404 and json.load(error)["code"] == "route_unknown", name
                request = urllib.request.Request(url + "/api/status?detail=full", headers={"Authorization": "Bearer upgrade-fixture"})
                with urllib.request.urlopen(request, timeout=10) as response:
                    retained = {r["id"] for r in json.load(response).get("reservations") or []}
                assert {"current", "released"} <= retained, (name, retained)
            print(f"upgrade-compat: PASS {name}", flush=True)


def inventory_restarts(candidate, previous, scratch, tools):
    root = scratch / "inventory-restarts"
    queue_root = root / "queue"
    allow_additive_retry = False

    def accepted_hash_only(value):
        rows = json.loads(value)
        validate_inventory_receipts(rows, allow_additive_retry)
        return len(rows) >= 3 and rows[-1]["hash"] and rows[-1]["inventory_keys"] == 0

    with contextlib.ExitStack() as queues:
        queue = queues.enter_context(process(candidate[0], "queue", queue_root))
        url = await_file(queue_root / "url", queue)
        address = urllib.parse.urlparse(url).netloc
        with process(candidate[0], "worker", root / "worker", queue=url, tools=tools) as worker:
            rows = json.loads(await_file(queue_root / "receipts.json", worker, accepted_hash_only))
            assert rows[0]["inventory_keys"] == 41 and not rows[0]["hash"], "initial request was not legacy full"
            assert rows[0]["protocol"] == "tool-inventory-v1", "queue did not advertise support"
            session, inventory_hash = rows[-1]["session"], rows[-1]["hash"]

            # Keep the worker and its negotiated state alive. Reopen the same
            # disposable queue through production Open, retaining durable fences.
            queues.close()
            queue = queues.enter_context(process(candidate[0], "queue", queue_root, listen=address))
            assert await_file(queue_root / "url", queue) == url

            def refreshed(value):
                rows = json.loads(value)
                if not accepted_hash_only(value):
                    return False
                return (any(row["required"] is True for row in rows)
                        and any(row["inventory_keys"] == 41 and row["hash"] for row in rows))

            rows = json.loads(await_file(queue_root / "receipts.json", worker, refreshed))
            assert rows[0]["hash"] == inventory_hash and rows[0]["inventory_keys"] == 0, "restart did not begin hash-only"
            assert rows[0]["required"] is True, "lost inventory did not request full refresh"
            assert all(row["session"] == session for row in rows), "worker restarted instead of recovering"
            full = next(row for row in rows[1:] if row["inventory_keys"] == 41)
            assert full["status"] == 200 and full["ack_hash"] == inventory_hash and not full["required"], "full refresh not acknowledged"
            assert rows[-1]["inventory_keys"] == 0, "unchanged heartbeats still send full inventory"

            # Reopen the same persisted state with the previous release while
            # the current worker keeps its session and keyed attempt protocol.
            # Both releases share the v3 layout, so rollback needs no conversion.
            queues.close()
            database = queue_root / "state/queue.db"
            before = inspect_queue(candidate[0], queue_root)
            with sqlite3.connect(database) as db:
                marker, = db.execute("SELECT data FROM queue WHERE id=1").fetchone()
                assert json.loads(marker) == "myce-normalized-state-v3", "candidate did not write v3"
            after = inspect_queue(previous[0], queue_root)
            assert before == after, "previous release read different durable jobs, custody or decisions"
            assert len(after["jobs"]) >= 6286 and after["machines"], "rollback fixture lost IDs"
            allow_additive_retry = True
            queue = queues.enter_context(process(previous[0], "queue", queue_root, listen=address))
            assert await_file(queue_root / "url", queue) == url
            rows = json.loads(await_file(queue_root / "receipts.json", worker, refreshed))
            assert all(row["session"] == session and row["attempt_protocol"] == "keyed-attempt-v1"
                       for row in rows), "previous queue changed session or attempt protocol"
    print("upgrade-compat: PASS candidate v3 -> exact previous queue reopen; all IDs/state intact; inventory refresh", flush=True)


def running_checkpoint_upgrade(candidate, previous, scratch, tools):
    root = scratch / "legacy-checkpoint"
    queue_root = root / "queue"
    worker_tools = root / "worker-tools"
    shutil.copytree(tools, worker_tools)
    ps = shutil.which("ps")
    if not ps:
        raise RuntimeError("execution fixture requires ps for custody cleanup")
    (worker_tools / "ps").symlink_to(ps)

    def wait_job(request, condition):
        deadline = time.monotonic() + 25
        while True:
            with urllib.request.urlopen(request, timeout=5) as response:
                job = json.load(response)
            if condition(job):
                return job
            if job["state"] in ("failed", "cancelled") or time.monotonic() >= deadline:
                raise RuntimeError(f"legacy job stopped progressing: {job['state']} attempt {job.get('attempt')}")
            time.sleep(.1)

    with contextlib.ExitStack() as queues:
        queue = queues.enter_context(process(previous[0], "queue-checkpoint-work", queue_root))
        url = await_file(queue_root / "url", queue)
        address = urllib.parse.urlparse(url).netloc
        job_id = (queue_root / "job-id").read_text()
        request = urllib.request.Request(url + "/api/jobs/" + job_id, headers={"Authorization": "Bearer upgrade-fixture"})

        def checkpoint_file(job):
            return queue_root / "checkpoints" / job_id / f"attempt-{job['attempt']}" / "checkpoint.json"

        with process(previous[0], "worker", root / "worker", queue=url, tools=worker_tools) as worker:
            before = wait_job(request, lambda job: job["state"] == "running" and job.get("started_at") and checkpoint_file(job).is_file())
            save = checkpoint_file(before)
            progress = json.loads(save.read_bytes())
            assert progress["value"] == 7, "legacy save was not reached before queue upgrade"
            queues.close()
            queue = queues.enter_context(process(candidate[0], "queue-checkpoint-reopen", queue_root, listen=address))
            assert await_file(queue_root / "url", queue) == url
            await_file(queue_root / "receipts.json", worker,
                       lambda body: any(row["status"] == 200 and row["session"] == before["session"] for row in json.loads(body)))
            after = wait_job(request, lambda job: job["state"] == "running")
            assert after["attempt"] == before["attempt"] and after["session"] == before["session"], "rolling upgrade replaced the legacy attempt"
            (save.parent / "proceed").touch()
            finished = wait_job(request, lambda job: job["state"] == "succeeded" and job.get("release_confirmed"))
            assert finished["attempt"] == before["attempt"] and json.loads(save.read_bytes())["value"] == 8
            # Worker shutdown can interrupt a check-in during the body upload.
            with contextlib.closing(http.client.HTTPConnection(address, timeout=5)) as connection:
                connection.request("POST", "/api/workers/checkin", b"{",
                                   {"Content-Length": "2", "Authorization": "Bearer upgrade-fixture"})
                connection.sock.shutdown(socket.SHUT_WR)
                with connection.getresponse() as response:
                    assert response.status == 400, "fixture accepted an interrupted check-in"
    print("upgrade-compat: PASS previous legacy writer continued on the exact attempt across queue replacement", flush=True)


def validate_inventory_receipts(rows, allow_additive_retry=False):
    refused = [i for i, row in enumerate(rows) if row["status"] != 200]
    if not refused:
        return
    # A queue that still supports the RAM gate may reject only the newly
    # negotiated shadow field. The retry preserves all legacy inputs.
    if allow_additive_retry and refused == [0] and rows[0]["status"] == 400 and rows[0].get("memory_shadow_fields"):
        error = json.loads(rows[0].get("error", "{}"))
        assert error.get("code") == "request_invalid", error
        assert error.get("error") in ("body must be one JSON object with known fields and valid field types", 'json: unknown field "memory_shadow"'), error
        if len(rows) > 1:
            assert not rows[1].get("memory_shadow_fields"), "shadow retry retained rejected field"
            for key in ("session", "attempt_protocol", "hash", "rollback_baseline_sha256",
                        "inventory_probe_fields", "host_ram_gate_fields", "disk_budget_fields", "checkpoint_expiry_fields"):
                assert rows[1].get(key) == rows[0].get(key), "shadow-only retry changed " + key
        return
    # A candidate worker advertises inventory observations before it knows the
    # queue version, including after rollback. The strict predecessor rejects it once;
    # the retry must remove only that field and preserve the complete baseline.
    if allow_additive_retry and refused == [0] and rows[0]["status"] == 400 and rows[0].get("inventory_probe_fields"):
        error = json.loads(rows[0].get("error", "{}"))
        assert error.get("code") == "request_invalid", error
        assert error.get("error") in ("body must be one JSON object with known fields and valid field types", 'json: unknown field "inventory_probe"'), error
        if len(rows) > 1:
            assert not rows[1].get("inventory_probe_fields"), "inventory retry retained rejected field"
            assert not rows[1].get("host_ram_gate_fields"), "inventory retry retained the RAM gate"
            for key in ("session", "attempt_protocol", "hash", "rollback_baseline_sha256", "disk_budget_fields", "checkpoint_expiry_fields"):
                assert rows[1][key] == rows[0][key], "inventory-only retry changed " + key
        return
    # The worker keeps its candidate negotiation across queue replacement. The
    # previous queue strictly rejects newer additive disk-budget/checkpoint-expiry
    # fields; the narrow compatibility path retries once without them. All other
    # refusals, repeated refusals and changed attempt/session/inventory fences fail.
    if allow_additive_retry and refused == [0] and rows[0]["status"] == 400:
        error = json.loads(rows[0].get("error", "{}"))
        fields = ("disk_budget", "scratch", "compiler_warning", "unmanaged_compiler_bytes",
                  "checkpoint_expiry_protocol", "checkpoint_expiry_reports", "host_ram_gate")
        message = error.get("error", "")
        unknown_fields = (message == "body must be one JSON object with known fields and valid field types"
                          or any('unknown field "' + f + '"' in message for f in fields))
        additive = ("disk_budget_fields", "checkpoint_expiry_fields", "host_ram_gate_fields")
        if error.get("code") == "request_invalid" and unknown_fields and any(rows[0].get(f) for f in additive):
            if len(rows) > 1:
                assert not any(rows[1].get(f) for f in additive), "additive retry retained rejected fields"
                for key in ("session", "attempt_protocol", "hash", "rollback_baseline_sha256"):
                    assert rows[1][key] == rows[0][key], "additive retry changed " + key
            return
    raise RuntimeError(f"inventory check-in refused: {rows}")


def queue_rollback(candidate, previous, scratch):
    root = scratch / "queue-rollback"
    database = root / "state/queue.db"
    idle_db = database.with_suffix(".db.idle")

    def phase(binary, mode):
        with process(binary[0], mode, root) as child:
            if child.wait(timeout=20):
                raise RuntimeError(f"{mode} did not preserve decisions and custody")

    def claim_rows():
        assert database.is_file(), "rollback fixture did not create a database"
        with sqlite3.connect(database) as db:
            marker, = db.execute("SELECT data FROM queue WHERE id=1").fetchone()
            assert json.loads(marker) == "myce-normalized-state-v3", "rollback seed did not write v3"
            count, = db.execute(
                "SELECT count(*) FROM queue_state WHERE key GLOB 'file_input_claims/*'"
            ).fetchone()
        return count

    receiver = ("fixture/orch", json.dumps({"url": "https://receiver.invalid/hook", "registered_at": "2026-12-01T00:00:00Z", "version": 1}))

    def receiver_rows():
        with sqlite3.connect(database) as db:
            exists, = db.execute("SELECT count(*) FROM sqlite_master WHERE name='notify_receivers'").fetchone()
            return db.execute("SELECT id, data FROM notify_receivers").fetchall() if exists else None

    # #2739 stopped reading these calibration rows. Keep their bytes for rollback.
    calibration = [
        ("feedback", '{"Platform":"","Pool":"","Family":"","Exact":""}', b"[-0.25]"),
        ("ratio", '{"Platform":"linux/cuda/discrete","Pool":"card","Level":"exact","From":"","Bucket":1}', b"[1.25]"),
    ]

    def check_calibration():
        with sqlite3.connect(database) as db:
            rows = db.execute("SELECT kind, key, data FROM memory_evidence "
                              "WHERE kind IN ('feedback', 'ratio') ORDER BY kind, key").fetchall()
        assert rows == calibration, "rolling upgrade changed stored memory calibration"

    phase(previous, "queue-rollback-claim")
    assert claim_rows() == 1, "predecessor fixture must write keyed claim storage"
    with contextlib.closing(sqlite3.connect(idle_db)) as db, db:
        # Seed the incremental format the previous release's background
        # rebuild produces, so its short-lived rollback helpers start no copy.
        db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        db.execute("VACUUM")
        assert db.execute("PRAGMA auto_vacuum").fetchone() == (2,)
        db.execute("INSERT INTO host_idle_intervals VALUES ('rollback-idle', 1, 2, 'cpu', 'idle', '', 5, '{}')")
    with sqlite3.connect(database) as db:
        db.executemany("INSERT INTO memory_evidence(kind, key, data) VALUES(?, ?, ?)", calibration)
    phase(candidate, "queue-rollback-seed")
    assert claim_rows() == 1, "candidate did not preserve the predecessor claim"
    check_calibration()
    # A receiver registered on the candidate, as its own table row.
    assert receiver_rows() == [], "candidate did not create the receiver table"
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO notify_receivers(id, data) VALUES(?, ?)", receiver)
    phase(previous, "queue-rollback-previous")
    assert claim_rows() == 2, "previous release did not write into the keyed claim layout"
    assert receiver_rows() == [receiver], "previous release dropped a receiver registration"
    check_calibration()
    phase(candidate, "queue-rollback-open")
    assert claim_rows() == 2, "re-upgrade lost a claim row"
    assert receiver_rows() == [receiver], "re-upgrade lost a receiver registration"
    check_calibration()
    print("upgrade-compat: PASS previous claim -> candidate reopen -> exact previous read/write -> "
          "current reopen; decisions, pending custody, claims, file references, receivers, calibration rows and incremental idle history intact", flush=True)


def inspect_queue(binary, root):
    with process(binary, "queue-inspect", root) as child:
        if child.wait(timeout=20):
            raise RuntimeError("queue inspection failed")
    return json.loads((root / "durable-state.json").read_text())



def first_work(queue_binary, worker_binary, root, tools, *, allow_additive_retry=False):
    # Status-only workers never needed a process-table tool. Real command
    # completion must verify process-group release, using the host's real ps.
    worker_tools = root / "worker-tools"
    shutil.copytree(tools, worker_tools)
    ps = shutil.which("ps")
    if not ps:
        raise RuntimeError("execution fixture requires ps for custody cleanup")
    (worker_tools / "ps").symlink_to(ps)
    with process(queue_binary, "queue-work", root / "queue") as queue:
        url = await_file(root / "queue/url", queue)
        job_id = (root / "queue/job-id").read_text()
        with process(worker_binary, "worker", root / "worker", queue=url, tools=worker_tools) as worker:
            request = urllib.request.Request(url + "/api/jobs/" + job_id, headers={"Authorization": "Bearer upgrade-fixture"})
            def offered(value):
                rows = json.loads(value)
                validate_inventory_receipts(rows, allow_additive_retry)
                assert all(row["attempt_protocol"] == "keyed-attempt-v1" for row in rows), rows
                return any(row["status"] == 200 and row["offered"] for row in rows)
            try:
                rows = json.loads(await_file(root / "queue/receipts.json", worker, offered))
            except RuntimeError as error:
                rows = json.loads((root / "queue/receipts.json").read_text())
                with urllib.request.urlopen(request, timeout=10) as response:
                    job = json.load(response)
                detail = {field: job.get(field) for field in ("state", "reason", "diagnostic_code", "blocker")}
                status_request = urllib.request.Request(url + "/api/status", headers={"Authorization": "Bearer upgrade-fixture"})
                with urllib.request.urlopen(status_request, timeout=10) as response:
                    detail["machines"] = json.load(response).get("machines")
                raise RuntimeError(f"{error}; check-ins={len(rows)} recent={rows[-3:]} job={detail}") from error
            deadline = time.monotonic() + 30
            while True:
                with urllib.request.urlopen(request, timeout=10) as response:
                    job = json.load(response)
                if job["state"] in ("succeeded", "failed", "cancelled"):
                    assert job["state"] == "succeeded" and job.get("losses", 0) == 0, job["state"]
                    if job.get("release_confirmed"):
                        break
                if time.monotonic() >= deadline:
                    local = json.loads((root / "worker/worker/state.json").read_text())
                    detail = {field: job.get(field) for field in ("state", "reason", "release_confirmed", "losses", "copies")}
                    attempts = [json.loads((root / "worker/worker" / name).read_text()).get("result")
                                for name in local.get("attempts", [])]
                    raise RuntimeError(f"command did not finish/release: job={detail} attempts={attempts}")
                time.sleep(.2)
            # Queue completion can be visible before the actor consumes its
            # reply and drops local custody. Join that real lifecycle too.
            await_file(root / "worker/worker/state.json", worker,
                       lambda value: not json.loads(value).get("attempts"))
            print("upgrade-compat: PASS adjacent-release command completed with confirmed release", flush=True)



def previous_worker_spool(candidate, root):
    spool = root / "worker"
    spool.mkdir(parents=True)
    (spool / ".myce-format").write_text("v3\n")
    job_id = "a" * 32
    session = "b" * 32
    custodian = "c" * 32
    name = f"state-attempt-{job_id}-1.json"
    envelope = {"session": session, "fresh": False, "offset": 0, "schema_version": 1}
    (spool / "state.json").write_text(json.dumps({**envelope, "attempts": [name]}))
    # The previous worker persisted the whole assigned Job, including this
    # queue-owned diagnostic. A running attempt can keep it until takeover.
    child = {
        **envelope, "custodian": custodian,
        "job": {"id": job_id, "session": session, "machine": "spool-worker", "attempt": 1,
                "state": "running", "admission_wait": {"capture_gaps": 1}},
    }
    (spool / name).write_text(json.dumps(child))
    with process(candidate, "worker-spool", root) as reader:
        reader.wait(timeout=20)
    print("upgrade-compat: PASS previous worker spool reopened with exact attempt custody", flush=True)


def downgrade(previous, candidate, scratch, tools):
    root = scratch / "config"
    root.mkdir()
    with process(candidate[0], "queue", root / "queue") as queue:
        url = await_file(root / "queue/url", queue)
        install_root = root / "install"
        with process(candidate[0], "install", install_root, queue=url) as install:
            install.wait(timeout=30)
        config = (install_root / "config-path").read_text()
        # The previous, unmodified CLI exercises its full strict decoder and
        # installer validation, without running a system service manager.
        env = {k:v for k,v in os.environ.items() if not k.startswith("MYCE_")}
        env["HOME"] = str(install_root)
        install_command = [str(previous[1]), "install", "worker", "--config", config, "--dry-run"]
        config_path = Path(config)
        saved_bytes = config_path.read_bytes()
        saved = json.loads(saved_bytes)
        # The generated unit belongs to a synthetic manager. Give the
        # previous CLI the same inactive service view for plan and preflight.
        manager_dir = install_root / "fixture-manager"
        manager_dir.mkdir()
        systemctl = manager_dir / "systemctl"
        systemctl.write_text(r'''#!/bin/sh
case "$*" in
    "--user show $UPGRADE_FIXTURE_UNIT")
        printf 'FragmentPath=%s\nActiveState=inactive\nSlice=%s\nOOMScoreAdjust=0\n' \
            "$UPGRADE_FIXTURE_SERVICE" "$UPGRADE_FIXTURE_SLICE"
        ;;
    "--user show "*" --property=UnitFileState --value"|"--user show "*" --property=DropInPaths --value") ;;
    "--user is-active --quiet "*) exit 3 ;;
    *) exit 1 ;;
esac
''')
        launchctl = manager_dir / "launchctl"
        launchctl.write_text('#!/bin/sh\n[ "$1" = print ] && exit 113\nexit 1\n')
        # The disposable binaries are ad-hoc signed. Exercise the installer's
        # same-identity check with the synthetic signing evidence used by the
        # onboarding fixtures, without accessing a real signing key.
        codesign = manager_dir / "codesign"
        codesign.write_text("""#!/bin/sh
case "$1" in
  --verify) :;;
  -dv) printf '%s\n' 'Identifier=io.github.1kuna.mycelium' 'Authority=Developer ID Application: synthetic' 'flags=0x10000(runtime)';;
  -dr) printf '%s\n' 'designated => identifier "io.github.1kuna.mycelium" and anchor apple generic and certificate leaf[subject.OU] = "SYNTHETIC"';;
  *) exit 99;;
esac
""")
        for manager in (systemctl, launchctl, codesign):
            manager.chmod(0o700)
        service = Path(saved["service"])
        env.update(PATH=str(manager_dir) + os.pathsep + env["PATH"],
                   UPGRADE_FIXTURE_SERVICE=str(service), UPGRADE_FIXTURE_UNIT=service.name,
                   UPGRADE_FIXTURE_SLICE=saved.get("slice") or "myce.slice")
        command(install_command, env=env, timeout=30)
        restored = json.loads(config_path.read_bytes())
        for field in ("environment_cache_bytes", "file_retention", "log_retention"):
            assert restored[field] == saved[field], f"downgrade changed {field}"
        with process(previous[0], "worker", root / "worker", queue=url, config=config, tools=tools):
            await_file(root / "queue/receipts.json", queue, lambda value: len(json.loads(value)) >= 2)
            rows = json.loads((root / "queue/receipts.json").read_text())
            assert all(row["status"] == 200 for row in rows), rows
        print("upgrade-compat: PASS candidate install -> previous installer -> previous worker", flush=True)



class SuiteDeadline(BaseException):
    pass


class SuiteTerminated(BaseException):
    pass


def suite_deadline(_signal, _frame):
    raise SuiteDeadline("ten-minute compatibility-suite budget exhausted")


def suite_terminated(signum, _frame):
    # BaseException bypasses per-case failure collection and unwinds every owned
    # process context before TemporaryDirectory removes its state.
    raise SuiteTerminated(f"compatibility suite terminated by signal {signum}")


def install_signal_handlers():
    signal.signal(signal.SIGALRM, suite_deadline)
    signal.signal(signal.SIGTERM, suite_terminated)
    signal.signal(signal.SIGHUP, suite_terminated)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["run"])
    parser.add_argument("--candidate", help="Git revision for incident reproduction; default actual checkout bytes")
    parser.add_argument("--case", help="run only cases whose names contain this text")
    parser.add_argument("--previous", help="exact adjacent predecessor commit (requires --old-version)")
    parser.add_argument("--old-version", help="version compiled into --previous")
    args = parser.parse_args()
    if bool(args.previous) != bool(args.old_version):
        parser.error("--previous and --old-version must be supplied together")
    if args.previous:
        PREVIOUS, OLD_VERSION = args.previous, args.old_version
    elif (REPO / ".git").exists():
        OLD_VERSION = command(["git", "describe", "--tags", "--abbrev=0", "--match", "v*", "HEAD^"])
        PREVIOUS = command(["git", "rev-parse", OLD_VERSION + "^{commit}"])
    else:
        parser.error("job sources have no Git history: pass --previous and --old-version")
    # The candidate compiles as a version just after its predecessor.
    core, prerelease, _ = OLD_VERSION.partition("-")
    major_minor, _, patch = core.rpartition(".")
    VERSION = OLD_VERSION + ".candidate" if prerelease else f"{major_minor}.{int(patch) + 1}-candidate"
    install_signal_handlers()
    signal.alarm(600)
    try:
        run(args)
    except (Exception, KeyboardInterrupt, SuiteDeadline, SuiteTerminated) as error:
        print(f"upgrade-compat: {error}", file=sys.stderr)
        sys.exit(1)
