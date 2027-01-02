"""Exercise the release gate locally with a fake toolchain and fleet."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
from textwrap import dedent
import unittest
from unittest.mock import DEFAULT, Mock, patch

spec = importlib.util.spec_from_file_location("deploy", Path(__file__).with_name("v7-deploy.py"))
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)


def fake_publish(cfg, out, version, ledger, target):
    artifacts = [dict(file=name, sha256=digest) for name, digest in target['artifacts'].items()]
    (out / 'release.json').write_text(json.dumps(dict(manifest=dict(version=version, artifacts=artifacts))))


class ReleaseTests(unittest.TestCase):
    def test_skill_refresh_failure_is_nonfatal(self):
        for error in (OSError("cannot start"), subprocess.CalledProcessError(1, ["skill"])):
            with patch.object(deploy, "run", side_effect=error) as run, contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertFalse(deploy.refresh_consumer_skill("release-cli"))
                run.assert_called_once_with("release-cli", "skill", "install")
            self.assertIn("skill refresh failed", err.getvalue())

    @unittest.skipUnless(shutil.which("pwsh"), "requires PowerShell")
    def test_windows_runtime_check_preserves_first_go_failure(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/main-quick.yml").read_text()
        step = workflow.split("- name: Test Windows Job Object custody and default subprocess streams\n", 1)[1]
        body = dedent(step.split("run: |\n", 1)[1].split("\n      - name:", 1)[0])
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "step.ps1"
            script.write_text(
                "$ErrorActionPreference = 'stop'\n"
                "function go {\n"
                "  & $env:FIXTURE_PYTHON -c 'import sys; sys.exit(17 if sys.argv[1] == \"fail\" else 0)' "
                "$(if ($args -contains './v7/runtime') { $env:RUNTIME_RESULT } else { 'pass' })\n"
                "}\n" + body + "\nexit $LASTEXITCODE\n"
            )
            for result, want in (("pass", 0), ("fail", 17)):
                run = subprocess.run(["pwsh", "-NoProfile", "-File", script],
                                     env=dict(os.environ, FIXTURE_PYTHON=sys.executable, RUNTIME_RESULT=result),
                                     capture_output=True, text=True, timeout=20)
                self.assertEqual(run.returncode, want, run.stderr)

    def test_failed_archive_build_removes_partial_temporary_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "build"
            out.mkdir()
            cfg = dict(publisher_sh="sh -c", publisher_dir=str(root), signing_key="unused",
                       public_key=str(root / "public.pem"))
            ledger = root / "ledger"
            ledger.mkdir()

            def interrupted_tar(args, *, check):
                self.assertEqual(args[:2], ["tar", "cf"])
                self.assertEqual(args[-1], "THIRD-PARTY-NOTICES.txt")
                self.assertTrue((Path(args[-2]) / args[-1]).is_file())
                Path(args[2]).write_bytes(b"partial archive")
                raise subprocess.CalledProcessError(1, args)

            with patch.object(deploy.subprocess, "run", side_effect=interrupted_tar):
                with self.assertRaises(subprocess.CalledProcessError):
                    deploy.publish(cfg, out, "v7.0.1", ledger, {})
            self.assertEqual(list(ledger.iterdir()), [])

    def test_resume_after_lost_approval_and_offline_return(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = dict(ledger=tmp, publisher_url="https://example.test")
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
            versions = []
            def build(out, version, targets=deploy.TARGETS):
                versions.append(version)
                (out / "myce-linux-amd64").write_bytes(b"worker")

            def status(*_):
                inv = dict(kind=dict(os="linux", arch="amd64"),
                           binary_sha256=deploy.hashlib.sha256(b"worker").hexdigest(),
                           worker_service="pending: local unit differs from generated unit")
                rows = [dict(id=name, fresh=name=="busy" or len(versions)==3,
                             inventory=inv, release=dict(version=versions[0])) for name in ("busy","away")]
                return dict(queue_release=versions[0], machines=rows)

            lost = subprocess.CalledProcessError(1, ["approve"])
            approve = Mock(side_effect=[lost, "ok", "ok"])
            def run(*args):
                if "--verify-only" not in args:
                    return approve(*args)
            with patch.multiple(deploy, platform=mac, clean_commit=lambda:"commit", on_main=lambda _: True, build=build, sign=DEFAULT,
                                check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT, publish=fake_publish,
                                status=status, run=run, refresh_consumer_skill=DEFAULT) as calls, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaisesRegex(ValueError, "approval unconfirmed"):
                    deploy.deploy(cfg, 1)
                self.assertEqual(deploy.deploy(cfg, 1), 1)
                receipt = Path(tmp) / versions[0] / "receipt.json"
                partial = json.loads(receipt.read_text())
                self.assertTrue(partial["online_converged"])
                self.assertEqual([m["binary"] for m in partial["machines"]], ["current", "offline"])
                self.assertTrue(all(m["service"].startswith("pending") for m in partial["machines"]))
                refresh = calls["refresh_consumer_skill"]
                refresh.assert_not_called()
                refresh.return_value = False
                self.assertEqual(deploy.deploy(cfg, 1), 0)
                refresh.assert_called_once()
                self.assertEqual(json.loads(receipt.read_text())["skill_refresh"], "failed")
                self.assertEqual(len(set(versions)), 1)
                self.assertTrue(json.loads(receipt.read_text())["all_converged"])


    def test_online_approval_without_expiry_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = dict(ledger=tmp, publisher_url='https://example.test')
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = 'Darwin', 'arm64'
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: 'commit', on_main=lambda _: True, build=DEFAULT,
                                sign=DEFAULT, check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT,
                                publish=fake_publish, status=Mock(return_value=dict(queue_release='old')),
                                run=DEFAULT) as calls, contextlib.redirect_stderr(io.StringIO()):
                receipt = dict(queue=dict(version='new', converged_s=1), all_converged=True, machines=[])
                with patch.object(deploy, 'convergence', return_value=receipt):
                    self.assertEqual(deploy.deploy(cfg, 1), 0)
                self.assertEqual(calls['run'].call_count, 3)
                cli = calls['run'].call_args_list[0].args[0]
                calls['run'].assert_called_with(cli, 'skill', 'install')
                self.assertEqual(receipt['skill_refresh'], 'ok')
                self.assertIn('--verify-only', calls['run'].call_args_list[0].args)
                self.assertNotIn('--verify-only', calls['run'].call_args_list[1].args)

    def test_publisher_reuses_original_bytes_after_lost_reply(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "build"
            out.mkdir()
            cfg = dict(publisher_sh="sh -c", publisher_dir=str(root), signing_key="unused",
                       public_key=str(root / "public.pem"))
            (root / "public.pem").write_text("public")
            for osname, arch, _ in deploy.TARGETS:
                binary = out / f"myce-{osname}-{arch}"
                binary.write_text('#!/bin/sh\necho signed > "$4/release.json"\n')
                binary.chmod(0o755)
            deploy.publish(cfg, out, "v7.0.1", root, {})
            (out / "myce-linux-amd64").write_text("different")
            deploy.publish(cfg, out, "v7.0.1", root, {})
            self.assertEqual((out / "release.json").read_text(), "signed\n")
            self.assertNotEqual((root / "v7.0.1/myce-linux-amd64").read_text(), "different")
            self.assertFalse(list(root.glob(".v7.0.1.*")))

    def test_release_checks_fail_on_any_missing_pass(self):
        for failure in ("vet", "test", "no-tests", "skipped", "none"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                tool = Path(tmp) / "go"
                tool.write_text("""#!/bin/sh
case "$1" in
    env) echo "$PWD" ;;
    vet|test)
        echo "go $*"
        if [ "$1" = "$FAIL_STEP" ]; then exit 7; fi
        if [ "$1" = test ]; then
            case "$FAIL_STEP" in
                no-tests) echo '? mycelium/v7/pour [no test files]' ;;
                skipped)
                    echo '{"Action":"skip","Package":"mycelium/v7/pour","Test":"TestOnly"}'
                    echo '{"Action":"pass","Package":"mycelium/v7/pour"}' ;;
                none)
                    echo '{"Action":"pass","Package":"mycelium/v7/pour","Test":"TestOnly"}'
                    echo '{"Action":"pass","Package":"mycelium/v7/pour"}' ;;
            esac
        fi ;;
    *) exit 2 ;;
esac
""")
                tool.chmod(0o755)
                env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], FAIL_STEP=failure)
                gate = subprocess.run(["bash", Path(__file__).with_name("gate-checks.sh"), "release", "./v7/pour"],
                                      env=env, capture_output=True, text=True)
                self.assertEqual(gate.returncode == 0, failure == "none", gate.stderr)
                if failure in ("no-tests", "skipped"):
                    self.assertIn("requires a passing package", gate.stderr)

    def test_release_shards_run_every_test_once(self):
        names = [f"Test{i}" for i in range(7)]
        with tempfile.TemporaryDirectory() as tmp:
            tool, ran = Path(tmp) / "go", Path(tmp) / "ran"
            tool.write_text("""#!/bin/sh
case "$*" in
    env*) echo "$PWD" ;;
    *-list*) printf '%s\\n' $NAMES 'ok mycelium/v7/pour 0.1s' ;;
    *)
        while [ "$1" != -run ]; do shift; done
        echo "$2" >> "$RAN"
        echo '{"Action":"pass","Package":"mycelium/v7/pour","Test":"TestOnly"}'
        echo '{"Action":"pass","Package":"mycelium/v7/pour"}' ;;
esac
""")
            tool.chmod(0o755)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], NAMES=" ".join(names), RAN=str(ran))
            for shard in ("1/3", "2/3", "3/3"):
                subprocess.run(["bash", Path(__file__).with_name("gate-checks.sh"), "release", "--shard", shard,
                                "./v7/pour"], env=env, check=True, capture_output=True)
            shards = [line.removeprefix("^(").removesuffix(")$").split("|") for line in ran.read_text().splitlines()]
            self.assertEqual([len(shard) for shard in shards], [3, 2, 2])
            self.assertEqual(sorted(sum(shards, [])), names)

    def parse_gate_events(self, events, *args, expected_report=""):
        parser = Path(__file__).with_name("gate-test-output.py")
        # The enclosing fleet gate keeps its own report for real failures.
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "failures.txt"
            proof = subprocess.run([sys.executable, parser, *args],
                                   input="".join(json.dumps(e) + "\n" for e in events),
                                   env=dict(os.environ, GATE_FAILURE_REPORT=str(report)),
                                   text=True, capture_output=True)
            self.assertTrue(report.is_file(), proof.stderr)
            self.assertEqual(report.read_text(), expected_report, proof.stderr)
            return proof

    def test_release_requires_each_package_to_pass(self):
        events = []
        for name, expected in (("pour", 1), ("wsl", 0)):
            event = {"Action": "pass", "Package": "mycelium/v7/" + name}
            events.extend([dict(event, Test="TestFixture"), event])
            proof = self.parse_gate_events(events, "./v7/pour", "./v7/wsl")
            self.assertEqual(proof.returncode, expected, proof.stderr)

    def test_common_pass_cannot_substitute_for_linux_test(self):
        package = {"Action": "pass", "Package": "mycelium/v7/probe"}
        for linux, common, expected in (("skip", "pass", 1), ("pass", "pass", 0), ("pass", "fail", 1)):
            events = [dict(package, Test="TestFloor", Action=common),
                      dict(package, Test="TestLinuxPressureNotification", Action=linux), package]
            report = "mycelium/v7/probe: failed (TestFloor)\n" if common == "fail" else ""
            proof = self.parse_gate_events(events, "./v7/probe", "--linux-tests", "host_linux_test.go",
                                           "TestLinuxPressureNotification", expected_report=report)
            self.assertEqual(proof.returncode, expected, proof.stderr)
            if linux == "skip":
                self.assertIn("Linux-only files host_linux_test.go", proof.stderr)

    def test_release_needs_passing_ci_before_publication(self):
        for conclusion, code in (("success", 0), ("failure", 0), ("success", 1)):
            with self.subTest(conclusion=conclusion, code=code), tempfile.TemporaryDirectory() as tmp:
                evidence = {"headSha": "commit", "status": "completed", "conclusion": conclusion, "jobs": [
                    {"name": name, "status": "completed", "conclusion": conclusion} for name in deploy.RELEASE_JOBS]}
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                down = Mock(side_effect=AssertionError("queue contacted before publishing"))
                with patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, prove=DEFAULT,
                                    clean_commit=Mock(return_value="commit"), on_main=lambda _: True, status=down,
                                    run=Mock(side_effect=['[{"databaseId": 7}]', json.dumps(evidence)]),
                                    publish=Mock(side_effect=RuntimeError("published"))), \
                        patch.object(deploy.subprocess, "run", Mock(return_value=Mock(returncode=code))) as gate, \
                        contextlib.redirect_stderr(io.StringIO()):
                    error = "failed on this Mac" if code else "published" if conclusion == "success" else "no passing release"
                    with self.assertRaisesRegex(RuntimeError if error == "published" else ValueError, error):
                        deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)
                self.assertEqual(gate.call_args.args[0], ["bash", "scripts/gate.sh", "release-real-mac"])

    def test_release_needs_a_spare_mac_that_passed(self):
        passed, away = "echo '--- PASS: TestCandidate'", "exit 255"
        for first, second, error in ((passed, passed, None), (passed, away, None), (away, away, "no spare Mac"),
                                     (passed, "exit 1", "failed on a spare Mac"), ("true", away, "no spare Mac")):
            with self.subTest(first=first, second=second), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp)
                (out / "myce-darwin-arm64").touch()
                ssh = out / "ssh"
                ssh.write_text(f'#!/bin/sh\ncat >/dev/null\ncase "$*" in *first*) {first} ;; *) {second} ;; esac\n')
                ssh.chmod(0o755)
                path = tmp + os.pathsep + os.environ["PATH"]
                with patch.object(deploy, "run"), patch.dict(os.environ, PATH=path), \
                        self.assertRaisesRegex(ValueError, error) if error else contextlib.nullcontext():
                    deploy.prove(dict(spare_macs=["first", "second"]), out, out / "prove.log")

    def test_prepare_publishes_and_verifies_without_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
            unavailable = Mock(side_effect=AssertionError("contacted queue"))
            verifier = Mock()
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: "commit", on_main=lambda _: True, build=DEFAULT,
                                sign=DEFAULT, check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT, publish=fake_publish,
                                status=unavailable, run=verifier), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(deploy.deploy(dict(ledger=tmp, publisher_url="https://example.test"),
                                               1, prepare_only=True), 0)
            verifier.assert_called_once()
            self.assertIn("--verify-only", verifier.call_args.args)
            intent = json.loads((Path(tmp) / "commit.json").read_text())
            self.assertTrue(intent["published"])
            self.assertNotIn("roster", intent)

    def test_ci_evidence_requires_matching_commit_and_passing_jobs(self):
        def reply(head="commit", status="completed", conclusion="success", names=deploy.RELEASE_JOBS, run="completed",
                  outcome=""):
            return ['[{"databaseId": 7}]', json.dumps({"headSha": head, "status": run, "conclusion": outcome, "jobs": [
                {"name": name, "status": status, "conclusion": conclusion} for name in names]})]

        # A failed need skips the release job; a renamed job never appears.
        # Main drops a waiting run when a newer commit lands.
        with patch.object(deploy, "run", side_effect=reply(run="in_progress")) as run:
            deploy.check_ci("commit", io.StringIO(), 0)
        self.assertEqual(run.call_args_list[0].args[5:13],
                         ("--workflow", "main-quick.yml", "--event", "push", "--branch", "main", "--commit", "commit"))
        for bad, error in ((reply(head="other"), "not for"), (reply(conclusion="skipped"), "no passing"),
                           (reply(conclusion="failure"), "no passing"),
                           (reply(names=["windows-commands"]), "no passing"),
                           (reply(names=[], outcome="cancelled"), "deploy a newer commit")):
            with patch.object(deploy, "run", side_effect=bad) as run, \
                    self.assertRaisesRegex(ValueError, error):
                deploy.check_ci("commit", io.StringIO(), float("inf"))
            self.assertEqual(run.call_count, 2)
        replies = [*reply(names=["windows-commands"], run="in_progress"),
                   *reply(status="in_progress", conclusion="", run="in_progress"), *reply(outcome="failure")]
        with patch.object(deploy, "run", side_effect=replies) as run, patch.object(deploy.time, "sleep") as sleep:
            deploy.check_ci("commit", io.StringIO(), float("inf"))
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(run.call_count, 6)
        with patch.object(deploy, "run", side_effect=["[]", '[{"workflow_runs": []}]']), \
                self.assertRaisesRegex(ValueError, "never started"):
            deploy.check_ci("commit", io.StringIO(), 0)

    def test_manual_ci_fallback_checks_repository_workflow_and_jobs(self):
        repo = {"full_name": "1kuna/mycelium"}
        manual = dict(id=8, run_number=8, head_sha="commit", event="workflow_dispatch",
                      path=".github/workflows/main-quick.yml", repository=repo, head_repository=repo)
        jobs = [{"name": name, "status": "completed", "conclusion": "success"} for name in deploy.RELEASE_JOBS]
        passed = json.dumps(dict(headSha="commit", status="in_progress", conclusion=None, jobs=jobs))

        def listing(*runs):
            return json.dumps([{"workflow_runs": runs}])

        for on_main in (True, False):
            out = io.StringIO()
            replies = ["[]", listing(manual), passed, "[]"] if on_main else [listing(manual), passed]
            with self.subTest(on_main=on_main), patch.object(deploy, "run", side_effect=replies) as run:
                deploy.check_ci("commit", out, 0, on_main)
            query = run.call_args_list[int(on_main)].args
            self.assertIn("repos/1kuna/mycelium/actions/workflows/main-quick.yml/runs", query)
            self.assertIn("event=workflow_dispatch", query)
            self.assertIn("head_sha=commit", query)
            self.assertIn("run 8", out.getvalue())

        for changes in (dict(head_sha="other"), dict(path=".github/workflows/other.yml"),
                        dict(repository={"full_name": "fork/mycelium"}),
                        dict(head_repository={"full_name": "fork/mycelium"})):
            with self.subTest(changes=changes), patch.object(deploy, "run", side_effect=["[]", listing(dict(manual, **changes))]), \
                    self.assertRaisesRegex(ValueError, "never started"):
                deploy.check_ci("commit", io.StringIO(), 0)
        incomplete = json.dumps(dict(headSha="commit", status="completed", conclusion="success", jobs=jobs[:1]))
        with patch.object(deploy, "run", side_effect=["[]", listing(manual), incomplete, "[]"]), \
                self.assertRaisesRegex(ValueError, "no passing"):
            deploy.check_ci("commit", io.StringIO(), 0)
        push = '[{"databaseId": 7}]'
        failed = json.dumps(dict(headSha="commit", status="completed", conclusion="failure", jobs=[]))
        with patch.object(deploy, "run", side_effect=["[]", listing(manual), passed, push, push, failed]), \
                self.assertRaisesRegex(ValueError, "run 7"):
            deploy.check_ci("commit", io.StringIO(), 0)

    def test_bad_manual_ci_run_waits_for_the_main_push(self):
        push = '[{"databaseId": 7}]'
        jobs = [{"name": name, "status": "completed", "conclusion": "success"} for name in deploy.RELEASE_JOBS]
        passed = json.dumps(dict(headSha="commit", status="completed", conclusion="success", jobs=jobs))
        for outcome in ("failure", "cancelled"):
            bad_manual = json.dumps(dict(headSha="commit", status="completed", conclusion=outcome, jobs=[]))
            for recheck in (push, "[]"):
                with self.subTest(outcome=outcome, recheck=recheck):
                    out = io.StringIO()
                    replies = ["[]", bad_manual, recheck, push, passed]
                    with patch.object(deploy, "manual_ci_run", return_value=8) as manual, \
                            patch.object(deploy, "run", side_effect=replies) as run, \
                            patch.object(deploy.time, "sleep") as sleep:
                        deploy.check_ci("commit", out, float("inf"))
                    manual.assert_called_once_with("commit")
                    self.assertEqual(sleep.call_count, int(recheck == "[]"))
                    self.assertEqual(run.call_args.args[5:7], ("7", "--json"))
                    self.assertIn("run 7", out.getvalue())

    def test_a_release_branch_must_contain_the_live_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            def git(*args):
                return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.test", *args], cwd=tmp,
                                      check=True, text=True, capture_output=True).stdout.strip()

            def commit(name, *parent):
                git("checkout", "-q", *(["--detach", *parent] if parent else ["--orphan", "main"]))
                git("commit", "-q", "--allow-empty", "-m", name)
                return git("rev-parse", "HEAD")

            git("init", "-q")
            live = commit("live")
            newer = commit("newer", live)
            git("branch", "-f", "main", newer)
            git("remote", "add", "origin", tmp)
            branch = commit("fixes on the live version", live)
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
            cfg = dict(publisher_url="https://example.test")
            here = os.getcwd()
            self.addCleanup(os.chdir, here)
            os.chdir(tmp)
            real = deploy.run
            for head, running, main, error in (
                    (branch, f"v7.0.1-g{live[:9]}", False, None), (branch, f"v7.0.2-g{newer[:9]}", False, "does not contain"),
                    (branch, "v7.0.3-g0123456789", False, "cannot compare"), (branch, None, False, "cannot compare"),
                    (newer, f"v7.0.4-g{branch[:9]}", True, None)):
                approved = []

                def run(*args, **kw):
                    if args[0] == "git":
                        return real(*args, **kw)
                    approved.extend(["approved"] if "approve" in args and "--verify-only" not in args else [])

                with self.subTest(running=running), tempfile.TemporaryDirectory() as ledger, \
                        patch.multiple(deploy, platform=mac, clean_commit=lambda: head, build=DEFAULT, sign=DEFAULT,
                                       check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT, publish=fake_publish,
                                       status=Mock(return_value=dict(queue_release=running)), run=run,
                                       convergence=Mock(return_value=dict(queue=dict(version="new", converged_s=1),
                                                                          all_converged=True, machines=[]))) as calls, \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaisesRegex(ValueError, error) if error else contextlib.nullcontext():
                        self.assertEqual(deploy.deploy(dict(cfg, ledger=ledger), 1), 0)
                    self.assertEqual(calls["check_ci"].call_args.args[3], main)
                    self.assertEqual(approved, [] if error else ["approved"])

    def test_failed_ledger_sync_removes_temporary_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "receipt.json"
            deploy.save(path, {"version": "previous"})
            with patch.object(deploy.os, "fsync", side_effect=OSError("write failed")):
                with self.assertRaisesRegex(OSError, "write failed"):
                    deploy.save(path, {"version": "next"})
            self.assertEqual(json.loads(path.read_text()), {"version": "previous"})
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_convergence_requires_one_complete_snapshot(self):
        def snapshot(*machines):
            return {"queue_release": "new",
                    "hyphas": [{"id": name, "state": "idle", "version": "new"} for name in machines],
                    "machines": [{"id": name, "fresh": True, "silent": False, "inventory": {
                        "kind": {"os": "linux", "arch": "amd64"}, "binary_sha256": "verified"}} for name in machines]}

        # One worker's ID is also the name of the queue field in the receipt.
        stale = snapshot("queue", "first")
        stale["hyphas"][0]["state"] = "silent"
        stale["machines"][0].update(fresh=False, silent=True)
        off = snapshot("queue", "first")
        off["hyphas"][0]["state"] = "off"
        off["machines"][0].update(fresh=False, silent=True)
        wrong = snapshot("queue", "first")
        wrong["machines"][0]["inventory"]["binary_sha256"] = "wrong"
        reads = [snapshot("first"), snapshot("queue"), None, stale, off, wrong, snapshot("queue", "first")]
        with patch.object(deploy, "status", side_effect=reads) as status, patch.object(deploy.time, "sleep"):
            receipt = deploy.convergence("cli", [], "new", {"queue", "first"}, 0, float("inf"),
                                         roster={}, artifacts={"myce-linux-amd64": "verified"})
        self.assertEqual(status.call_count, len(reads))
        self.assertTrue(receipt["all_converged"])
        self.assertEqual([m["version"] for m in receipt["machines"]], ["new", "new"])


class MacJobPoolInstallTests(unittest.TestCase):
    def test_first_install_publishes_never_leased_accounts(self):
        with tempfile.TemporaryDirectory() as tmp:
            script, release, support, env = self.install_fixture(Path(tmp))
            command = ["bash", script, release, "worker", "1"]
            first = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertEqual(first.returncode, 0, first.stderr)
            uid = (Path(tmp) / "uid").read_text()
            self.assertEqual((support / "job-pool").read_text(), uid + "\n")
            self.assertEqual((support / "job-helper").read_bytes(), release.read_bytes())
            self.assertTrue((support / "job-leases").is_dir())
            repeat = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertEqual(repeat.returncode, 0, repeat.stderr)
            self.assertEqual((support / "job-pool").read_text(), uid + "\n")

    def test_install_refuses_to_recreate_a_missing_roster_with_lease_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            script, release, support, env = self.install_fixture(Path(tmp))
            (support / "job-leases").mkdir(parents=True)
            (support / "job-leases" / "1073741824.lock").touch()
            installed = subprocess.run(["bash", script, release, "worker", "1"], env=env, text=True, capture_output=True)
            self.assertNotEqual(installed.returncode, 0)
            self.assertIn("restore the roster", installed.stderr)
            self.assertFalse((Path(tmp) / "uid").exists())
            self.assertFalse((support / "job-pool").exists())

    def test_refresh_refuses_pending_rotation_and_provisions_scheduler_policy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script, release, support, env = self.install_fixture(root)
            support.mkdir(mode=0o755)
            roster = support / "job-pool"
            roster.write_text("1108937890\n1108937891\n")
            ledger = support / "job-retirements"
            ledger.write_text(json.dumps({"Pending": {"UID": 1108937890, "Replacement": 1073741824}}))
            command = ["bash", script, "--refresh-helper", release]
            names = ["_myce_job_rotate_1_a", "_myce_job_rotate_1_b",
                     "_myce_job_rotate_2_a", "_myce_job_rotate_2_b"]
            installed = support / "job-helper"
            installed.write_text("previous helper")
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("rotation is pending", refresh.stderr)
            self.assertEqual(installed.read_text(), "previous helper")
            # Check the publication guard itself, which holds the rotation lock.
            publish = ["bash", script, "--publish-verified-helper", release]
            refresh = subprocess.run(publish, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("rotation is pending", refresh.stderr)
            self.assertEqual(installed.read_text(), "previous helper")
            ledger.write_text(json.dumps({"Pending": None}))
            policy = support / "job-scheduler-policy"
            at_deny = root / "at" / "at.deny"
            incomplete = "\n".join(["other-denied-user", *names])
            at_deny.write_text(incomplete)
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("unterminated at deny entry", refresh.stderr)
            self.assertEqual(at_deny.read_text(), incomplete)
            self.assertFalse(policy.exists())
            self.assertEqual(installed.read_text(), "previous helper")

            at_deny.write_text(incomplete + "\n")
            for _ in range(2):
                refresh = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertEqual(refresh.returncode, 0, refresh.stderr)
            self.assertEqual(policy.read_text().splitlines(), names)
            self.assertEqual((root / "at" / "cron.deny").read_text().split(), names)
            self.assertEqual(at_deny.read_text().split(), ["other-denied-user", *names])
            self.assertEqual(roster.read_text(), "1108937890\n1108937891\n")

            (root / "at" / "cron.allow").write_text(names[0] + "\n")
            release.write_text("replacement must not be installed\n")
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("cron allow list", refresh.stderr)
            self.assertNotEqual((support / "job-helper").read_bytes(), release.read_bytes())

    def install_fixture(self, root):
        source = Path(__file__).resolve().parent.parent / "v7/machine/macos-job-pool.sh"
        support = root / "support"
        tools = root / "tools"
        tools.mkdir()
        (root / "at").mkdir()
        (root / "at" / "jobs").mkdir()
        tool = tools / "tool"
        tool.write_text(f"#!{sys.executable}\n" + '''
import json
import os
import shutil
import stat
import sqlite3
import sys
from pathlib import Path

name = Path(sys.argv[0]).name
args = sys.argv[1:]
uid = Path(os.environ["MYCE_INSTALL_FIXTURE"]) / "uid"
if name == "uname":
    print("Darwin")
elif name == "dscl":
    key = args[-1]
    if key == "PrimaryGroupID":
        print("PrimaryGroupID: 250")
    elif key == "UniqueID":
        if not uid.exists():
            sys.exit(1)
        print("UniqueID:", uid.read_text())
    elif key == "NFSHomeDirectory":
        print("NFSHomeDirectory: /var/empty")
    elif key == "UserShell":
        print("UserShell: /usr/bin/false")
    elif key == "AuthenticationAuthority":
        print("No such key: AuthenticationAuthority")
    else:
        sys.exit(2)
elif name == "dsimport":
    uid.write_text(Path(args[0]).read_text().splitlines()[1].split(":")[2])
elif name == "id":
    if args[-1] == "worker":
        print("501")
    elif args[0] == "-u":
        print(uid.read_text())
    else:
        print({"-un": "_myce_job_slot_1", "-g": "250", "-Gn": "_mycelium_jobs"}[args[0]])
elif name == "install":
    dst = Path(args[-1])
    if "-d" in args:
        dst.mkdir(parents=True, exist_ok=True)
    else:
        shutil.copyfile(args[-2], dst)
    dst.chmod(int(args[args.index("-m")+1], 8))
elif name == "find" and args[0] != "-x":
    for entry in Path(args[0]).iterdir():
        print(entry)
        break
elif name == "plutil":
    pending = json.loads(Path(args[-1]).read_text())["Pending"]
    print(("(any)" if pending is None else "dictionary") if args[0] == "-type" else pending["Replacement"])
elif name == "stat":
    if len(args) != 3 or args[:2] != ["-f", "%Lp"]:
        sys.exit(2)
    print(format(stat.S_IMODE(Path(args[2]).stat().st_mode), "o"))
''')
        tool.chmod(0o700)
        script = source.read_text()
        shims = ["/usr/bin/codesign", "/usr/bin/id", "/usr/bin/dscl", "/usr/bin/dsimport",
                 "/usr/bin/find", "/usr/bin/install", "/usr/sbin/chown", "/usr/sbin/dseditgroup"]
        if sys.platform != "darwin":
            shims.extend(["/usr/bin/plutil", "/usr/bin/stat"])
        for path in shims:
            shim = tools / Path(path).name
            shim.symlink_to(tool)
            script = script.replace(path, shlex.quote(str(shim)))
        (tools / "uname").symlink_to(tool)
        script = (script.replace('"$EUID"', '"0"')
                  .replace("'/Library/Application Support/Mycelium'", shlex.quote(str(support)))
                  .replace("/private/var/tmp/myce-job-import.", str(root / "import."))
                  .replace("/var/at/", str(root / "at") + "/"))
        fixture = root / "install.sh"
        fixture.write_text(script)
        release = root / "myce"
        release.write_text('#!/bin/sh\necho "first roster must not run retirement" >&2\nexit 77\n')
        release.chmod(0o700)
        env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"], MYCE_INSTALL_FIXTURE=str(root))
        return fixture, release, support, env


if __name__ == "__main__":
    unittest.main()
