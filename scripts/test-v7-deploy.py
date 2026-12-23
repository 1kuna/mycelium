"""Exercise the release gate locally with a fake toolchain and fleet."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shlex
import stat
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import DEFAULT, Mock, patch

spec = importlib.util.spec_from_file_location("deploy", Path(__file__).with_name("v7-deploy.py"))
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)


def fake_publish(cfg, out, version, ledger, target):
    artifacts = [dict(file=name, sha256=digest) for name, digest in target['artifacts'].items()]
    (out / 'release.json').write_text(json.dumps(dict(manifest=dict(version=version, artifacts=artifacts))))


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        # These releases use made-up commits, which have no time in git.
        fixed = patch.object(deploy, "release_version", lambda commit: "v7.0.20261222231500-g" + commit)
        fixed.start()
        self.addCleanup(fixed.stop)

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
                           worker_service="pending: Delegate=memory cpu -> Delegate=memory cpu io")
                rows = [dict(id=name, fresh=name=="busy" or len(versions)==3,
                             inventory=inv, release=dict(version=versions[0])) for name in ("busy","away")]
                return dict(queue_release=versions[0], machines=rows)

            lost = subprocess.CalledProcessError(1, ["approve"])
            approve = Mock(side_effect=[lost, "ok", "ok"])
            def run(*args):
                if "--verify-only" not in args:
                    return approve(*args)
            with patch.multiple(deploy, platform=mac, clean_commit=lambda:"commit", build=build, sign=DEFAULT,
                                check_release=Mock(return_value=[]), publish=fake_publish,
                                selection=Mock(return_value=dict(darwin=[],linux={},windows=[])),
                                status=status, run=run), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaisesRegex(ValueError, "approval unconfirmed"):
                    deploy.deploy(cfg, 1)
                self.assertEqual(deploy.deploy(cfg, 1), 1)
                receipt = Path(tmp) / versions[0] / "receipt.json"
                partial = json.loads(receipt.read_text())
                self.assertTrue(partial["online_converged"])
                self.assertEqual([m["binary"] for m in partial["machines"]], ["current", "offline"])
                self.assertTrue(all(m["service"].startswith("pending") for m in partial["machines"]))
                self.assertEqual(deploy.deploy(cfg, 1), 0)
                self.assertEqual(len(set(versions)), 1)
                self.assertTrue(json.loads(receipt.read_text())["all_converged"])
                self.assertTrue(all("--standalone-only" in call.args for call in approve.call_args_list))


    def test_offline_queue_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'retired.json').touch()
            (root / 'projection').mkdir()
            with sqlite3.connect(root / 'projection' / 'projection.db') as conn:
                conn.executescript("CREATE TABLE active(gen,singleton); INSERT INTO active VALUES(1,1); "
                                   "CREATE TABLE generations(id,root); INSERT INTO generations VALUES(1,'old');")
            binary = root / 'myce'
            events = root / 'events'
            binary.write_text('#!/bin/sh\necho \'{"version":"old"}\'\n')
            binary.chmod(0o755)
            candidate = b"""#!/bin/sh
if test "$1" = version; then echo '{"version":"new"}'; exit 0; fi
test "$1 $2 $3" = "queue upgrade --apply" || exit 4
test -x "$4/myce" || exit 5
cat >/dev/null
cat "$4/result" >> "$4/events"
if test "$(cat "$4/result")" -eq 0 || test "$(cat "$4/result")" -eq 7; then
  python3 - "$4/projection/projection.db" <<'PYTHON'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as conn:
    conn.execute("UPDATE generations SET root='new'")
PYTHON
fi
exit "$(cat "$4/result")"
"""
            def service(action):
                return ['sh', '-c', 'echo "$1" >> "$2"', 'sh', action, str(events)]
            remote = Path('~') / os.path.relpath(root, Path.home())
            spec = dict(shell='sh -c', member=str(remote), binary=str(remote / 'myce'), artifact='myce-linux-amd64',
                        stop=service('stop'), start=service('start'))
            target = dict(upgrade_from='old', version='new', publisher='https://example.test',
                          artifacts={spec['artifact']: deploy.hashlib.sha256(candidate).hexdigest()})
            (root / spec['artifact']).write_bytes(candidate)
            (root / 'release.json').write_text('{}')

            def run(code):
                (root / 'result').write_text(str(code) + '\n')
                deploy.upgrade_queue(dict(queue_upgrade=spec), root, target)

            with self.assertRaises(subprocess.CalledProcessError):
                run(1)
            self.assertIn('old', binary.read_text())
            self.assertFalse((root / 'myce.before-upgrade').exists())
            run(7)  # publication succeeded, then the process died
            run(0)  # lost start acknowledgment
            self.assertEqual(binary.read_bytes(), candidate)
            self.assertFalse((root / 'myce.before-upgrade').exists())
            self.assertEqual(events.read_text().splitlines(),
                             ['stop', '1', 'start', 'stop', '7', 'start', 'start'])

            # Lose the remote driver after the child exits, before finally.
            # A reboot must select the matching binary without the driver.
            script = Path(__file__).with_name('v7-queue-upgrade.py').read_text()
            interrupt = """
real_run = subprocess.run
def run(*args, **kwargs):
    result = real_run(*args, **kwargs)
    if os.environ['CRASH_AT'] in args[0]:
        os._exit(19)
    return result
subprocess.run = run
"""
            script = script.replace("if __name__ == '__main__':", interrupt + "\nif __name__ == '__main__':")
            request = dict(previous='old', version='new', digest=target['artifacts'][spec['artifact']])
            header = json.dumps(dict(config=spec, request=request)).encode() + b'\n'
            for phase, code, expected in [('stop', 0, 'old'), ('--apply', 1, 'old'), ('--apply', 7, 'new')]:
                events.unlink(missing_ok=True)
                with sqlite3.connect(root / 'projection' / 'projection.db') as conn:
                    conn.execute("UPDATE generations SET root='old'")
                binary.unlink()
                binary.write_text('#!/bin/sh\necho \'{"version":"old"}\'\n')
                binary.chmod(0o755)
                (root / 'result').write_text(str(code) + '\n')
                child = subprocess.run([sys.executable, '-c', script], input=header + candidate,
                                       env=dict(os.environ, CRASH_AT=phase), capture_output=True)
                self.assertEqual(child.returncode, 19, child.stderr)
                # The independent guard must have started the service before
                # a retry or any manual invocation of the binary.
                steps = ['stop', 'start'] if phase == 'stop' else ['stop', str(code), 'start']
                self.assertEqual(events.read_text().splitlines(), steps, child.stderr)
                self.assertNotIn('MYCE_UPGRADE_LOCK', binary.read_text())
                self.assertEqual(json.loads(subprocess.check_output([binary, 'version']))['version'], expected)

    def test_online_approval_without_expiry_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = dict(ledger=tmp, publisher_url='https://example.test')
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = 'Darwin', 'arm64'
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: 'commit', build=DEFAULT,
                                sign=DEFAULT, running_release=lambda _: 'old', check_release=Mock(return_value=[]),
                                publish=fake_publish, status=Mock(return_value=dict(queue_release='old')),
                                run=DEFAULT, upgrade_queue=DEFAULT) as calls, contextlib.redirect_stderr(io.StringIO()):
                receipt = dict(queue=dict(version='new', converged_s=1), all_converged=True, machines=[])
                with patch.object(deploy, 'convergence', return_value=receipt):
                    self.assertEqual(deploy.deploy(cfg, 1), 0)
                self.assertEqual(calls['run'].call_count, 2)
                self.assertIn('--verify-only', calls['run'].call_args_list[0].args)
                self.assertIn('--standalone-only', calls['run'].call_args_list[1].args)
                calls['upgrade_queue'].assert_not_called()

    def test_resume_upgrade_without_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = dict(ledger=tmp, publisher_url='https://example.test', queue_upgrade={'member': 'test'})
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = 'Darwin', 'arm64'
            status = Mock(side_effect=[dict(queue_release='old', machines=[dict(id='busy', fresh=True)])])
            upgrade = Mock(side_effect=[subprocess.CalledProcessError(1, ['upgrade']), None])
            convergence = Mock(return_value=dict(queue=dict(version='new', converged_s=1), machines=[],
                                                 all_converged=True))
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: 'commit', build=DEFAULT, sign=DEFAULT,
                                running_release=lambda _: 'old', check_release=Mock(return_value=[]),
                                publish=fake_publish, status=status, upgrade_queue=upgrade,
                                convergence=convergence, run=Mock()), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                # Lose the directory sync after replacement. The queue must
                # still be serving and a retry must sync the saved intent.
                intent = Path(tmp) / 'commit.json'
                fsync = os.fsync

                def fail_intent_sync(fd):
                    if (stat.S_ISDIR(os.fstat(fd).st_mode) and
                            json.loads(intent.read_text()).get('upgrade_from') == 'old'):
                        raise OSError('intent not durable')
                    fsync(fd)

                with patch.object(os, 'fsync', side_effect=fail_intent_sync):
                    with self.assertRaisesRegex(OSError, 'intent not durable'):
                        deploy.deploy(cfg, 1)
                upgrade.assert_not_called()
                with self.assertRaises(subprocess.CalledProcessError):
                    deploy.deploy(cfg, 1)
                self.assertEqual(deploy.deploy(cfg, 1), 0)
                self.assertEqual(deploy.deploy(cfg, 1), 0)
            self.assertEqual(upgrade.call_count, 2)
            self.assertEqual(status.call_count, 1)
            self.assertEqual(convergence.call_args.args[3], {'busy'})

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

    def test_failed_checks_stop_before_publication(self):
        for failure in ("vet", "test", "no-tests", "skipped"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                tool = root / "go"
                tool.write_text("""#!/bin/sh
case "$1" in
    env) echo "$GOCACHE" ;;
    vet|test)
        echo "go $*"
        if [ "$1" = "$FAIL_STEP" ]; then exit 7; fi
        if [ "$1" = test ]; then
            case "$FAIL_STEP" in
                no-tests) echo '? mycelium/v7/plan [no test files]' ;;
                skipped)
                    echo '{"Action":"skip","Package":"mycelium/v7/plan","Test":"TestOnly"}'
                    echo '{"Action":"pass","Package":"mycelium/v7/plan"}' ;;
            esac
        fi ;;
    *) exit 2 ;;
esac
""")
                tool.chmod(0o755)
                env = dict(PATH=tmp + os.pathsep + os.environ["PATH"], GOCACHE=str(root / "cache"),
                           FAIL_STEP=failure)
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                fake = patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, publish=DEFAULT,
                                      clean_commit=Mock(return_value="123456789"),
                                      status=Mock(return_value={"queue_release": "old"}), run=DEFAULT)
                with fake as calls, patch.dict(os.environ, env), contextlib.redirect_stderr(io.StringIO()):
                    calls["run"].return_value = json.dumps(
                        {"darwin": ["./v7/plan"], "linux": {}, "windows": [], "no_tests": []})
                    with self.assertRaisesRegex(ValueError, "release checks failed"):
                        deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)
                    calls["publish"].assert_not_called()
                    self.assertFalse(any("approve" in call.args for call in calls["run"].call_args_list))
                log = next(root.glob("*/tests.log")).read_text()
                if failure in ("no-tests", "skipped"):
                    self.assertIn("requires a passing package", log)
                elif failure == "test":
                    self.assertIn("./v7/plan", log)
                else:
                    self.assertIn("go vet", log)

    def parse_gate_events(self, events, *args, expected_report=""):
        parser = Path(__file__).with_name("gate-test-output.py")
        # The enclosing fleet gate keeps its own report for real failures.
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "failures.txt"
            proof = subprocess.run([sys.executable, parser, *args],
                                   input="".join(json.dumps(e) + "\n" for e in events),
                                   env=dict(os.environ, GATE_FAILURE_REPORT=str(report)),
                                   text=True, capture_output=True)
            self.assertEqual(report.read_text(), expected_report, proof.stderr)
            return proof

    def test_release_requires_each_package_to_pass(self):
        events = []
        for name, expected in (("plan", 1), ("wsl", 0)):
            event = {"Action": "pass", "Package": "mycelium/v7/" + name}
            events.extend([dict(event, Test="TestFixture"), event])
            proof = self.parse_gate_events(events, "./v7/plan", "./v7/wsl")
            self.assertEqual(proof.returncode, expected, proof.stderr)

    def test_common_pass_cannot_substitute_for_linux_test(self):
        package = {"Action": "pass", "Package": "mycelium/v7/probe"}
        for linux, common, expected in (("skip", "pass", 1), ("pass", "pass", 0), ("pass", "fail", 1)):
            events = [dict(package, Test="TestFloor", Action=common),
                      dict(package, Test="TestLinuxPressureNotification", Action=linux), package]
            report = "mycelium/v7/probe: failed (TestFloor)\n" if common == "fail" else ""
            proof = self.parse_gate_events(events, "./v7/probe", "--linux-files", "host_linux_test.go",
                                           expected_report=report)
            self.assertEqual(proof.returncode, expected, proof.stderr)
            if linux == "skip":
                self.assertIn("Linux-only files host_linux_test.go", proof.stderr)

    def test_release_qualifies_on_test_results_with_the_queue_down(self):
        selection = {"darwin": ["./v7/plan"], "linux": {"./v7/wsl": ["server_linux_test.go"]},
                     "windows": [], "no_tests": ["./v7/localfs"]}
        for linux in ("success", "failure"):
            with self.subTest(linux=linux), tempfile.TemporaryDirectory() as tmp:
                ledger = Path(tmp)
                (ledger / "v7.0.2-gbbb").mkdir()
                (ledger / "v7.0.2-gbbb" / "receipt.json").write_text('{"queue": {"version": null}}')
                (ledger / "v7.0.1-gaaa").mkdir()
                (ledger / "v7.0.1-gaaa" / "receipt.json").write_text('{"queue": {"version": "v7.0.1-gaaa"}}')
                evidence = {"headSha": "commit", "jobs": [{"name": "linux-release", "status": "completed",
                                                           "conclusion": linux}]}
                tool = Mock(side_effect=[json.dumps(selection), '[{"databaseId": 7}]', json.dumps(evidence)])
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                gate = Mock(return_value=Mock(returncode=0))
                down = Mock(side_effect=AssertionError("queue contacted before publishing"))
                fake = patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, clean_commit=Mock(return_value="commit"),
                                      status=down, run=tool,
                                      publish=Mock(side_effect=RuntimeError("published")))
                with fake, patch.object(deploy.subprocess, "run", gate), contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaisesRegex(RuntimeError if linux == "success" else ValueError,
                                                "published" if linux == "success" else "no passing linux-release"):
                        deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)
                self.assertEqual(tool.call_args_list[0].args[-1], "v7.0.1-gaaa")  # the newest release the queue ran
                self.assertEqual(gate.call_args.args[0], ["bash", "scripts/gate.sh", "release", "./v7/plan"])
                log = next(ledger.glob("v7.0.2*-gcommit/tests.log")).read_text()
                self.assertIn("./v7/localfs: no test files", log)

    def test_approval_requires_tests_to_cover_the_running_release(self):
        tested = {"darwin": ["./v7/plan"], "linux": {}, "windows": [], "no_tests": []}
        wider = dict(tested, darwin=["./v7/plan", "./v7/core"])
        for running, extra, approved in (("old", [], True), ("newer", [json.dumps(tested)], True),
                                         ("older", [json.dumps(wider)], False)):
            with self.subTest(running=running), tempfile.TemporaryDirectory() as tmp:
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                tool = Mock(side_effect=[json.dumps(tested), "verified", *extra, RuntimeError("approved")])
                fake = patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, publish=fake_publish,
                                      clean_commit=Mock(return_value="commit"), run=tool,
                                      running_release=Mock(return_value="old"),
                                      status=Mock(return_value={"queue_release": running}))
                with fake, patch.object(deploy.subprocess, "run", Mock(return_value=Mock(returncode=0))), \
                        contextlib.redirect_stderr(io.StringIO()):
                    if approved:
                        with self.assertRaisesRegex(RuntimeError, "approved"):
                            deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)
                    else:
                        with self.assertRaisesRegex(ValueError, "covered only changes since old"):
                            deploy.deploy({"ledger": tmp, "publisher_url": "https://example.test"}, 1)

    def test_prepare_publishes_and_verifies_without_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            mac = Mock()
            mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
            unavailable = Mock(side_effect=AssertionError("contacted queue"))
            verifier = Mock()
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: "commit", build=DEFAULT,
                                sign=DEFAULT, check_release=Mock(return_value=[]), publish=fake_publish,
                                status=unavailable, run=verifier), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(deploy.deploy(dict(ledger=tmp, publisher_url="https://example.test"),
                                               1, prepare_only=True), 0)
            verifier.assert_called_once()
            self.assertIn("--verify-only", verifier.call_args.args)
            intent = json.loads((Path(tmp) / "commit.json").read_text())
            self.assertTrue(intent["published"])
            self.assertNotIn("roster", intent)

    def test_ci_evidence_requires_matching_commit_and_passing_jobs(self):
        jobs = ["linux-release", "windows-commands"]
        for head, result in (("other", "success"), ("commit", "skipped"), ("commit", "success")):
            evidence = {"headSha": head, "jobs": [{"name": name, "status": "completed", "conclusion": result}
                                                  for name in jobs]}
            with patch.object(deploy, "run", side_effect=['[{"databaseId": 7}]', json.dumps(evidence)]):
                if head == "commit" and result == "success":
                    deploy.check_ci("commit", jobs, io.StringIO(), 0)
                else:
                    with self.assertRaisesRegex(ValueError, "not for|no passing"):
                        deploy.check_ci("commit", jobs, io.StringIO(), 0)
        running = {"headSha": "commit", "jobs": [{"name": "linux-release", "status": "in_progress", "conclusion": ""}]}
        done = {"headSha": "commit", "jobs": [{"name": "linux-release", "status": "completed", "conclusion": "success"}]}
        replies = ["[]", '[{"databaseId": 7}]', json.dumps(running), '[{"databaseId": 7}]', json.dumps(done)]
        with patch.object(deploy, "run", side_effect=replies), patch.object(deploy.time, "sleep") as sleep:
            deploy.check_ci("commit", ["linux-release"], io.StringIO(), float("inf"))
        self.assertEqual(sleep.call_count, 2)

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


class PublicReleaseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("apps", Path(__file__).with_name("release-apps.py"))
        cls.apps = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.apps)

    def test_commit_time_orders_releases_and_installers(self):
        first = "v7.0.20261222231500-g55abb5ac2"
        last, new_year = "v7.0.20261231235959-g600232374", "v7.0.20270101000000-g600232374"
        numbers = [tuple(map(int, self.apps.build_number(v).split("."))) for v in (first, last, new_year)]
        self.assertEqual(numbers[0], (26, 12, 22 * 1440 + 23 * 60 + 15))
        self.assertEqual(numbers, sorted(numbers))
        self.assertLess(max(n[2] for n in numbers), 65536)  # Windows Installer's limit

    def test_private_names_and_addresses_stop_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "myce"
            # Joined here: a name the public source holds is not a leak.
            host, address = "-".join(("queue", "host", "private")), ".".join(("10", "93", "171", "44"))
            file.write_bytes(b"\0ok 127.0.0.1 v1.2.3\0")
            self.apps.check_private([file], [host])
            for leak in (host.encode(), str(Path.home()).encode() + b"/x", address.encode()):
                file.write_bytes(b"\0" + leak + b"\0")
                with self.assertRaisesRegex(ValueError, "private"):
                    self.apps.check_private([file], [host])

    def test_binaries_must_match_the_signed_manifest(self):
        version = "v7.0.20261222231500-g55abb5ac2"
        with tempfile.TemporaryDirectory() as tmp, \
                patch.multiple(self.apps, published=lambda _: None, out=lambda *_: "commit"):
            files = Path(tmp)
            for name in self.apps.BINARIES:
                (files / name).write_bytes(name.encode())
            artifacts = [dict(file=n, sha256=self.apps.sha256(files / n)) for n in self.apps.BINARIES]
            (files / "release.json").write_text(json.dumps(dict(manifest=dict(version=version, artifacts=artifacts))))
            (files / "myce-linux-arm64").write_bytes(b"rebuilt")
            with self.assertRaisesRegex(ValueError, "do not match"):
                self.apps.release(version, files, None, draft=True)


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

    def test_refresh_provisions_scheduler_policy_for_new_and_pending_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script, release, support, env = self.install_fixture(root)
            support.mkdir(mode=0o755)
            roster = support / "job-pool"
            roster.write_text("1108937890\n1108937891\n")
            ledger = support / "job-retirements"
            ledger.write_text(json.dumps({"Pending": {"UID": 1108937890, "Replacement": 1073741824}}))
            command = ["bash", script, "--refresh-helper", release]
            names = ["_myce_job_rotate_1_a", "_myce_job_rotate_1_b", "_myce_job_rotate_2_a",
                     "_myce_job_rotate_2_b", "_myce_job_slot_1073741824"]
            policy = support / "job-scheduler-policy"
            at_deny = root / "at" / "at.deny"
            incomplete = "\n".join(["other-denied-user", *names])
            at_deny.write_text(incomplete)
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("unterminated at deny entry", refresh.stderr)
            self.assertEqual(at_deny.read_text(), incomplete)
            self.assertFalse(policy.exists())
            self.assertFalse((support / "job-helper").exists())

            at_deny.write_text(incomplete + "\n")
            for _ in range(2):
                refresh = subprocess.run(command, env=env, text=True, capture_output=True)
                self.assertEqual(refresh.returncode, 0, refresh.stderr)
            self.assertEqual(policy.read_text().splitlines(), names)
            self.assertEqual((root / "at" / "cron.deny").read_text().split(), names)
            self.assertEqual(at_deny.read_text().split(), ["other-denied-user", *names])
            self.assertEqual(roster.read_text(), "1108937890\n1108937891\n")

            ledger.write_text(json.dumps({"Pending": None}))
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertEqual(refresh.returncode, 0, refresh.stderr)
            self.assertEqual(policy.read_text().splitlines(), names[:-1])

            (root / "at" / "cron.allow").write_text(names[0] + "\n")
            release.write_text("replacement must not be installed\n")
            refresh = subprocess.run(command, env=env, text=True, capture_output=True)
            self.assertNotEqual(refresh.returncode, 0)
            self.assertIn("cron allow list", refresh.stderr)
            self.assertNotEqual((support / "job-helper").read_bytes(), release.read_bytes())

    def install_fixture(self, root):
        source = Path(__file__).resolve().parent.parent / "deploy/macos-job-pool.sh"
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
