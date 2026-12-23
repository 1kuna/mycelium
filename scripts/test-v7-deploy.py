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
            with patch.multiple(deploy, platform=mac, clean_commit=lambda:"commit", build=build, sign=DEFAULT,
                                check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT, publish=fake_publish,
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


    def test_prepares_environments_before_approval(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            candidate = b'#!/bin/sh\necho "$@" >> "$PREPARED"\nexit "$(cat "$PREPARED.code")"\n'
            (root / 'myce-linux-amd64').write_bytes(candidate)
            target = dict(version='new', artifacts={'myce-linux-amd64': deploy.hashlib.sha256(candidate).hexdigest()})
            cfg = dict(prepare=[dict(shell='sh -c', artifact='myce-linux-amd64', extensions=['a@1', 'b@2 beta'])])
            log = root / 'log'
            with patch.dict(os.environ, HOME=tmp, PREPARED=str(log)):
                (root / 'log.code').write_text('0')
                deploy.prepare_environments(cfg, root, target)
                self.assertEqual(log.read_text(), 'prepare a@1 b@2 beta\n')
                (root / 'log.code').write_text('1')
                with self.assertRaises(subprocess.CalledProcessError):
                    deploy.prepare_environments(cfg, root, target)
            self.assertEqual(list(root.glob('.myce-prepare.*')), [])

    def test_deploy_order_and_stops_before_approval(self):
        full = ['prove', 'publish', 'prepare', 'prepare', 'approve', 'prepare --adopted']
        for flags, fails, want in (
                ({}, None, full),
                (dict(outage=True), None, ['publish', 'approve']),
                (dict(prepare_only=True), None, full[:3]),
                (dict(prepare_only=True, outage=True), None, ['publish']),
                ({}, 'prove', full[:1]),
                ({}, 'publish', full[:2]),
                ({}, 'prepare', full[:3])):
            with self.subTest(flags=flags, fails=fails), tempfile.TemporaryDirectory() as tmp:
                order = []

                def step(name):
                    order.append(name)
                    if name == fails:
                        raise ValueError(f'{name} failed')

                def publish(*args):
                    step('publish')
                    fake_publish(*args)

                mac = Mock()
                mac.system.return_value, mac.machine.return_value = 'Darwin', 'arm64'
                with patch.multiple(
                        deploy, platform=mac, clean_commit=lambda: 'commit', build=DEFAULT, sign=DEFAULT, check_ci=DEFAULT,
                        check_real_mac=DEFAULT, prove=lambda *_: step('prove'), publish=publish,
                        status=lambda *_: dict(queue_release='old', machines=[]),
                        prepare_environments=lambda *args: step(' '.join(('prepare', *args[3:]))),
                        run=lambda *args, **_: '--verify-only' in args or step('approve'),
                        convergence=lambda *_, **__: dict(all_converged=True, queue=dict(version='new', converged_s=1), machines=[])), \
                        contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()), \
                        self.assertRaisesRegex(ValueError, f'{fails} failed') if fails else contextlib.nullcontext():
                    self.assertEqual(deploy.deploy(dict(ledger=tmp, publisher_url='https://example.test', prepare=['x']), 1, **flags), 0)
                self.assertEqual(order, want)

    def test_prepares_again_right_before_approval_and_on_resume(self):
        for state, release, want in (
                ('fresh', 'old', [(), (), ('--adopted',)]),
                ('stopped at the recheck, and one status read fails', None, [(), (), ('--adopted',)]),
                ('interrupted in the queue upgrade', None, [('--adopted',)]),
                ('interrupted before the queue upgrade reached the queue', 'old', [(), (), ('--adopted',)])):
            with self.subTest(state), tempfile.TemporaryDirectory() as tmp:
                spec = dict(shell='true', artifact='myce-linux-amd64')
                cfg = dict(ledger=tmp, publisher_url='https://example.test', prepare=['x'], queue_upgrade=spec)
                if state != 'fresh':
                    config = deploy.hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
                    (Path(tmp) / 'commit.json').write_text(json.dumps(dict(
                        version='new', publisher='https://example.test', artifacts={}, published=True, roster={}, expected=[],
                        upgrade_from='old', upgrade_config=config, **(dict(upgrading=True) if 'interrupted' in state else {}))))
                order, marked = [], []

                def upgrade(*_):
                    order.append('upgrade')
                    marked.append(json.loads((Path(tmp) / 'commit.json').read_text()).get('upgrading'))

                mac = Mock()
                mac.system.return_value, mac.machine.return_value = 'Darwin', 'arm64'
                with patch.multiple(
                        deploy, platform=mac, clean_commit=lambda: 'commit', build=DEFAULT, sign=DEFAULT, check_ci=DEFAULT,
                        check_real_mac=DEFAULT, prove=DEFAULT, publish=fake_publish, run=DEFAULT,
                        status=lambda *_: release and dict(queue_release=release, machines=[]),
                        prepare_environments=lambda *args: order.append(args[3:]),
                        upgrade_queue=upgrade,
                        convergence=lambda *_, **__: dict(all_converged=True, queue=dict(version='new', converged_s=1), machines=[])), \
                        contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(deploy.deploy(cfg, 1), 0)
                self.assertEqual(marked, [True])  # saved before the upgrade starts
                self.assertEqual([step for step in order if step != 'upgrade'], want)
                self.assertEqual(order[-2:], ['upgrade', ('--adopted',)])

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
                                sign=DEFAULT, check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT,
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
                                check_ci=DEFAULT, check_real_mac=DEFAULT, prove=DEFAULT,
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
                no-tests) echo '? mycelium/v7/plan [no test files]' ;;
                skipped)
                    echo '{"Action":"skip","Package":"mycelium/v7/plan","Test":"TestOnly"}'
                    echo '{"Action":"pass","Package":"mycelium/v7/plan"}' ;;
                none)
                    echo '{"Action":"pass","Package":"mycelium/v7/plan","Test":"TestOnly"}'
                    echo '{"Action":"pass","Package":"mycelium/v7/plan"}' ;;
            esac
        fi ;;
    *) exit 2 ;;
esac
""")
                tool.chmod(0o755)
                env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], FAIL_STEP=failure)
                gate = subprocess.run(["bash", Path(__file__).with_name("gate-checks.sh"), "release", "./v7/plan"],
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
    *-list*) printf '%s\\n' $NAMES 'ok mycelium/v7/plan 0.1s' ;;
    *)
        while [ "$1" != -run ]; do shift; done
        echo "$2" >> "$RAN"
        echo '{"Action":"pass","Package":"mycelium/v7/plan","Test":"TestOnly"}'
        echo '{"Action":"pass","Package":"mycelium/v7/plan"}' ;;
esac
""")
            tool.chmod(0o755)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], NAMES=" ".join(names), RAN=str(ran))
            for shard in ("1/3", "2/3", "3/3"):
                subprocess.run(["bash", Path(__file__).with_name("gate-checks.sh"), "release", "--shard", shard,
                                "./v7/plan"], env=env, check=True, capture_output=True)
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

    def test_release_needs_passing_ci_before_publication(self):
        for conclusion, code in (("success", 0), ("failure", 0), ("success", 1)):
            with self.subTest(conclusion=conclusion, code=code), tempfile.TemporaryDirectory() as tmp:
                evidence = {"headSha": "commit", "status": "completed", "conclusion": conclusion, "jobs": [
                    {"name": name, "status": "completed", "conclusion": conclusion} for name in deploy.RELEASE_JOBS]}
                mac = Mock()
                mac.system.return_value, mac.machine.return_value = "Darwin", "arm64"
                down = Mock(side_effect=AssertionError("queue contacted before publishing"))
                with patch.multiple(deploy, platform=mac, build=DEFAULT, sign=DEFAULT, prove=DEFAULT,
                                    clean_commit=Mock(return_value="commit"), status=down,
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
            with patch.multiple(deploy, platform=mac, clean_commit=lambda: "commit", build=DEFAULT,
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

        with patch.object(deploy, "run", side_effect=reply()):
            deploy.check_ci("commit", io.StringIO(), 0)
        # A failed need skips the release job; a renamed job never appears.
        # Main drops a waiting run when a newer commit lands.
        for bad, error in ((reply(head="other"), "not for"), (reply(conclusion="skipped"), "no passing"),
                           (reply(names=["windows-commands"]), "no passing"),
                           (reply(names=[], outcome="cancelled"), "deploy a newer commit")):
            with patch.object(deploy, "run", side_effect=bad), self.assertRaisesRegex(ValueError, error):
                deploy.check_ci("commit", io.StringIO(), float("inf"))
        # GitHub lists the release job only once the jobs it needs finish.
        replies = ["[]", *reply(names=["windows-commands"], run="in_progress"),
                   *reply(status="in_progress", conclusion="", run="in_progress"), *reply()]
        with patch.object(deploy, "run", side_effect=replies), patch.object(deploy.time, "sleep") as sleep:
            deploy.check_ci("commit", io.StringIO(), float("inf"))
        self.assertEqual(sleep.call_count, 3)
        with patch.object(deploy, "run", return_value="[]"), self.assertRaisesRegex(ValueError, "never started"):
            deploy.check_ci("commit", io.StringIO(), 0)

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
