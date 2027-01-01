"""The profile supplies a timeout, permits overrides and preserves Go's exit.
Gate and test runs keep the shared Go build cache bounded (#2655) and report
test cost: slowest tests and, on Linux, each package's disk writes (#3352)."""
import fcntl
import json
import os
import re
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest

from gate_full_plan import assign, check

OLD = 946684800  # 2000-01-01
CACHE_CAP = 1 << 20
CACHE_ENV = {'GATE_GOCACHE_CAP_GB': str(CACHE_CAP / (1 << 30))}
OBJECT = '00/' + '0' * 64 + '-d'
SECOND_OBJECT = '7f/' + '7f' * 32 + '-a'


def old_cache_entry(cache, name):
    """Add a stale build-cache object, as a finished run leaves behind."""
    path = cache / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'x' * (2 * CACHE_CAP))
    os.utime(path.parent, (OLD, OLD))
    os.utime(path, (OLD, OLD))
    return path


def fake_cache(root):
    cache = root / 'go-build'
    for shard in ('00', '7f', 'ff'):
        (cache / shard).mkdir(parents=True)
    return cache


class GoTestProfileTests(unittest.TestCase):
    def linux_gate(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        scripts = root / 'scripts'
        scripts.mkdir()
        shutil.copy(Path(__file__).with_name('gate.sh'), scripts)
        for helper in ('gate_full_plan.py', 'gate_full_receipts.py'):
            shutil.copy(Path(__file__).with_name(helper), scripts)
        (scripts / 'gate-expected-skips.txt').write_text('linux TestNeedsHardware fixture\n')
        (scripts / 'gate-related.py').write_text('import sys\nprint(sys.argv[1])\n')
        (scripts / 'gate-go-cache.py').write_text('raise SystemExit(12)\n')
        (root / '.mycelium').mkdir()
        (root / '.mycelium/adapter.yaml').write_text('committed\n')
        (root / 'input.tsv').write_text('chosen\n')
        go = root / 'go'
        go.write_text("""#!/bin/sh
[ "$GOOS" = linux ] && [ "$CGO_ENABLED" = 1 ] && [ "$1 $2" = 'list -race' ] || exit 8
printf 'mycelium/example test\\nmycelium/no-tests\\n'
if [ -f new-package.go ]; then echo 'mycelium/new test'; fi
""")
        go.chmod(0o755)
        myce = root / 'myce'
        myce.write_text(r"""#!/bin/sh
[ -z "$MYCE_NOTIFY" ] || exit 6
if [ "$2" = --summary ]; then
    echo "$1 $2 $3 $4"
    [ "$7" = --input ] || exit 8
    out=$6
else
    echo "$1 $2 $3"
    out=$5
fi
if [ "$2" != --summary ] && [ "$6" = --input ]; then
    path=${7#gate-selection.tsv=}
    cat "$path"
    echo "$path"
fi
case "$RESULT" in
    failed) exit 7 ;;
    expired) exit 125 ;;
    missing) exit 0 ;;
esac
if [ "$2" != --summary ]; then
    echo "gate $RESULT: exit=0" > "$out/gate-result.txt"
    exit
fi
python3 - "$out" "${8#gate-full-plan.json=}" <<'PYTHON'
import hashlib, json, os, sys
from pathlib import Path
out, plan_path = map(Path, sys.argv[1:])
plan = json.loads(plan_path.read_text())
result = os.environ['RESULT']
for name, packages in plan['pieces'].items():
    if name == 'checks' and result == 'missing-piece':
        continue
    folder = out / name
    folder.mkdir(parents=True)
    marker = 'quick' if result == 'quick' else 'full'
    (folder / 'gate-result.txt').write_text(f'gate {marker}: exit=0\n')
    receipt = {
        package: {'result': 'skip', 'tests': {}} if package in plan['no_test_files']
        else {'result': 'pass', 'tests': {'TestExample': 'pass', 'TestNeedsHardware': 'skip'}}
        for package in packages
    }
    if result == 'empty-piece' and name == 'dev':
        receipt.clear()
    if result == 'repeated-package' and name == 'checks':
        receipt['mycelium/example'] = {'result': 'pass', 'tests': {'TestExample': 'pass'}}
    if result == 'unexpected-skip' and 'mycelium/example' in receipt:
        receipt['mycelium/example']['tests']['TestUnexpected'] = 'skip'
    (folder / 'gate-packages.json').write_text(json.dumps(receipt))
    source = 'b' * 64 if result == 'stale-source' and name == 'checks' else 'a' * 64
    digest = hashlib.sha256(plan_path.read_bytes()).hexdigest()
    if result == 'wrong-plan' and name == 'checks':
        digest = 'c' * 64
    (folder / 'gate-piece.json').write_text(
        json.dumps({'source_sha256': source, 'plan_sha256': digest, 'arch': 'amd64'}))
if result == 'extra-piece':
    (out / 'extra').mkdir()
PYTHON
""")
        myce.chmod(0o755)
        for args in (['init', '-q'], ['config', '--local', 'mycelium.gate', 'linux'],
                     ['add', '-A'], ['-c', 'user.name=fixture', '-c', 'user.email=test@example.invalid',
                                     'commit', '-qm', 'fixture']):
            subprocess.run(['git', *args], cwd=root, check=True)
        env = {k: v for k, v in os.environ.items() if not k.startswith('MYCE_')}
        env.update(PATH=str(root) + os.pathsep + env['PATH'], MYCE_NOTIFY='fixture')

        def run(*args, result='failed', **settings):
            return subprocess.run(['bash', 'scripts/gate.sh', *args], cwd=root, capture_output=True,
                                  text=True, env=dict(env, RESULT=result, **settings))

        return root, run

    def test_linux_gate_dispatch(self):
        root, run = self.linux_gate()
        quick = run('quick', 'base')
        self.assertEqual(quick.returncode, 7, quick.stderr)
        command, base, selection = quick.stdout.splitlines()
        self.assertEqual(command, 'run --entry mycelium-gate-quick')
        self.assertEqual(base, 'base')
        self.assertFalse(Path(selection).exists())
        explicit = run('quick', '--selection', 'input.tsv', result='quick')
        self.assertEqual(explicit.returncode, 0, explicit.stderr)
        self.assertEqual(explicit.stdout.splitlines()[1], 'chosen')
        self.assertTrue((root / 'input.tsv').exists())
        full = run('full', result='full')
        self.assertEqual(full.returncode, 0, full.stderr)
        self.assertEqual(full.stdout.splitlines()[0], 'run --summary --entry mycelium-gate-full-linux')
        self.assertIn('dev (linux/amd64): mycelium/example', full.stdout)
        self.assertIn('mycelium/example skipped: TestNeedsHardware', full.stdout)
        for settings in ({'MYCE_JOB_ID': 'job'}, {'MYCE_GATE': 'native'}):
            self.assertEqual(run('full', **settings).returncode, 12)

    def test_linux_gate_requires_the_requested_result(self):
        _, run = self.linux_gate()
        for mode in ('quick', 'full'):
            wrong = 'full' if mode == 'quick' else 'quick'
            for result in ('expired', 'missing', wrong):
                with self.subTest(mode=mode, result=result):
                    gate = run(mode, result=result)
                    self.assertNotEqual(gate.returncode, 0, gate.stdout + gate.stderr)
                    if result == 'expired':
                        self.assertEqual(gate.returncode, 125)

    def test_linux_gate_submits_with_uncommitted_adapter_changes(self):
        root, run = self.linux_gate()
        clean = run('full', '--out', 'clean', result='full')
        self.assertEqual(clean.returncode, 0, clean.stderr)
        shutil.rmtree(root / 'clean')
        (root / '.mycelium/adapter.yaml').write_text('edited command\n')
        (root / 'new-package.go').touch()
        for mode, entry in (('quick', 'mycelium-gate-quick'), ('full', 'mycelium-gate-full-linux')):
            with self.subTest(mode=mode):
                gate = run(mode, result=mode)
                self.assertEqual(gate.returncode, 0, gate.stderr)
                summary = '--summary ' if mode == 'full' else ''
                self.assertEqual(gate.stdout.splitlines()[0], f'run {summary}--entry {entry}')
        gate = run('full', '--out', 'saved', result='full')
        self.assertEqual(gate.returncode, 0, gate.stderr)
        plan = json.loads((root / 'saved/gate-full-plan.json').read_text())
        self.assertEqual(set(sum(plan['pieces'].values(), [])),
                         {'mycelium/example', 'mycelium/new', 'mycelium/no-tests'})
        self.assertEqual(plan['no_test_files'], ['mycelium/no-tests'])

    def test_full_gate_requires_the_complete_plan(self):
        _, run = self.linux_gate()
        for result, detail in [
            ('missing-piece', "missing ['checks']"),
            ('empty-piece', 'mycelium/example: missing from package receipt'),
            ('extra-piece', "unexpected ['extra']"),
            ('repeated-package', 'mycelium/example: unexpected in package receipt'),
            ('stale-source', 'checks: receipt belongs to a different source snapshot'),
            ('wrong-plan', 'checks: receipt used a different package plan'),
            ('unexpected-skip', 'mycelium/example: unlisted skipped test(s): TestUnexpected'),
        ]:
            with self.subTest(result=result):
                gate = run('full', result=result)
                self.assertEqual(gate.returncode, 1)
                self.assertIn(detail, gate.stderr)

    def test_full_plan_balances_known_and_new_packages(self):
        packages = {"heavy": True, "new": True, "light": True, "no-tests": False}
        plan = assign(packages, {"heavy": 80, "light": 2, "removed": 90})
        self.assertEqual(plan["pieces"]["dev"], ["heavy"])
        self.assertEqual(plan["pieces"]["files"], ["new"])
        self.assertEqual(plan["pieces"]["core"], ["light"])
        self.assertEqual(plan["no_test_files"], ["no-tests"])
        check(plan, packages)
        with self.assertRaisesRegex(ValueError, "missing .*added"):
            check(plan, dict(packages, added=True))
        with self.assertRaisesRegex(ValueError, "without test files differ"):
            check(plan, dict(packages, light=False))
        plan["pieces"]["files"].append("heavy")
        with self.assertRaisesRegex(ValueError, "assigned to both"):
            check(plan, packages)

    def test_gate_wrapper(self):
        script = Path(__file__).resolve().with_name('gate-profile.sh')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for tool in ('git', 'uv', 'python3.11'):
                (root / tool).write_text('#!/bin/sh\nexit 0\n')
                (root / tool).chmod(0o755)
            (root / 'go').write_text(
                '#!/bin/sh\nif [ "$2" = GOARCH ]; then echo amd64; '
                'elif [ "$1" = env ]; then echo go1.26.7; '
                'else printf "%s\\n" "$*" > go-args; fi\n')
            (root / 'go').chmod(0o755)
            (root / 'scripts').mkdir()
            shutil.copy(Path(__file__).with_name('gate_full_plan.py'), root / 'scripts')
            (root / 'scripts/gate.sh').write_text(
                '#!/bin/sh\nprintf "%s\\n" "$@" > gate-args\n'
                'if [ -n "$GATE_PACKAGE_REPORT" ]; then echo "{}" > "$GATE_PACKAGE_REPORT"; fi\n')
            (root / 'scripts/gate.sh').chmod(0o755)
            run = subprocess.run(['bash', str(script), 'full'], cwd=root,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertEqual((root / 'go-args').read_text(), 'mod download\n')
            self.assertEqual((root / 'gate-args').read_text(), 'full\n')
            self.assertEqual((root / 'gate-result.txt').read_text(), 'gate full: exit=0\n')
            run = subprocess.run(['bash', str(script), 'quick'], cwd=root,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertEqual((root / 'gate-args').read_text(), 'quick\n--selection\ngate-selection.tsv\n')
            self.assertEqual((root / 'gate-result.txt').read_text(), 'gate quick: exit=0\n')
            (root / 'go-args').unlink()
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH'])
            run = subprocess.run(['bash', str(script), 'full-piece', 'dev'], cwd=root,
                                 env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 2, run.stderr)
            self.assertIn('MYCE_GATE=linux ./scripts/gate.sh full', run.stderr)
            self.assertFalse((root / 'go-args').exists())
            (root / 'gate-full-plan.json').write_text('{}')
            run = subprocess.run(['bash', str(script), 'full-piece', 'dev'], cwd=root,
                                 env=dict(env, MYCE_SOURCE_DIGEST='a' * 64),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertFalse((root / 'go-args').exists())
            self.assertEqual((root / 'gate-args').read_text(), 'full-piece\ndev\n')
            self.assertEqual((root / 'gate-result.txt').read_text(), 'gate full: exit=0\n')
            receipt = json.loads((root / 'gate-piece.json').read_text())
            self.assertEqual(receipt['source_sha256'], 'a' * 64)
            self.assertEqual(receipt['arch'], 'amd64')
            (root / 'scripts/gate.sh').write_text('#!/bin/sh\nexit 7\n')
            (root / 'gate-result.txt').unlink()
            run = subprocess.run(['bash', str(script)], cwd=root,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 7, run.stderr)
            self.assertFalse((root / 'gate-result.txt').exists())
            self.assertEqual((root / 'gate-failures.txt').read_text(), 'gate full execution: exit 7\n')
            (root / 'python3.11').write_text('#!/bin/sh\nexit 9\n')
            run = subprocess.run(['bash', str(script)], cwd=root,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 9, run.stderr)
            self.assertEqual((root / 'gate-failures.txt').read_text(), 'gate full setup: exit 9\n')

    def test_missing_tools_are_reported_before_go_runs(self):
        script = Path(__file__).resolve().with_name('go-test-profile.sh')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            go = root / 'go'
            go.write_text('#!/bin/sh\nprintf started > started\n')
            go.chmod(0o755)
            run = subprocess.run(['/bin/bash', str(script)], cwd=root,
                                 env={'PATH': folder}, capture_output=True, text=True)
            self.assertEqual(run.returncode, 127, run.stderr)
            self.assertEqual(run.stderr.splitlines(), [
                f'go test: missing required tool: {tool}' for tool in ('git', 'python3', 'uv')
            ])
            self.assertFalse((root / 'started').exists())

    def test_release_keeps_restored_cache_without_an_explicit_gocache(self):
        script = Path(__file__).with_name('gate-test-home.sh')
        run = subprocess.run(['bash', '-ec', """
            unset GOCACHE
            go() { echo "$HOME/$2"; }
            source "$1"
            old=$HOME
            isolate_test_home
            [[ $HOME != "$old" ]]
            bash -ec '[[ $GOCACHE == "$1/GOCACHE" && $GOMODCACHE == "$1/GOMODCACHE" ]]' _ "$old"
        """, '_', script], capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)

    def test_timeout_and_exit(self):
        script = Path(__file__).resolve().with_name('go-test-profile.sh')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for tool in ('git', 'uv'):
                stub = root / tool
                stub.write_text('#!/bin/sh\nexit 0\n')
                stub.chmod(0o755)
            cache = fake_cache(root)
            (root / 'go').write_text(f'''#!/bin/sh
if [ "$1" = env ]; then echo {root}/go-build; exit 0; fi
if [ "$1" = mod ]; then exit 0; fi
printf '%s\\n' "$HOME" "$GOMODCACHE" > test-home
printf '%s\\n' "$@" > args
printf 'fixture output\\n'
dd if=/dev/zero of="$GOCACHE/{OBJECT}" bs=1048576 count=2 2>/dev/null
exit 7
''')
            (root / 'go').chmod(0o755)
            env = dict(os.environ, HOME=str(root), PATH=str(root) + os.pathsep + os.environ['PATH'], **CACHE_ENV)
            for args in (['./...'], ['-timeout', '22m', './...'], ['-timeout=22m', './...']):
                with self.subTest(args=args):
                    forwarded = [*args, '-args', 'dogfood argument with spaces']
                    run = subprocess.run(['bash', str(script), *forwarded], cwd=root, env=env,
                                         capture_output=True, text=True)
                    self.assertEqual(run.returncode, 7, run.stderr)
                    home, modules = (root / 'test-home').read_text().splitlines()
                    self.assertNotEqual(home, env['HOME'])
                    self.assertFalse(Path(home).exists(), 'the failed run left its test home')
                    self.assertEqual(modules, str(cache))
                    argv = (root / 'args').read_text().splitlines()
                    self.assertEqual(argv[-len(forwarded):], forwarded)
                    timeouts = [arg.split('=', 1)[1] if '=' in arg else argv[i+1]
                                for i, arg in enumerate(argv) if arg == '-timeout' or arg.startswith('-timeout=')]
                    self.assertEqual(timeouts[-1], '15m' if len(args) == 1 else '22m')
                    self.assertIn('fixture output', (root / 'go-test-log.jsonl').read_text())
                    self.assertEqual((root / 'go-test-result.txt').read_text(), 'go test: exit=7\n')
                    self.assertFalse((cache / OBJECT).exists(), 'a failed run left its build cache growth')

    def test_missing_profile_log_fails_the_run(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            scripts = root / 'scripts'
            scripts.mkdir()
            for name in ('go-test-profile.sh', 'gate-test-home.sh'):
                shutil.copy(Path(__file__).with_name(name), scripts)
            (scripts / 'gate-go-cache.py').write_text(
                'import os, sys\nos.execvp(sys.argv[1], sys.argv[1:])\n')
            for name in ('go', 'git', 'uv'):
                tool = root / name
                tool.write_text('#!/bin/sh\nprintf "fixture output\\n"\n')
                tool.chmod(0o755)
            # tee can still forward Go's output while failing to save it.
            (root / 'go-test-log.jsonl').mkdir()
            run = subprocess.run(['bash', 'scripts/go-test-profile.sh', './...'],
                                 cwd=root, capture_output=True, text=True,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']))
            self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn('go-test-log.jsonl', run.stderr)

    def test_gate_bounds_build_cache(self):
        """A failing gate trims stale cache before it builds and after it exits."""
        source = Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'scripts').mkdir()
            for name in ('gate.sh', 'gate-checks.sh', 'gate-go-cache.py', 'gate-test-home.sh'):
                shutil.copy(source / name, root / 'scripts' / name)
            cache = fake_cache(root)
            stale = old_cache_entry(cache, OBJECT)
            tool_state = old_cache_entry(cache, 'other-tool/state')
            (root / 'bin').mkdir()
            (root / 'bin/uv').write_text('#!/bin/sh\nexit 1\n')
            (root / 'bin/go').write_text(f'''#!/bin/sh
case "$1" in
env) if [ "$2" = GOCACHE ]; then echo {cache}; else echo {root}/mod; fi ;;
build) if [ -e {stale} ]; then echo kept; else echo trimmed; fi > {root}/build-saw
       dd if=/dev/zero of="$GOCACHE/{SECOND_OBJECT}" bs=1048576 count=2 2>/dev/null
       exit 1 ;;
*) exit 1 ;;
esac
''')
            for tool in ('uv', 'go'):
                (root / 'bin' / tool).chmod(0o755)
            (root / 'selection.tsv').write_text('internal/none\tTestNone\n')
            env = {k: v for k, v in os.environ.items() if k != 'GATE_FAILURE_REPORT'}
            env.update(PATH=str(root / 'bin') + os.pathsep + os.environ['PATH'], **CACHE_ENV)
            run = subprocess.run(['bash', str(root / 'scripts/gate.sh'), 'quick', '--selection', str(root / 'selection.tsv')],
                                 cwd=root, env=env, capture_output=True, text=True)
            self.assertEqual(run.returncode, 1, run.stdout + run.stderr)
            self.assertEqual((root / 'build-saw').read_text(), 'trimmed\n')
            self.assertFalse((cache / SECOND_OBJECT).exists(), 'the failed gate left its build cache growth')
            self.assertEqual(tool_state.stat().st_size, 2 * CACHE_CAP)
            sizes = [(int(words[2]), int(words[5])) for words in map(str.split, run.stdout.splitlines())
                     if words[:2] == ['go', 'cache:']]
            self.assertEqual(len(sizes), 2, run.stdout)
            for before, after in sizes:
                self.assertGreater(before, CACHE_CAP)
                self.assertLessEqual(after, CACHE_CAP)

    @unittest.skipUnless(sys.platform == 'linux', 'Linux test wrapper uses /proc/self/io')
    def test_disk_fixtures_leave_volatile_scratch(self):
        wrapper = Path(__file__).resolve().with_name('gate-test-io.py')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            binary = root / 'fixture.test'
            binary.write_text('#!/bin/sh\nprintf "%s\\n" "$TMPDIR" "$GOTMPDIR"\n')
            binary.chmod(0o755)
            for temp in ('', folder):
                env = dict(os.environ, TMPDIR='fixtures', GOTMPDIR='build', GATE_TEST_TMPDIR=temp)
                run = subprocess.run([wrapper, binary], env=env, capture_output=True, text=True, check=True)
                self.assertEqual(run.stdout.splitlines()[:2], [temp or 'fixtures', 'build'])

    def test_worker_uses_attempt_scratch(self):
        runner = Path(__file__).resolve().with_name('gate-go-cache.py')
        with tempfile.TemporaryDirectory() as folder:
            scratch = Path(folder)
            cache = fake_cache(scratch)
            entry = old_cache_entry(cache, OBJECT)
            env = dict(os.environ, MYCE_JOB_ID='fixture-job', MYCE_SCRATCH_DIR=folder, **CACHE_ENV)
            env.pop('GOCACHE', None)
            inspect = 'printf "%s\\n" "$GOCACHE" "$GOTMPDIR"'
            run = subprocess.run([sys.executable, runner, 'sh', '-c', inspect],
                                 env=env, capture_output=True, text=True, check=True)
            build, temp = run.stdout.splitlines()
            self.assertEqual([build, temp], [str(cache), folder])
            self.assertEqual(entry.stat().st_size, 2 * CACHE_CAP)
            self.assertEqual(list(cache.parent.iterdir()), [cache])
        for invalid in ('', '.', folder):
            env['MYCE_SCRATCH_DIR'] = invalid
            run = subprocess.run([sys.executable, runner, 'true'], env=env, capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertIn("absolute scratch directory", run.stderr)

    def test_next_gate_trims_after_sigterm(self):
        runner = Path(__file__).resolve().with_name('gate-go-cache.py')
        with tempfile.TemporaryDirectory() as folder:
            cache = fake_cache(Path(folder))
            entry = cache / OBJECT
            env = dict(os.environ, GOCACHE=str(cache), **CACHE_ENV)
            command = [sys.executable, runner, sys.executable, '-c']
            write_and_interrupt = """
import os, signal, sys
from pathlib import Path
Path(sys.argv[1]).write_bytes(b'x' * (2 << 20))
os.kill(os.getppid(), signal.SIGTERM)
signal.pause()
"""
            stopped = subprocess.run([*command, write_and_interrupt, entry], env=env,
                                     capture_output=True, text=True, timeout=30)
            self.assertEqual(stopped.returncode, 128 + signal.SIGTERM, stopped.stderr)
            self.assertEqual(entry.stat().st_blocks * 512, 2 * CACHE_CAP)
            next_run = subprocess.run([*command, 'from pathlib import Path; import sys; '
                                       'assert not Path(sys.argv[1]).exists()', entry],
                                      env=env, capture_output=True, text=True, check=True)
            self.assertIn(f'go cache: {2 * CACHE_CAP} bytes before, 0 bytes after (cap {CACHE_CAP} bytes)',
                          next_run.stdout)

    def test_gate_cache_lock_covers_selected_executable(self):
        runner = Path(__file__).resolve().with_name('gate-go-cache.py')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            cache = fake_cache(root)
            selected = cache / OBJECT
            env = dict(os.environ, GOCACHE=str(root / 'go-build'), **CACHE_ENV)
            use_selected = r"""
import os
from pathlib import Path
import subprocess
import sys

exe = Path(sys.argv[1])
exe.write_bytes(b'#!/bin/sh\nexit 0\n' + b'#' * (2 << 20) + b'\n')
exe.chmod(0o700)
os.utime(exe, (946684800, 946684800))
print('selected', flush=True)
sys.stdin.read(1)
subprocess.run([exe], check=True)
"""
            command = [sys.executable, str(runner)]
            with subprocess.Popen([*command, sys.executable, '-c', use_selected, selected],
                                  env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True) as owner:
                try:
                    self.assertTrue(select.select([owner.stdout], [], [], 30)[0])
                    line = owner.stdout.readline()
                    self.assertTrue(line.startswith('go cache:'), line)
                    self.assertEqual(owner.stdout.readline(), 'selected\n')
                    lock = cache / 'gate.lock'
                    with lock.open() as contender:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    output, _ = owner.communicate('x', timeout=30)
            self.assertEqual(owner.returncode, 0, output)
            self.assertFalse(selected.exists(), output)


FIXTURE = {
    'go.mod': 'module mycelium\n\ngo 1.25\n',
    'disk/disk_test.go': '''package disk

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWrites(t *testing.T) {
	file, err := os.Create(filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.Write(make([]byte, 8<<20)); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestFails(t *testing.T) { t.Fatal("named failure") }
''',
    'slow/slow_test.go': '''package slow

import (
	"testing"
	"time"
)

func TestSlow(t *testing.T) { time.Sleep(300 * time.Millisecond) }
''',
}


class GateTestCostTests(unittest.TestCase):
    def test_piece_requires_one_result_per_assigned_package(self):
        parser = Path(__file__).with_name('gate-test-output.py')
        pkg = 'mycelium/example'
        start = {'Action': 'start', 'Package': pkg}
        end = {'Action': 'pass', 'Package': pkg}
        empty = {'Action': 'skip', 'Package': 'mycelium/empty'}
        test_pass = dict(end, Test='TestExample')
        with tempfile.TemporaryDirectory() as folder:
            packages = Path(folder) / 'packages.json'
            report = Path(folder) / 'failures.txt'
            plan = Path(folder) / 'plan.json'
            plan.write_text('{"no_test_files":["mycelium/empty"]}')
            env = dict(os.environ, GATE_FAILURE_REPORT=str(report))
            events = [start, test_pass, end, dict(start, Package='mycelium/empty'), empty]
            for name, stream, want_error in [
                ('complete', events, ''),
                ('missing', events[:-1], 'mycelium/empty: expected one package run'),
                ('repeat', events + [start, end], 'mycelium/example: expected one package run'),
                ('wrong package', events + [dict(end, Package='mycelium/extra')],
                 'mycelium/extra: expected one package run'),
                ('all tests skipped', [start, dict(test_pass, Action='skip'), *events[2:]],
                 'unlisted skipped test(s): TestExample'),
                ('all subtests skipped', [start, test_pass,
                                          dict(test_pass, Action='skip', Test='TestExample/child'), *events[2:]],
                 'unlisted skipped test(s): TestExample/child'),
                ('slash in subtest name', [start, test_pass,
                                           dict(test_pass, Action='skip', Test='TestExample/group/case'), *events[2:]],
                 'unlisted skipped test(s): TestExample/group/case'),
                ('expected skip', [start, dict(test_pass, Action='skip', Test='TestOperations'), *events[2:]],
                 ''),
                ('no tests reported', [start, *events[2:]], 'expected tests with a passing package result'),
                ('failed test', [start, dict(test_pass, Action='fail'), dict(end, Action='fail'), *events[3:]],
                 'mycelium/example: failed (TestExample)'),
            ]:
                with self.subTest(name=name):
                    packages.unlink(missing_ok=True)
                    report.unlink(missing_ok=True)
                    proof = subprocess.run(
                        [sys.executable, parser, '--package-report', packages, '--plan', plan, './example', './empty'],
                        input='\n'.join(map(json.dumps, stream)), env=env,
                        capture_output=True, text=True, timeout=5)
                    self.assertEqual(proof.returncode, bool(want_error), proof.stderr)
                    if want_error:
                        self.assertIn(want_error, report.read_text())
                        self.assertFalse(packages.exists())
                    else:
                        data = json.loads(packages.read_text())
                        outcome = {'TestOperations': 'skip'} if name == 'expected skip' else {'TestExample': 'pass'}
                        self.assertEqual(data[pkg]['tests'], outcome)
                        self.assertEqual(data['mycelium/empty']['result'], 'skip')

    def test_release_requires_a_passing_subtest(self):
        parser = Path(__file__).with_name('gate-test-output.py')
        for action in ('pass', 'skip'):
            events = [{'Action': result, 'Package': 'mycelium/example', **fields}
                      for result, fields in [(action, {'Test': 'TestExample/group/case'}),
                                              ('pass', {'Test': 'TestExample'}), ('pass', {})]]
            proof = subprocess.run([sys.executable, parser, './example'], input='\n'.join(map(json.dumps, events)),
                                   capture_output=True, text=True, timeout=5)
            self.assertEqual(proof.returncode, int(action == 'skip'), proof.stderr)

    def test_unwritable_step_summary_keeps_test_verdict_and_failure_report(self):
        parser = Path(__file__).with_name('gate-test-output.py')
        with tempfile.TemporaryDirectory() as folder:
            report = Path(folder) / 'failures.txt'
            env = dict(os.environ, GATE_FAILURE_REPORT=str(report), GITHUB_STEP_SUMMARY=folder)
            for action in ('pass', 'fail'):
                with self.subTest(action=action):
                    events = (
                        f'{{"Action":"{action}","Package":"mycelium/example","Test":"TestExample","Elapsed":0.1}}\n'
                        f'{{"Action":"{action}","Package":"mycelium/example","Elapsed":0.1}}\n'
                    )
                    proof = subprocess.run([sys.executable, parser, './example'], input=events,
                                           env=env, capture_output=True, text=True, timeout=5)
                    self.assertEqual(proof.returncode, int(action == 'fail'), proof.stderr)
                    self.assertIn('could not write the step summary', proof.stderr)
                    self.assertEqual(report.read_text(),
                                     'mycelium/example: failed (TestExample)\n' if action == 'fail' else '')

    def test_real_go_run_reports_slowest_tests_and_package_writes(self):
        scripts = Path(__file__).resolve().parent
        linux = Path('/proc/self/io').exists()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name, text in FIXTURE.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            report, step = root / 'failures.txt', root / 'step.md'
            wrapper = ['-exec', str(scripts / 'gate-test-io.py')] if linux else []
            go = subprocess.Popen(['go', 'test', '-json', '-count=1', *wrapper, './disk', './slow'],
                                  cwd=root, stdout=subprocess.PIPE)
            env = dict(os.environ, GATE_FAILURE_REPORT=str(report), GITHUB_STEP_SUMMARY=str(step))
            proof = subprocess.run([sys.executable, scripts / 'gate-test-output.py', './disk', './slow'],
                                   stdin=go.stdout, env=env, capture_output=True, text=True, timeout=300)
            go.stdout.close()
            self.assertEqual(go.wait(timeout=60), 1)
            self.assertEqual(proof.returncode, 1, proof.stderr)
            self.assertEqual(report.read_text(), 'mycelium/disk: failed (TestFails)\n')
            self.assertNotIn('gate-test-io:', proof.stdout)
            summary = proof.stdout.split('\n== test cost ==\n')[1].splitlines()
            self.assertEqual(step.read_text(), '```\n' + '\n'.join(summary) + '\n```\n')
            self.assertEqual(summary[0], 'slowest 3 of 3 top-level tests (wall seconds; parallel tests overlap):')
            # Under contention file.Sync can take longer than the deliberate sleep.
            times = {}
            for row in summary[1:4]:
                self.assertRegex(row, r'^ *\d+\.\d{2}s  \S+ \S+$')
                seconds, name = row.strip().split('s  ', 1)
                times[name] = float(seconds)
            self.assertEqual(set(times), {'mycelium/slow TestSlow', 'mycelium/disk TestWrites', 'mycelium/disk TestFails'})
            self.assertGreaterEqual(times['mycelium/slow TestSlow'], 0.3)
            self.assertEqual(list(times.values()), sorted(times.values(), reverse=True))
            if not linux:
                self.assertEqual(len(summary), 4, proof.stdout)
                return
            self.assertIn('largest disk writes for 2 of 2 packages', summary[4])
            disk, slow = summary[5:]
            written = re.match(r' *([\d.]+) MiB written, .* mycelium/disk$', disk)
            self.assertTrue(written and float(written[1]) >= 8, disk)
            self.assertRegex(slow, r' 0\.\d MiB written, .* mycelium/slow$')


if __name__ == '__main__':
    unittest.main()
