"""The profile supplies a timeout, permits overrides and preserves Go's exit.
Gate and test runs keep the shared Go build cache bounded (#2655)."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

OLD = 946684800  # 2000-01-01, far outside the trim grace period.
CACHE_CAP = 1 << 20
CACHE_ENV = {'GATE_GOCACHE_CAP_GB': str(CACHE_CAP / (1 << 30))}


def old_cache_entry(cache, name):
    """Add a stale build-cache object, as a finished run leaves behind."""
    path = Path(cache) / '00' / name
    path.parent.mkdir(exist_ok=True)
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
    def test_gate_wrapper(self):
        script = Path(__file__).resolve().with_name('gate-profile.sh')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for tool in ('git', 'uv'):
                (root / tool).write_text('#!/bin/sh\nexit 0\n')
                (root / tool).chmod(0o755)
            (root / 'go').write_text(
                '#!/bin/sh\nif [ "$1" = env ]; then echo go1.25.6; '
                'else printf "%s\\n" "$*" > go-args; fi\n')
            (root / 'go').chmod(0o755)
            (root / 'scripts').mkdir()
            (root / 'scripts/gate.sh').write_text(
                '#!/bin/sh\nprintf "%s\\n" "$@" > gate-args\nexit 0\n')
            (root / 'scripts/gate.sh').chmod(0o755)
            run = subprocess.run(['bash', str(script)], cwd=root,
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
            (root / 'scripts/gate.sh').write_text('#!/bin/sh\nexit 7\n')
            (root / 'gate-result.txt').unlink()
            run = subprocess.run(['bash', str(script)], cwd=root,
                                 env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH']),
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 7, run.stderr)
            self.assertFalse((root / 'gate-result.txt').exists())
            self.assertEqual((root / 'gate-failures.txt').read_text(), 'gate full execution: exit 7\n')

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
if [ "$1" = env ]; then echo {cache}; exit 0; fi
if [ "$1" = mod ]; then exit 0; fi
printf '%s\\n' "$@" > args
printf 'fixture output\\n'
dd if=/dev/zero of={cache}/00/written-by-run bs=1048576 count=2 2>/dev/null
touch -t 200001010000 {cache}/00/written-by-run
exit 7
''')
            (root / 'go').chmod(0o755)
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH'], **CACHE_ENV)
            for args in (['./...'], ['-timeout', '22m', './...'], ['-timeout=22m', './...']):
                with self.subTest(args=args):
                    forwarded = [*args, '-args', 'dogfood argument with spaces']
                    run = subprocess.run(['bash', str(script), *forwarded], cwd=root, env=env,
                                         capture_output=True, text=True)
                    self.assertEqual(run.returncode, 7, run.stderr)
                    argv = (root / 'args').read_text().splitlines()
                    self.assertEqual(argv[-len(forwarded):], forwarded)
                    timeouts = [arg.split('=', 1)[1] if '=' in arg else argv[i+1]
                                for i, arg in enumerate(argv) if arg == '-timeout' or arg.startswith('-timeout=')]
                    self.assertEqual(timeouts[-1], '15m' if len(args) == 1 else '22m')
                    self.assertIn('fixture output', (root / 'go-test-log.jsonl').read_text())
                    self.assertEqual((root / 'go-test-result.txt').read_text(), 'go test: exit=7\n')
                    self.assertEqual(list(cache.rglob('*-by-run')), [], 'a failed run left its build cache growth')

    def test_gate_bounds_build_cache(self):
        """A failing gate trims stale cache before it builds and after it exits."""
        source = Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'scripts').mkdir()
            for name in ('gate.sh', 'trim-go-cache.py'):
                shutil.copy(source / name, root / 'scripts' / name)
            cache = fake_cache(root)
            stale = old_cache_entry(cache, 'stale-d/myce')
            tool_state = cache / 'tool-state'
            tool_state.write_bytes(b'keep')
            (root / 'bin').mkdir()
            (root / 'bin/uv').write_text('#!/bin/sh\nexit 1\n')
            (root / 'bin/go').write_text(f'''#!/bin/sh
case "$1" in
env) if [ "$2" = GOCACHE ]; then echo {cache}; else echo {root}/mod; fi ;;
build) if [ -e {stale.parent} ]; then echo kept; else echo trimmed; fi > {root}/build-saw
       mkdir {cache}/00/written-by-run
       dd if=/dev/zero of={cache}/00/written-by-run/myce bs=1048576 count=2 2>/dev/null
       touch -t 200001010000 {cache}/00/written-by-run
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
            self.assertEqual(list(cache.rglob('*-by-run')), [], 'the failed gate left its build cache growth')
            self.assertEqual(tool_state.read_bytes(), b'keep')
            sizes = [(int(words[2]), int(words[5])) for words in map(str.split, run.stdout.splitlines())
                     if words[:2] == ['go', 'cache:']]
            self.assertEqual(len(sizes), 2, run.stdout)
            for before, after in sizes:
                self.assertGreater(before, CACHE_CAP)
                self.assertLessEqual(after, CACHE_CAP)


if __name__ == '__main__':
    unittest.main()
