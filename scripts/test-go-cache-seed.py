"""A packed Go cache seed warms attempts in any checkout, and nothing a job
or another process writes reaches the seed or a later build."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "skills/mycelium/scripts/go-cache-seed.py"
MAIN = 'package main\n\nimport "fmt"\n\nfunc main() { fmt.Println("hi") }\n'
TEST = 'package main\n\nimport "testing"\n\nfunc TestHi(t *testing.T) {}\n'


def project(path, module):
    path.mkdir(parents=True)
    (path / "go.mod").write_text(f"module {module}\n\ngo 1.25\n")
    (path / "main.go").write_text(MAIN)
    (path / "main_test.go").write_text(TEST)
    return path


def files(cache):
    return {p.relative_to(cache).as_posix() for p in cache.rglob("*")
            if p.is_file() and p.name != "trim.txt"}


class GoCacheSeedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        cls.env = {k: v for k, v in os.environ.items()
                   if not k.startswith(("GO", "MYCE_"))} | {"GOTOOLCHAIN": "local", "GOPROXY": "off"}
        producer = project(root / "producer", "example.com/a")
        out = subprocess.run(
            [sys.executable, SCRIPT, "pack", root / "seed.tar.gz", "--", "sh", "-c", "go vet ./... && go test ./..."],
            cwd=producer, env=cls.env, text=True, capture_output=True, check=True).stdout
        cls.tree = re.search(r"--tree ([0-9a-f]{64})", out)[1]
        cls.unpacked = int(re.search(r"unpacked_bytes: (\d+)", out)[1])
        cls.archive = root / "seed.tar.gz"

    @classmethod
    def tearDownClass(cls):
        for p in Path(cls.tmp.name).rglob("*"):
            if not p.is_symlink():
                p.chmod(0o755 if p.is_dir() else 0o644)
        cls.tmp.cleanup()

    def stage(self):
        """Unpack the archive read-only, as the worker stages a shared input."""
        seed = Path(tempfile.mkdtemp(dir=self.tmp.name))
        with tarfile.open(self.archive) as tar:
            members = tar.getmembers()
            tar.extractall(seed)  # our own archive
        self.assertEqual(self.unpacked, sum(m.size for m in members))
        for p in seed.rglob("*"):
            if p.is_file():
                p.chmod(0o444)
        return seed

    def attempt(self, seed, *command, tree=None):
        root = Path(tempfile.mkdtemp(dir=self.tmp.name))
        work = project(root / "work", "example.com/a")
        (root / "scratch").mkdir()
        env = self.env | {"MYCE_SCRATCH_DIR": str(root / "scratch")}
        result = subprocess.run(
            [sys.executable, SCRIPT, "exec", "--tree", tree or self.tree, "--bytes", str(self.unpacked), "--seed", seed, "--",
             *command], cwd=work, env=env, text=True, capture_output=True)
        return result, root / "scratch" / "go-build"

    def test_seeded_build_in_another_checkout_writes_nothing_new(self):
        seed = self.stage()
        before = {p: p.read_bytes() for p in seed.rglob("*") if p.is_file()}
        result, cache = self.attempt(seed, "go", "vet", "./...")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("seeded from", result.stderr)
        self.assertEqual(files(seed / "go-build"), files(cache))
        self.assertEqual(before, {p: p.read_bytes() for p in seed.rglob("*") if p.is_file()})

    def test_seed_never_holds_test_results(self):
        result, _ = self.attempt(self.stage(), "go", "test", "./...")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertNotIn("(cached)", result.stdout)

    def test_changed_seed_fails_before_the_command(self):
        for change in ("extra", "edit", "link"):
            with self.subTest(change):
                seed = self.stage()
                shard = seed / "go-build" / "ab"
                shard.mkdir(exist_ok=True)
                victim = next(p for p in (seed / "go-build").rglob("*-d") if p.is_file() and p.stat().st_size)
                if change == "extra":
                    (shard / ("ab" * 32 + "-a")).write_text("planted")
                elif change == "edit":
                    victim.chmod(0o644)
                    original = victim.read_bytes()
                    victim.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                else:
                    (shard / ("cd" * 32 + "-d")).symlink_to(victim)
                result, _ = self.attempt(seed, "touch", "ran")
                self.assertEqual(3, result.returncode, result.stderr)
                self.assertIn("does not match --tree", result.stderr)

    def test_other_toolchain_starts_empty(self):
        seed = self.stage()
        meta = seed / "myce-go-seed.json"
        meta.chmod(0o644)
        meta.write_text(json.dumps(json.loads(meta.read_text()) | {"go": "go1.0"}))
        result, cache = self.attempt(seed, "go", "env", "GOCACHE")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("empty cache", result.stderr)
        self.assertEqual(str(cache), result.stdout.strip())
        self.assertEqual(set(), files(cache))

    def test_exec_needs_attempt_scratch(self):
        env = self.env | {"MYCE_SCRATCH_DIR": "relative"}
        result = subprocess.run([sys.executable, SCRIPT, "exec", "--tree", self.tree, "--bytes", str(self.unpacked), "--",
                                 "true"], env=env, text=True, capture_output=True)
        self.assertEqual(2, result.returncode)
        self.assertIn("MYCE_SCRATCH_DIR", result.stderr)


if __name__ == "__main__":
    if shutil.which("go") is None:
        raise SystemExit("go is required")
    unittest.main()
