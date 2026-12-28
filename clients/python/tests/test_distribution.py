"""Check the wheel contains only the intended top-level package."""
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile


class DistributionTests(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec("setuptools"), "requires the wheel build backend")
    def test_wheel_excludes_unrelated_source_directories(self):
        source = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("pyproject.toml", "README.md"):
                shutil.copyfile(source / name, root / name)
            shutil.copytree(source / "src" / "mycelium", root / "src" / "mycelium",
                            ignore=shutil.ignore_patterns("__pycache__"))
            unrelated = root / "src" / "local_notes"
            unrelated.mkdir()
            (unrelated / "fixture.py").write_text('EXAMPLE = "generated marker"\n', encoding="utf-8")

            result = subprocess.run(
                [sys.executable, "-c", 'from setuptools import build_meta; build_meta.build_wheel("dist")'],
                cwd=root, env={"PATH": os.defpath, "HOME": str(root), "SYSTEMROOT": os.environ.get("SYSTEMROOT", "")},
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            wheel, = (root / "dist").glob("*.whl")
            with zipfile.ZipFile(wheel) as archive:
                members = archive.namelist()
            self.assertIn("mycelium/__init__.py", members)
            self.assertNotIn("local_notes/fixture.py", members)
