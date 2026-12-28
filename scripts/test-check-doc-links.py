"""Regression checks for renamed anchors and examples that resemble links."""
import contextlib
import importlib.util
import io
import pathlib
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("links", pathlib.Path(__file__).with_name("check-doc-links.py"))
links = importlib.util.module_from_spec(spec)
spec.loader.exec_module(links)


class LinkTests(unittest.TestCase):
    def test_paths_anchors_and_examples(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "docs").mkdir()
            (root / "docs/target.md").write_text(
                "# A `field` (#11)\n\n## Again\n\n## Again\n\n## Again-1\n\n## Again\n<a id='old'></a>\n"
            )
            source = root / "README.md"
            valid = ("[field](docs/target.md#a-field-11)\n[repeat](docs/target.md#again-1)\n"
                     "[numbered heading](docs/target.md#again-1-1)\n[last repeat](docs/target.md#again-2)\n"
                     "[legacy][old]\n\n[old]: docs/target.md#old\n"
                     "`data[metric][samples]`\n```md\n[example](missing.md)\n```\n")
            original = links.ROOT
            links.ROOT = root
            try:
                source.write_text(valid)
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(links.check(), 0)
                for broken, reason in (("[x](docs/target.md#renamed)", "missing anchor"),
                                       ("[x](gone.md)", "missing path"),
                                       ("[x][undefined]", "undefined reference")):
                    source.write_text(valid + broken)
                    errors = io.StringIO()
                    with contextlib.redirect_stderr(errors):
                        self.assertEqual(links.check(), 1)
                    self.assertIn(reason, errors.getvalue())
            finally:
                links.ROOT = original

    def test_angle_bracket_destinations_with_spaces(self):
        for markdown in ('[guide](<User Guide.md#setup> "Guide")\n',
                         '[guide][start]\n\n[start]: <User Guide.md#setup>\n'):
            with self.subTest(markdown=markdown), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                (root / "README.md").write_text(markdown)
                (root / "User").touch()
                original = links.ROOT
                links.ROOT = root
                try:
                    errors = io.StringIO()
                    with contextlib.redirect_stderr(errors), contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(links.check(), 1)
                    self.assertIn("missing path: User Guide.md#setup", errors.getvalue())
                    (root / "User Guide.md").write_text("# Setup\n")
                    with contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(links.check(), 0)
                finally:
                    links.ROOT = original


if __name__ == "__main__":
    unittest.main()
