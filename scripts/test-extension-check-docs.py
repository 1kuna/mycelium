"""Keep the adapter guide and embedded skill aligned on check deadlines."""
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


class ExtensionCheckDocsTests(unittest.TestCase):
    def test_adapter_guide_matches_skill_default(self):
        skill = (ROOT / "skills/mycelium/references/execution.md").read_text()
        guide = (ROOT / "docs/adapter.md").read_text().split("## Install and qualify", 1)[1]
        default = "By default the check runs until it exits or is cancelled."
        self.assertIn(default, " ".join(skill.split()))
        self.assertIn(default, " ".join(guide.split()))


if __name__ == "__main__":
    unittest.main()
