"""Check the Mac join-step status icon has a spoken label."""

from pathlib import Path
import unittest


class EnrollmentAccessibility(unittest.TestCase):
    def test_join_icon_exposes_the_current_state(self):
        source = (Path(__file__).resolve().parents[1] /
                  "apps/macos-menubar/Sources/MyceliumMenuUI/JoinStepsView.swift").read_text()
        self.assertRegex(source, r"icon\(step\.state\)\s*\.frame\(width: 14\)\s*"
                                 r"\.accessibilityLabel\(Text\(step\.state\.rawValue\)\)")


if __name__ == "__main__":
    unittest.main()
