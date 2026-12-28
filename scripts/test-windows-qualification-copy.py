"""Keep the Windows qualification estimate honest about setup and cleanup."""
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class WindowsQualificationCopyTests(unittest.TestCase):
    def test_tray_does_not_promise_the_whole_flow_fits_in_two_minutes(self):
        source = (ROOT / "apps/windows-tray/WorkerWindow.xaml.cs").read_text()
        qualify = source.split("private async Task Qualify", 1)[1].split("private void Toggle", 1)[0]
        self.assertIn('Qualification.Text = "Testing the GPU and drive.', qualify)
        self.assertIn('StepEvent("checks", "running",', qualify)
        self.assertNotIn("up to two minutes", qualify.lower())


if __name__ == "__main__":
    unittest.main()
