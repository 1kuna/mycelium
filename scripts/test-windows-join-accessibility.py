"""Check that both forms of Windows enrollment progress have a step name."""

from pathlib import Path
import unittest
import xml.etree.ElementTree as ET


class EnrollmentAccessibility(unittest.TestCase):
    def test_progress_bars_use_the_visible_step_title(self):
        source = Path(__file__).resolve().parents[1] / "apps/windows-tray/WorkerWindow.xaml"
        ns = {"wpf": "http://schemas.microsoft.com/winfx/2006/xaml/presentation"}
        xaml_name = "{http://schemas.microsoft.com/winfx/2006/xaml}Name"
        template = ET.parse(source).find(".//wpf:ItemsControl.ItemTemplate/wpf:DataTemplate", ns)
        title = template.find(".//wpf:TextBlock[@Text='{Binding Title}']", ns)
        bars = template.findall(".//wpf:ProgressBar", ns)

        self.assertEqual(len(bars), 2)
        self.assertTrue(title.get(xaml_name), "the step title needs a name in the template")
        for bar in bars:
            self.assertEqual(bar.get("AutomationProperties.LabeledBy"),
                             "{Binding ElementName=" + title.get(xaml_name) + "}")


if __name__ == "__main__":
    unittest.main()
