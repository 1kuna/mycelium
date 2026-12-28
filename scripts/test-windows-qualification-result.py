#!/usr/bin/env python3
import re
from pathlib import Path

helper = Path("v7/cmd/qualify_windows.go").read_text()
window = Path("apps/windows-tray/WorkerWindow.xaml.cs").read_text()
failure = re.search(r'result = "([^"]+)" \+ err.Error\(\)', helper)
if not failure:
    raise SystemExit("qualification helper no longer uses the expected failure response")

start = window.index('Qualification.Text = await Call("qualify"')
end = window.index("catch (Exception", start)
result_handling = window[start:end]
prefix = failure[1].strip()
if f'StartsWith("{prefix}", StringComparison.Ordinal)' not in result_handling or (
    'passed ? "done" : "failed"' not in result_handling
):
    raise SystemExit("qualification failure is reported as done")
