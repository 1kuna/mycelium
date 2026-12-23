#!/usr/bin/env python3
"""Publish the Mac and Windows lending apps from one main commit.

Both land in one release marked latest, so the download links never change:
https://github.com/1kuna/mycelium/releases/latest/download/FILE
"""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
MAC, MSI = 'Mycelium-macOS-arm64.zip', 'Mycelium-Windows-amd64.msi'
NOTES = f"""Lend a personal computer to your Mycelium fleet. It joins Off and lends only while you switch it On.

**Mac (Apple silicon):** unzip `{MAC}`, move Mycelium to Applications and open it.

**Windows 11 (x64):** run `{MSI}`. It is unsigned, so if SmartScreen asks, choose **More info**, then **Run anyway**.

Then run `myce invite --app` on a fleet machine and type the code into the app.
"""


def out(*args):
    return subprocess.run(args, check=True, cwd=ROOT, text=True, capture_output=True).stdout.strip()


def windows_run(sha):
    """The passing manual main-quick run at sha, which keeps the tested MSI."""
    runs = json.loads(out('gh', 'run', 'list', '--workflow', 'main-quick.yml', '--event', 'workflow_dispatch',
                          '--commit', sha, '--status', 'success', '--limit', '1', '--json', 'databaseId'))
    return str(runs[0]['databaseId']) if runs else None


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--version', required=True, help='the fleet release deployed from this commit')
    p.add_argument('--notary-profile', required=True, help='keychain profile for Apple notarization')
    args = p.parse_args()
    out('git', 'fetch', 'origin', 'main')
    sha = out('git', 'rev-parse', 'HEAD')
    if out('git', 'status', '--porcelain') or out('git', 'merge-base', 'HEAD', 'origin/main') != sha:
        p.error('run this from a clean checkout of a commit on main')
    run = windows_run(sha)
    if not run:
        p.error('no tested MSI for this commit: run gh workflow run main-quick.yml --ref main, wait for it to pass, then repeat')
    with tempfile.TemporaryDirectory(prefix='myce-apps-') as tmp:
        subprocess.run(('gh', 'run', 'download', run, '--name', 'Mycelium-Windows-amd64', '--dir', tmp), check=True, cwd=ROOT)
        subprocess.run(('python3', 'scripts/build-personal-mac.py', '--output', f'{tmp}/{MAC}', '--version', args.version,
                        '--notary-profile', args.notary_profile), check=True, cwd=ROOT)
        print(out('gh', 'release', 'create', f'apps-{sha[:9]}', f'{tmp}/{MAC}', f'{tmp}/{MSI}', '--target', sha,
                  '--title', 'Mycelium for Mac and Windows', '--notes', NOTES, '--latest'))


if __name__ == '__main__':
    main()
