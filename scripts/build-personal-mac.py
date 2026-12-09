#!/usr/bin/env python3
"""Build the Developer ID signed Apple silicon personal installer."""
import argparse
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / 'apps' / 'macos-menubar'
DEPLOY = runpy.run_path(str(ROOT / 'scripts' / 'v7-deploy.py'))
MENU_ID = 'io.github.1kuna.mycelium.personal'


def run(*args, **kwargs):
    return subprocess.run(args, check=True, cwd=ROOT, **kwargs)


def sign(path, identifier, identity):
    run('codesign', '--force', '--options', 'runtime', '--timestamp', '--identifier', identifier,
        '--sign', identity, str(path), capture_output=True)
    requirement = DEPLOY['REQUIREMENT'].replace(DEPLOY['IDENTIFIER'], identifier)
    run('codesign', '--verify', '--strict', '-R=' + requirement, str(path))


def build(output, version, notary_profile):
    identity = DEPLOY['developer_id']()
    with tempfile.TemporaryDirectory(prefix='myce-personal-mac-') as tmp:
        tmp = Path(tmp)
        stage = tmp / 'package'
        app = stage / 'Mycelium.app'
        contents = app / 'Contents'
        (contents / 'MacOS').mkdir(parents=True)
        (contents / 'Helpers').mkdir()
        swift_args = ('swift', 'build', '--package-path', str(APP), '-c', 'release', '--arch', 'arm64')
        run(*swift_args, '--product', 'MyceliumMenuBar')
        bin_dir = run(*swift_args, '--show-bin-path', text=True, capture_output=True).stdout.strip()
        shutil.copy2(Path(bin_dir) / 'MyceliumMenuBar', contents / 'MacOS' / 'Mycelium')
        shutil.copy2(APP / 'Resources' / 'Info.plist', contents / 'Info.plist')
        worker = contents / 'Helpers' / 'myce'
        run('go', 'build', '-trimpath', '-ldflags', '-X main.version=' + version, '-o', str(worker), './v7/cmd',
            env=dict(os.environ, GOOS='darwin', GOARCH='arm64', CGO_ENABLED='1', GOWORK='off'))
        sign(worker, DEPLOY['IDENTIFIER'], identity)
        sign(app, MENU_ID, identity)
        run('codesign', '--verify', '--deep', '--strict', str(app))
        (stage / 'Applications').symlink_to('/Applications')
        image = tmp / 'install.dmg'
        run('hdiutil', 'create', '-volname', 'Mycelium', '-srcfolder', str(stage),
            '-format', 'UDZO', '-ov', str(image), capture_output=True)
        # Sign the disk image that Gatekeeper sees before the app is copied.
        run('codesign', '--force', '--timestamp', '--identifier', MENU_ID + '.dmg',
            '--sign', identity, str(image), capture_output=True)
        if notary_profile:
            run('xcrun', 'notarytool', 'submit', str(image), '--keychain-profile', notary_profile, '--wait', '--timeout', '15m')
            run('xcrun', 'stapler', 'staple', str(image))
            run('xcrun', 'stapler', 'validate', str(image))
        run('hdiutil', 'verify', str(image), capture_output=True)
        output.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(image, output)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--version', required=True, help='the fleet release at the source revision being built')
    p.add_argument('--notary-profile', help='keychain profile for Apple notarization')
    args = p.parse_args()
    try:
        build(args.output.resolve(), args.version, args.notary_profile)
    except subprocess.CalledProcessError as exc:
        p.exit(1, f'{exc.cmd[0]} exited {exc.returncode}\n')
