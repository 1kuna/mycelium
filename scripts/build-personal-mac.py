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
        app = tmp / 'Mycelium.app'
        contents = app / 'Contents'
        (contents / 'MacOS').mkdir(parents=True)
        (contents / 'Helpers').mkdir()
        swift_args = ('swift', 'build', '--package-path', str(APP), '-c', 'release', '--arch', 'arm64')
        run(*swift_args, '--product', 'MyceliumMenuBar')
        bin_dir = run(*swift_args, '--show-bin-path', text=True, capture_output=True).stdout.strip()
        shutil.copy2(Path(bin_dir) / 'MyceliumMenuBar', contents / 'MacOS' / 'Mycelium')
        shutil.copy2(APP / 'Resources' / 'Info.plist', contents / 'Info.plist')
        resources = contents / 'Resources'
        run('python3', str(ROOT / 'scripts' / 'build-icons.py'), 'mac', '--out', str(resources))
        shutil.copy2(ROOT / 'assets' / 'logo' / 'mark.svg', resources / 'MenuBarMark.svg')
        worker = contents / 'Helpers' / 'myce'
        run('go', 'build', '-trimpath', '-ldflags', '-X main.version=' + version, '-o', str(worker), './v7/cmd',
            env=dict(os.environ, GOOS='darwin', GOARCH='arm64', CGO_ENABLED='1', GOWORK='off'))
        sign(worker, DEPLOY['IDENTIFIER'], identity)
        sign(app, MENU_ID, identity)
        run('codesign', '--verify', '--deep', '--strict', str(app))
        archive = tmp / 'Mycelium-macOS-arm64.zip'
        args = ('ditto', '-c', '-k', '--sequesterRsrc', '--keepParent', str(app), str(archive))
        run(*args)
        if notary_profile:
            run('xcrun', 'notarytool', 'submit', str(archive), '--keychain-profile', notary_profile, '--wait', '--timeout', '15m')
            run('xcrun', 'stapler', 'staple', str(app))
            run('xcrun', 'stapler', 'validate', str(app))
            run('syspolicy_check', 'distribution', str(app))
            archive.unlink()
            run(*args)
        output.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(archive, output)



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
