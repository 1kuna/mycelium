#!/usr/bin/env python3
"""Build the Developer ID signed Apple silicon app around one myce binary."""
import argparse
import json
from pathlib import Path
import plistlib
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


def sign(path, identity, identifier=None):
    named = ('--identifier', identifier) if identifier else ()
    run('codesign', '--force', '--options', 'runtime', '--timestamp', *named, '--sign', identity, str(path), capture_output=True)
    if identifier:
        requirement = DEPLOY['REQUIREMENT'].replace(DEPLOY['IDENTIFIER'], identifier)
        run('codesign', '--verify', '--strict', '-R=' + requirement, str(path))


def build(output, version, number, worker, notary):
    identity = DEPLOY['developer_id']()
    with tempfile.TemporaryDirectory(prefix='myce-personal-mac-') as tmp:
        tmp = Path(tmp)
        app = tmp / 'Mycelium.app'
        contents = app / 'Contents'
        for name in ('MacOS', 'Helpers', 'Frameworks'):
            (contents / name).mkdir(parents=True)
        swift_args = ('swift', 'build', '--package-path', str(APP), '-c', 'release', '--arch', 'arm64')
        run(*swift_args, '--product', 'MyceliumMenuBar')
        bin_dir = Path(run(*swift_args, '--show-bin-path', text=True, capture_output=True).stdout.strip())
        binary = contents / 'MacOS' / 'Mycelium'
        shutil.copy2(bin_dir / 'MyceliumMenuBar', binary)
        # Debug symbols name this Mac's source paths.
        run('strip', '-S', '-x', str(binary), capture_output=True)
        run('install_name_tool', '-add_rpath', '@executable_path/../Frameworks', str(binary), capture_output=True)
        with (APP / 'Resources' / 'Info.plist').open('rb') as f:
            info = plistlib.load(f)
        info.update(CFBundleShortVersionString=number, CFBundleVersion=number, MyceRelease=version)
        with (contents / 'Info.plist').open('wb') as f:
            plistlib.dump(info, f)
        # The worker keeps its fleet signature: this is the binary the fleet runs.
        shutil.copy2(worker, contents / 'Helpers' / 'myce')
        run('codesign', '--verify', '--strict', '-R=' + DEPLOY['REQUIREMENT'], str(contents / 'Helpers' / 'myce'))
        sparkle = contents / 'Frameworks' / 'Sparkle.framework'
        run('ditto', str(bin_dir / 'Sparkle.framework'), str(sparkle))
        # Only sandboxed apps use Sparkle's XPC services.
        shutil.rmtree(sparkle / 'Versions' / 'B' / 'XPCServices')
        (sparkle / 'XPCServices').unlink()
        for part in ('Versions/B/Autoupdate', 'Versions/B/Updater.app', '.'):
            sign(sparkle / part, identity)
        sign(app, identity, MENU_ID)
        run('codesign', '--verify', '--deep', '--strict', str(app))
        archive = tmp / 'Mycelium-macOS-arm64.zip'
        args = ('ditto', '-c', '-k', '--sequesterRsrc', '--keepParent', str(app), str(archive))
        run(*args)
        if notary:
            run('xcrun', 'notarytool', 'submit', str(archive), *notary, '--wait', '--timeout', '15m')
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
    p.add_argument('--version', required=True, help='the fleet release the worker binary reports')
    p.add_argument('--build', required=True, help='the number updates compare')
    p.add_argument('--worker', required=True, type=Path, help='the signed myce-darwin-arm64 of that release')
    p.add_argument('--notary-args', type=json.loads, help='JSON list of notarytool credential flags')
    args = p.parse_args()
    try:
        build(args.output.resolve(), args.version, args.build, args.worker.resolve(), args.notary_args)
    except subprocess.CalledProcessError as exc:
        p.exit(1, f'{exc.cmd[0]} exited {exc.returncode}\n')
