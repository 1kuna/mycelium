#!/usr/bin/env python3
"""Make a deployed fleet version a public GitHub release that both apps update from.

v7-deploy.py runs this once the queue runs the version. The release holds the
exact fleet binaries and their signed manifest, the Mac app around the same
Mac binary, the Windows installer CI tested at this commit, and one update
feed per app. Rerun it after a failure: a published version is left alone.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from email.utils import format_datetime
from xml.sax.saxutils import escape, quoteattr

ROOT = Path(__file__).resolve().parents[1]
REPO = '1kuna/mycelium'
MAC, MSI = 'Mycelium-macOS-arm64.zip', 'Mycelium-Windows-amd64.msi'
BINARIES = ['myce-linux-amd64', 'myce-linux-arm64', 'myce-darwin-arm64']
APPS = ['apps', 'v7/wsl', 'v7/winaccount', 'v7/install/code.go', 'v7/install/discover*', 'v7/install/personal*']
KEY = ('mycelium-app-updates', 'ed25519')  # login keychain service and account
SIGNER = ROOT / 'apps/macos-menubar/.build/artifacts/sparkle/Sparkle/bin/sign_update'
CI_POLL, CI_TIMEOUT = 15, 1800

INSTALL = f"""**Mac (Apple silicon):** unzip `{MAC}`, move Mycelium to Applications and open it.

**Windows 11 (x64):** run `{MSI}`. It is unsigned, so if SmartScreen asks, choose **More info**, then **Run anyway**.

Run `myce invite --app` on a fleet machine and type the code into the app. It joins Off. An app you already have offers this version by itself.
"""


def out(*args, **kwargs):
    return subprocess.run(args, check=True, cwd=ROOT, text=True, stdout=subprocess.PIPE, **kwargs).stdout.strip()


def build_number(version):
    """What installers and updaters compare: year.month.minute of the month."""
    at = datetime.strptime(version.split('.')[2].split('-')[0], '%Y%m%d%H%M%S')
    return f'{at.year - 2000}.{at.month}.{at.day * 1440 + at.hour * 60 + at.minute}'


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def published(version):
    """None, 'draft' or 'public'."""
    view = subprocess.run(['gh', 'release', 'view', version, '--repo', REPO, '--json', 'isDraft'],
                          text=True, capture_output=True)
    if view.returncode:
        if 'not found' in view.stderr:
            return None
        raise ValueError('GitHub did not answer: ' + view.stderr.strip())
    return 'draft' if json.loads(view.stdout)['isDraft'] else 'public'


def fetch_msi(version, commit, dest):
    """CI keeps the installer, under its version, only after every installer test passed."""
    name = 'Mycelium-Windows-' + version
    deadline = time.monotonic() + CI_TIMEOUT
    while True:
        found = [a for a in json.loads(out('gh', 'api', f'repos/{REPO}/actions/artifacts?name={name}'))['artifacts']
                 if not a['expired'] and a['workflow_run']['head_sha'] == commit]
        if found:
            break
        if time.monotonic() > deadline:
            raise ValueError(f'no tested Windows installer for {version}: check windows-msi in main-quick for {commit}')
        time.sleep(CI_POLL)
    run = str(found[0]['workflow_run']['id'])
    subprocess.run(('gh', 'run', 'download', run, '--repo', REPO, '--name', name, '--dir', dest), check=True)


def notes(commit):
    """What changed since the previous public release: the apps first, then the fleet."""
    tags = json.loads(out('gh', 'release', 'list', '--repo', REPO, '--exclude-drafts', '--exclude-pre-releases',
                          '--limit', '1', '--json', 'tagName'))
    if not tags:
        return [], []
    tag = tags[0]['tagName']
    subprocess.run(('git', 'fetch', '-q', 'origin', 'tag', tag, '--no-tags'), check=True, cwd=ROOT)
    span = f'{tag}..{commit}'
    every = out('git', 'log', '--first-parent', '--format=%s', span).splitlines()
    apps = out('git', 'log', '--first-parent', '--format=%s', span, '--', *APPS).splitlines()
    return apps, [s for s in every if s not in apps]


def markdown(apps, fleet):
    text = INSTALL
    if apps:
        text += '\n## In the apps\n\n' + ''.join(f'- {s}\n' for s in apps)
    if fleet:
        text += '\n## In the fleet\n\n' + ''.join(f'- {s}\n' for s in fleet)
    return text


def sign_update(path):
    key = subprocess.run(['security', 'find-generic-password', '-s', KEY[0], '-a', KEY[1], '-w'],
                         text=True, capture_output=True)
    if key.returncode:
        raise ValueError(f'no update-signing key in the login keychain (service {KEY[0]})')
    return out(str(SIGNER), '--ed-key-file', '-', '-p', str(path), input=key.stdout)


def feed(version, path, apps, *, windows):
    """An appcast with this one version, read by Sparkle and NetSparkle."""
    lines = [re.sub(r' \(#\d+\)$', '', s) for s in apps] or ['Fixes and improvements to the fleet.']
    minimum = '' if windows else '<sparkle:minimumSystemVersion>14.0</sparkle:minimumSystemVersion>'
    enclosure = {'url': f'https://github.com/{REPO}/releases/download/{version}/{path.name}',
                 'length': str(path.stat().st_size), 'type': 'application/octet-stream',
                 'sparkle:edSignature': sign_update(path)}
    if windows:
        enclosure |= {'sparkle:os': 'windows', 'sparkle:version': build_number(version)}
    return f'''<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0" xmlns:sparkle="http://www.andymatuschak.org/xml-namespaces/sparkle">
<channel><title>Mycelium</title><item>
<title>{escape(version)}</title>
<pubDate>{format_datetime(datetime.now(timezone.utc))}</pubDate>
<sparkle:version>{build_number(version)}</sparkle:version>
<sparkle:shortVersionString>{escape(version)}</sparkle:shortVersionString>{minimum}
<description sparkle:format="plain-text">{escape(chr(10).join(lines))}</description>
<enclosure {' '.join(f'{k}={quoteattr(v)}' for k, v in enclosure.items())} />
</item></channel></rss>
'''


def check_private(files, private):
    """Refuse a file that names this Mac, its user's home or a private address."""
    # Short names would match random bytes, and the source itself is public.
    terms = {t.encode() for t in [str(Path.home()), socket.gethostname().split('.')[0], *private]
             if len(t) > 3 and subprocess.run(['git', 'grep', '-qF', t], cwd=ROOT).returncode}
    address = re.compile(rb'(?<![\d.])(?:10\.\d{1,3}|192\.168|172\.(?:1[6-9]|2\d|3[01])|100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7]))\.\d{1,3}\.\d{1,3}(?![\d.])')
    # Addresses the public source itself uses, as examples and in tests.
    known = set(subprocess.run(['git', 'grep', '-hoaE', r'[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+'], cwd=ROOT,
                               capture_output=True, check=True).stdout.split())
    for path in files:
        data = path.read_bytes()
        if any(t in data for t in terms):
            raise ValueError(f'{path.name} contains a private name or path from this Mac')
        if set(address.findall(data)) - known:
            raise ValueError(f'{path.name} contains a private address the source does not have')


def release(version, files, notary, *, draft=False, private=()):
    if not re.fullmatch(r'v7\.0\.\d{14}-g[0-9a-f]{9}', version):
        raise ValueError(f'{version} is not a release version')
    state = published(version)
    if state == 'public':
        return f'https://github.com/{REPO}/releases/tag/{version}'
    commit = out('git', 'rev-parse', version.rsplit('-g', 1)[1] + '^{commit}')
    manifest = json.loads((files / 'release.json').read_text())['manifest']
    if manifest['version'] != version or {a['file']: a['sha256'] for a in manifest['artifacts']} != {b: sha256(files / b) for b in BINARIES}:
        raise ValueError('the fleet binaries do not match their signed manifest')
    with tempfile.TemporaryDirectory(prefix='myce-apps-') as tmp:
        tmp = Path(tmp)
        for name in [*BINARIES, 'release.json']:
            shutil.copy2(files / name, tmp / name)
        fetch_msi(version, commit, tmp)
        # A caller reads this script's output for the release URL.
        subprocess.run((sys.executable, 'scripts/build-personal-mac.py', '--output', tmp / MAC, '--version', version,
                        '--build', build_number(version), '--worker', tmp / 'myce-darwin-arm64',
                        *(['--notary-args', json.dumps(notary)] if notary else [])), check=True, cwd=ROOT, stdout=sys.stderr)
        app = tmp / 'app'
        subprocess.run(('ditto', '-x', '-k', tmp / MAC, app), check=True)
        check_private([*(tmp / b for b in BINARIES), *(p for p in app.rglob('*') if p.is_file() and not p.is_symlink())], private)
        shutil.rmtree(app)
        apps, fleet = notes(commit)
        (tmp / 'appcast-macos.xml').write_text(feed(version, tmp / MAC, apps, windows=False))
        (tmp / 'appcast-windows.xml').write_text(feed(version, tmp / MSI, apps, windows=True))
        (tmp / 'SHA256SUMS').write_text(''.join(f'{sha256(p)}  {p.name}\n' for p in sorted(tmp.iterdir())))
        if state == 'draft':  # an interrupted upload or an older draft
            out('gh', 'release', 'delete', version, '--repo', REPO, '--yes')
        url = out('gh', 'release', 'create', version, *(str(p) for p in sorted(tmp.iterdir())), '--repo', REPO,
                  '--target', commit, '--title', f'Mycelium {version}', '--notes', markdown(apps, fleet), '--draft')
        if not draft:
            # Publishing is one step, so an app never sees half a release.
            url = out('gh', 'release', 'edit', version, '--repo', REPO, '--draft=false', '--latest')
    return url


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('version')
    p.add_argument('--files', required=True, type=Path, help='directory with the fleet binaries and release.json')
    p.add_argument('--notary-args', type=json.loads, help='JSON list of notarytool credential flags')
    p.add_argument('--private', type=json.loads, default=[], help='JSON list of names that must not appear in a public file')
    p.add_argument('--draft', action='store_true', help='stop at a draft only maintainers can see')
    args = p.parse_args()
    if not args.notary_args and not args.draft:
        p.error('a public Mac app must be notarized: pass --notary-args, or --draft')
    print(release(args.version, args.files.resolve(), args.notary_args, draft=args.draft, private=args.private))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        # Do not repeat argv: it can carry credentials.
        sys.exit('app release failed: ' + (f'{Path(str(exc.cmd[0])).name} exited {exc.returncode}' if isinstance(exc, subprocess.CalledProcessError) else str(exc)))
