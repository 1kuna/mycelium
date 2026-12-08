#!/usr/bin/env python3
"""Deploy the checked-out v7 commit to the whole fleet in one command.

Build every target in parallel, sign the Mac binary, publish and sign the
release on the publisher, approve it, then wait while the queue installs it
on itself and each worker converges. Print a receipt of each machine's
version and time. Tests run after the approval and only report: they never
hold the rollout (docs/operations.md#deploy-a-v7-hotfix).
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time

IDENTIFIER = 'io.github.1kuna.mycelium'
REQUIREMENT = ('anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] '
               f'exists and identifier "{IDENTIFIER}"')
TARGETS = [('linux', 'amd64', '0'), ('linux', 'arm64', '0'), ('darwin', 'arm64', '1')]
POLL = 0.5  # seconds between status reads: the receipt's time resolution
WAITING = ('silent', 'unknown')  # machines not checking in now are not waited for


def run(*args, capture=True, env=None, stdin=None):
    return subprocess.run(args, check=True, text=True, env=env, input=stdin,
                          stdout=subprocess.PIPE if capture else None).stdout


def developer_id():
    """MYCE_DEVELOPER_ID, else this Mac's Developer ID Application identity. Never printed."""
    if os.environ.get('MYCE_DEVELOPER_ID'):
        return os.environ['MYCE_DEVELOPER_ID']
    for line in run('security', 'find-identity', '-v', '-p', 'codesigning').splitlines():
        if '"Developer ID Application:' in line:
            return line.split()[1]
    raise ValueError('no Developer ID Application identity in the keychain; set MYCE_DEVELOPER_ID')


def build(out, version):
    procs = []
    for osname, arch, cgo in TARGETS:
        env = dict(os.environ, GOOS=osname, GOARCH=arch, CGO_ENABLED=cgo, GOWORK='off')
        procs.append(subprocess.Popen(
            ['go', 'build', '-trimpath', '-ldflags', f'-X main.version={version}',
             '-o', str(out / f'myce-{osname}-{arch}'), './v7/cmd'], env=env))
    if any(p.wait() for p in procs):
        raise ValueError('build failed')


def sign(binary, version):
    subprocess.run(['codesign', '--force', '--options', 'runtime', '--timestamp', '--identifier', IDENTIFIER,
                    '--sign', developer_id(), str(binary)], check=True, capture_output=True)
    run('codesign', '--verify', '--strict', '-R=' + REQUIREMENT, str(binary))
    if json.loads(run(str(binary), 'version'))['version'] != version:
        raise ValueError('the Mac binary reports another version')


# One round trip: unpack the artifacts into a private folder beside the
# releases, sign the manifest there with the publisher's own key (it never
# leaves the publisher), move the folder into place, and return the signed
# manifest and the public trust the approval names.
PUBLISH = r'''set -eu
D={dir}; V={version}
test ! -e "$D/$V"
S=$(mktemp -d "$D/.$V.XXXXXX")
tar xf - -C "$S"
case "$(uname -s)/$(uname -m)" in
Linux/x86_64) B=myce-linux-amd64 ;; Linux/aarch64) B=myce-linux-arm64 ;; Darwin/arm64) B=myce-darwin-arm64 ;;
*) echo "publisher platform $(uname -sm) has no release binary" >&2; exit 1 ;;
esac
"$S/$B" release manifest --dir "$S" --version "$V" --signing-key {key} >&2
chmod 755 "$S"
mv "$S" "$D/$V"
for f in "$D/$V/release.json" {public} {ca}; do base64 < "$f" | tr -d '\n'; echo; done
'''


def publish(cfg, out, version):
    script = PUBLISH.format(dir=cfg['publisher_dir'], version=shlex.quote(version), key=cfg['signing_key'],
                            public=cfg['public_key'], ca=cfg.get('ca', ''))
    tar = subprocess.run(['tar', 'cf', '-', '-C', str(out)] + [f'myce-{o}-{a}' for o, a, _ in TARGETS],
                         check=True, capture_output=True).stdout
    reply = subprocess.run(shlex.split(cfg['publisher_sh']) + [script], input=tar, check=True,
                           stdout=subprocess.PIPE).stdout.decode().split()
    names = ['release.json', 'public.pem'] + (['ca.pem'] if cfg.get('ca') else [])
    if len(reply) != len(names):
        raise ValueError('publisher reply is incomplete')
    for name, data in zip(names, reply):
        (out / name).write_bytes(base64.b64decode(data))


def status(cli, auth):
    try:
        return json.loads(run(cli, 'status', '--sections', 'machines', *auth))
    except (subprocess.CalledProcessError, ValueError):
        return None  # the queue is restarting into the release


def changed_packages(previous):
    """Packages under v7 changed since the running release's commit; all of v7 when that is unknown."""
    commit = previous.rpartition('-g')[2] if '-g' in previous else ''
    if not commit or subprocess.run(['git', 'cat-file', '-e', commit + '^{commit}'], capture_output=True).returncode:
        return ['./v7/...']
    files = run('git', 'diff', '--name-only', f'{commit}..HEAD', '--', 'v7').split()
    return sorted({'./' + str(Path(f).parent) for f in files if f.endswith('.go')})


def tests(packages, log):
    """go vet plus the touched packages' tests: report only."""
    commands = [['go', 'vet', './v7/...']] + ([['go', 'test', *packages]] if packages else [])
    with log.open('w') as out:
        codes = [subprocess.run(cmd, stdout=out, stderr=subprocess.STDOUT).returncode for cmd in commands]
    return 'PASS' if not any(codes) else 'FAIL'


def deploy(cfg, skip_tests, timeout):
    start = time.monotonic()
    phases = {}

    def mark(name, since):
        phases[name] = round(time.monotonic() - since, 1)
        print(f'{name}: {phases[name]} s', file=sys.stderr, flush=True)
        return time.monotonic()

    if (platform.system(), platform.machine()) != ('Darwin', 'arm64'):
        raise ValueError('run on the signing Mac (macOS arm64)')
    if run('git', 'status', '--porcelain', '--', 'v7', 'go.mod', 'go.sum').strip():
        raise ValueError('v7 has uncommitted changes; deploy a commit')
    commit = run('git', 'rev-parse', 'HEAD').strip()
    version = f"v7.0.{datetime.now(timezone.utc):%Y%m%d%H%M%S}-g{commit[:9]}"
    auth = ['--config', cfg['myce_config']] if cfg.get('myce_config') else []
    out = Path(tempfile.mkdtemp(prefix='myce-deploy-'))
    ledger = Path(cfg.get('ledger', Path.home() / '.local/state/mycelium/deploys')).expanduser() / version
    ledger.mkdir(parents=True)
    print(f'deploying {version}', file=sys.stderr, flush=True)
    try:
        t = time.monotonic()
        build(out, version)
        t = mark('build', t)
        cli = str(out / 'myce-darwin-arm64')
        sign(out / 'myce-darwin-arm64', version)
        t = mark('sign', t)
        publish(cfg, out, version)
        t = mark('publish', t)
        before = status(cli, auth)
        if before is None:
            raise ValueError('queue status unreadable before approval')
        expected = {m['id'] for m in before.get('hyphas') or [] if m.get('version') and m.get('state') not in WAITING}
        approve = [cli, 'release', 'approve', '--release-manifest', str(out / 'release.json'),
                   '--release-key', str(out / 'public.pem'), '--release-url',
                   cfg['publisher_url'].rstrip('/') + '/' + version, *auth]
        if cfg.get('ca'):
            approve += ['--release-ca', str(out / 'ca.pem')]
        run(*approve)
        approved = t = mark('approve', t)

        result = {}
        if not skip_tests:
            packages = changed_packages(before.get('queue_release', ''))
            log = ledger / 'tests.log'
            worker = threading.Thread(target=lambda: result.update(tests=tests(packages, log), packages=packages, log=str(log)))
            worker.start()

        converged = {}
        while time.monotonic() - approved < timeout:
            s = status(cli, auth)
            now = round(time.monotonic() - start, 1)
            if s and s.get('queue_release') == version:
                converged.setdefault('queue', now)
                for m in s.get('hyphas') or []:
                    if m.get('version') == version:
                        converged.setdefault(m['id'], now)
                if expected <= converged.keys():
                    break
            time.sleep(POLL)
        mark('converge', t)
        final = status(cli, auth) or {}
        machines = [{'machine': m['id'], 'version': m.get('version', ''), 'state': m.get('state', ''),
                     'converged_s': converged.get(m['id'])} for m in final.get('hyphas') or []]
        receipt = {'version': version, 'commit': commit, 'phases_s': phases,
                   'queue': {'version': final.get('queue_release'), 'converged_s': converged.get('queue')},
                   'machines': machines,
                   'total_s': max([v for v in converged.values()] or [round(time.monotonic() - start, 1)]),
                   'all_converged': 'queue' in converged and expected <= converged.keys()}
        print(f"queue {receipt['queue']['version']} at {receipt['queue']['converged_s']} s", file=sys.stderr)
        for m in machines:
            when = f"at {m['converged_s']} s" if m['converged_s'] is not None else f"not converged ({m['state']})"
            print(f"{m['machine']} {m['version']} {when}", file=sys.stderr)
        print(f"deployed {version} to {'every machine' if receipt['all_converged'] else 'part of the fleet'} "
              f"in {receipt['total_s']} s", file=sys.stderr, flush=True)
        if not skip_tests:
            print('tests running after the deploy (report only)...', file=sys.stderr, flush=True)
            worker.join()
            receipt.update(result)
            tested = ' '.join(result['packages']) or 'nothing (no v7 package changed since the running release)'
            print(f"tests {result['tests']}: go vet ./v7/..., go test {tested} ({result['log']})", file=sys.stderr)
        (ledger / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
        print(json.dumps(receipt, indent=2))
        return 0 if receipt['all_converged'] else 1
    finally:
        shutil.rmtree(out)  # rebuildable; the release itself lives on the publisher


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('config', type=Path, help='private deploy config (JSON; see docs/operations.md#deploy-a-v7-hotfix)')
    p.add_argument('--skip-tests', action='store_true', help='skip the report-only tests after the deploy')
    p.add_argument('--timeout', type=float, default=300,
                   help='seconds to wait for convergence after approval before printing a partial receipt')
    args = p.parse_args()
    cfg = json.loads(args.config.read_text())
    return deploy(cfg, args.skip_tests, args.timeout)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as exc:
        # Do not repeat argv: codesign's carries the private identity.
        print('deploy failed: ' + (f'{exc.cmd[0]} exited {exc.returncode}' if isinstance(exc, subprocess.CalledProcessError) else str(exc)),
              file=sys.stderr)
        sys.exit(1)
