#!/usr/bin/env python3
"""Deploy the checked-out v7 commit to the whole fleet in one command.

Build every target in parallel, sign the Mac binary and check the changes
since the running release. Only then publish, approve and wait for the queue
and workers to converge. See docs/operations.md#deploy-a-v7-hotfix.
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
import subprocess
import sys
import tempfile
import time

IDENTIFIER = 'io.github.1kuna.mycelium'
REQUIREMENT = ('anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] '
               f'exists and identifier "{IDENTIFIER}"')
TARGETS = [('linux', 'amd64', '0'), ('linux', 'arm64', '0'), ('darwin', 'arm64', '1')]
POLL = 0.5  # seconds between status reads: the receipt's time resolution
CI_POLL, CI_TIMEOUT = 15, 1800  # seconds; CI usually finishes before the Mac tests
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
    def target(spec):
        osname, arch, cgo = spec
        env = dict(os.environ, GOOS=osname, GOARCH=arch, CGO_ENABLED=cgo, GOWORK='off')
        run('go', 'build', '-trimpath', '-ldflags', f'-X main.version={version}',
            '-o', str(out / f'myce-{osname}-{arch}'), './v7/cmd', capture=False, env=env)

    # Join every build before cleaning up the output directory, even on failure.
    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        list(pool.map(target, TARGETS))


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


def clean_commit() -> str:
    if run('git', 'status', '--porcelain').strip():
        raise ValueError('uncommitted release inputs; deploy a clean commit')
    return run('git', 'rev-parse', 'HEAD').strip()


def running_release(ledger: Path):
    """The queue release the newest receipt in the ledger saw. Reading the
    ledger, not the queue, lets a deploy qualify while the queue is down."""
    for receipt in sorted(ledger.glob('*/receipt.json'), reverse=True):
        if version := json.loads(receipt.read_text())['queue']['version']:
            return version
    return 'unknown'  # selects every package


def check_ci(commit, jobs, out, deadline):
    """Require each job to pass in main-quick on the main push of this exact commit."""
    gh = ['gh', 'run', '--repo', '1kuna/mycelium']
    while True:
        runs = json.loads(run(*gh, 'list', '--workflow', 'main-quick.yml', '--event', 'push', '--branch', 'main',
                              '--commit', commit, '--limit', '1', '--json', 'databaseId'))
        if runs:
            evidence = json.loads(run(*gh, 'view', str(runs[0]['databaseId']), '--json', 'headSha,jobs'))
            if evidence['headSha'] != commit:
                raise ValueError(f'main-quick run {runs[0]["databaseId"]} is not for {commit}')
            states = {job['name']: (job['status'], job['conclusion']) for job in evidence['jobs']}
            if all(states.get(job, ('', ''))[0] == 'completed' for job in jobs):
                failed = [job for job in jobs if states[job][1] != 'success']
                if failed:
                    raise ValueError(f'no passing {", ".join(failed)} check for {commit}')
                print(f'ci: {", ".join(jobs)} passed in main-quick run {runs[0]["databaseId"]}', file=out, flush=True)
                return
        if time.monotonic() > deadline:
            raise ValueError(f'main-quick {", ".join(jobs)} for {commit} did not finish in time')
        time.sleep(CI_POLL)


def selection(previous):
    return json.loads(run(sys.executable, 'scripts/gate-related.py', '--release', previous))


def covered(packages):
    return sorted(set(packages['darwin'] + packages['windows']).union(packages['linux']))


def check_release(previous: str, commit: str, log: Path) -> list[str]:
    """Darwin tests run here; Linux and Windows evidence comes from CI.
    Nothing here talks to the queue being replaced."""
    packages = selection(previous)
    print(f'checking release against {previous} (log: {log})', file=sys.stderr, flush=True)
    with log.open('w') as out:
        for package in packages['no_tests']:
            print(f'{package}: no test files on any platform', file=out, flush=True)
        print('darwin: ' + ' '.join(packages['darwin']), file=out, flush=True)
        result = subprocess.run(['bash', 'scripts/gate.sh', 'release', *packages['darwin']], stdout=out,
                                stderr=subprocess.STDOUT)
        if result.returncode:
            raise ValueError(f'release checks failed (exit {result.returncode}), see {log}')
        # CI runs every package's Linux-only tests, which covers any selection.
        jobs = ['linux-release'] if packages['linux'] else []
        if packages['windows']:
            # The commands lane runs the Windows-only tests using an installed runner.
            if packages['windows'] != ['./v7/cmd']:
                raise ValueError(f'no Windows check for {packages["windows"]}')
            jobs.append('windows-commands')
        if jobs:
            check_ci(commit, jobs, out, time.monotonic() + CI_TIMEOUT)
    return covered(packages)


def fresh_workers(snapshot):
    # An off worker can still check in. The compact state alone cannot
    # distinguish that worker from one that has stopped reporting.
    return {m['id'] for m in snapshot.get('machines') or [] if m.get('fresh') and not m.get('silent')}


def convergence(cli, auth, version, expected, start, deadline):
    """Keep first-seen times, but require one complete status snapshot."""
    queue_time = None
    seen = {}
    final = {}
    complete = False
    while time.monotonic() < deadline:
        final = status(cli, auth) or {}
        if final.get('queue_release') == version:
            now = round(time.monotonic() - start, 1)
            if queue_time is None:
                queue_time = now
            fresh = fresh_workers(final)
            current = {m['id'] for m in final.get('hyphas') or []
                       if m['id'] in fresh and m.get('version') == version and m.get('state') not in WAITING}
            for machine in current:
                seen.setdefault(machine, now)
            if expected <= current:
                complete = True
                break
        time.sleep(POLL)

    fresh = fresh_workers(final)
    machines = {m['id']: m for m in final.get('hyphas') or []}
    for name in sorted(expected - machines.keys()):
        machines[name] = {'state': 'missing'}
    return {
        'all_converged': complete,
        'queue': {'version': final.get('queue_release'), 'converged_s': queue_time},
        'machines': [{'machine': name, 'version': m.get('version', ''), 'state': m.get('state', ''),
                      'fresh': name in fresh, 'converged_s': seen.get(name)} for name, m in machines.items()],
    }


def deploy(cfg, timeout):
    start = time.monotonic()
    phases = {}

    def mark(name, since):
        phases[name] = round(time.monotonic() - since, 1)
        print(f'{name}: {phases[name]} s', file=sys.stderr, flush=True)
        return time.monotonic()

    if (platform.system(), platform.machine()) != ('Darwin', 'arm64'):
        raise ValueError('run on the signing Mac (macOS arm64)')
    commit = clean_commit()
    version = f"v7.0.{datetime.now(timezone.utc):%Y%m%d%H%M%S}-g{commit[:9]}"
    auth = ['--config', cfg['myce_config']] if cfg.get('myce_config') else []
    ledger = Path(cfg.get('ledger', Path.home() / '.local/state/mycelium/deploys')).expanduser() / version
    ledger.mkdir(parents=True)
    print(f'deploying {version}', file=sys.stderr, flush=True)
    with tempfile.TemporaryDirectory(prefix='myce-deploy-') as tmp:
        out = Path(tmp)
        t = time.monotonic()
        build(out, version)
        t = mark('build', t)
        cli = str(out / 'myce-darwin-arm64')
        sign(out / 'myce-darwin-arm64', version)
        t = mark('sign', t)
        previous = running_release(ledger.parent)
        log = ledger / 'tests.log'
        packages = check_release(previous, commit, log)
        t = mark('tests', t)
        if clean_commit() != commit:
            raise ValueError('checkout changed during release checks')
        publish(cfg, out, version)
        t = mark('publish', t)
        before = status(cli, auth)
        if before is None:
            raise ValueError('queue status unreadable before approval')
        running = before.get('queue_release')
        if running != previous and not set(covered(selection(running))) <= set(packages):
            raise ValueError(f'queue runs {running}; the tests covered only changes since {previous}')
        if before.get('hyphas') and not before.get('machines'):
            raise ValueError('queue omitted machine freshness before approval')
        expected = fresh_workers(before)
        approve = [cli, 'release', 'approve', '--release-manifest', str(out / 'release.json'),
                   '--release-key', str(out / 'public.pem'), '--release-url',
                   cfg['publisher_url'].rstrip('/') + '/' + version, *auth]
        if cfg.get('ca'):
            approve += ['--release-ca', str(out / 'ca.pem')]
        run(*approve)
        approved = t = mark('approve', t)

        receipt = convergence(cli, auth, version, expected, start, approved + timeout)
        mark('converge', t)
        receipt.update(version=version, commit=commit, phases_s=phases, tests='PASS', packages=packages,
                       log=str(log), total_s=round(time.monotonic() - start, 1))
        print(f"queue {receipt['queue']['version']} at {receipt['queue']['converged_s']} s", file=sys.stderr)
        for m in receipt['machines']:
            when = f"at {m['converged_s']} s" if m['fresh'] and m['version'] == version and m['converged_s'] is not None else f"not converged ({m['state']})"
            print(f"{m['machine']} {m['version']} {when}", file=sys.stderr)
        print(f"deployed {version} to {'every machine' if receipt['all_converged'] else 'part of the fleet'} "
              f"in {receipt['total_s']} s", file=sys.stderr, flush=True)
        (ledger / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
        print(json.dumps(receipt, indent=2))
        return 0 if receipt['all_converged'] else 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('config', type=Path, help='private deploy config (JSON; see docs/operations.md#deploy-a-v7-hotfix)')
    p.add_argument('--timeout', type=float, default=300,
                   help='seconds to wait for convergence after approval before printing a partial receipt')
    args = p.parse_args()
    cfg = json.loads(args.config.read_text())
    os.environ.update(GOENV='off', GOWORK='off', GOFLAGS='')
    return deploy(cfg, args.timeout)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as exc:
        # Do not repeat argv: codesign's carries the private identity.
        print('deploy failed: ' + (f'{exc.cmd[0]} exited {exc.returncode}' if isinstance(exc, subprocess.CalledProcessError) else str(exc)),
              file=sys.stderr)
        sys.exit(1)
