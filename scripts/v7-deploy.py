#!/usr/bin/env python3
"""Deploy the checked-out v7 commit to the whole fleet in one command.

Build every target in parallel, sign the Mac binary, prove it on the spare
Macs, run the tests that need a real Mac and require CI's evidence for this
commit. Only then publish, prepare the listed environments, approve and wait
for the queue and workers to converge. See docs/operations.md#deploy-a-v7-hotfix.
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

IDENTIFIER = 'io.github.1kuna.mycelium'
REQUIREMENT = ('anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] '
               f'exists and identifier "{IDENTIFIER}"')
TARGETS = [('linux', 'amd64', '0'), ('linux', 'arm64', '0'), ('darwin', 'arm64', '1')]
POLL = 0.5  # seconds between status reads: the receipt's time resolution
CI_POLL, CI_TIMEOUT = 15, 1800  # seconds; the limit is for a run to appear, not to finish
# main-quick's `release` job passes only after every macOS, Linux and envelope
# job it needs. windows-commands is one leg of a matrix, so it is named here.
RELEASE_JOBS = ('release', 'windows-commands')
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


def build(out, version, targets=TARGETS):
    def target(spec):
        osname, arch, cgo = spec
        env = dict(os.environ, GOOS=osname, GOARCH=arch, CGO_ENABLED=cgo, GOWORK='off')
        run('go', 'build', '-trimpath', '-ldflags', f'-X main.version={version}',
            '-o', str(out / f'myce-{osname}-{arch}'), './v7/cmd', capture=False, env=env)

    # Join every build before cleaning up the output directory, even on failure.
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        list(pool.map(target, targets))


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
if test -d "$D/$V"; then
    cat >/dev/null
else
    S=$(mktemp -d "$D/.$V.XXXXXX")
    trap 'rm -rf "$S"' EXIT
    tar xf - -C "$S"
case "$(uname -s)/$(uname -m)" in
Linux/x86_64) B=myce-linux-amd64 ;; Linux/aarch64) B=myce-linux-arm64 ;; Darwin/arm64) B=myce-darwin-arm64 ;;
*) echo "publisher platform $(uname -sm) has no release binary" >&2; exit 1 ;;
esac
"$S/$B" release manifest --dir "$S" --version "$V" --signing-key {key} >&2
chmod 755 "$S"
# Rename to a nonempty directory must fail if another publisher won.
python3 -c 'import os, sys; os.rename(sys.argv[1], sys.argv[2])' "$S" "$D/$V"
fi
for f in "$D/$V/release.json" {public} {ca}; do base64 < "$f" | tr -d '\n'; echo; done
'''


def publish(cfg, out, version, ledger, target):
    script = PUBLISH.format(dir=cfg['publisher_dir'], version=shlex.quote(version), key=cfg['signing_key'],
                            public=cfg['public_key'], ca=cfg.get('ca', ''))
    # Developer ID signatures carry timestamps. Keep the exact qualified
    # bytes until the publisher acknowledges its atomic rename.
    archive = ledger / 'pending.tar'
    if not archive.exists() and not target.get('published'):
        names = [f'myce-{o}-{a}' for o, a, _ in TARGETS]
        tmp = archive.with_suffix('.tmp')
        subprocess.run(['tar', 'cf', str(tmp), '-C', str(out), *names], check=True)
        tmp.replace(archive)
    with (archive if archive.exists() else Path(os.devnull)).open('rb') as stream:
        reply = subprocess.run(shlex.split(cfg['publisher_sh']) + [script], stdin=stream, check=True,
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


def check_ci(commit, out, deadline):
    """Require main-quick's release evidence for this exact commit on main.
    Nothing here talks to the queue being replaced."""
    gh = ['gh', 'run', '--repo', '1kuna/mycelium']
    while True:
        runs = json.loads(run(*gh, 'list', '--workflow', 'main-quick.yml', '--event', 'push', '--branch', 'main',
                              '--commit', commit, '--limit', '1', '--json', 'databaseId'))
        if runs:
            number = runs[0]['databaseId']
            evidence = json.loads(run(*gh, 'view', str(number), '--json', 'headSha,status,conclusion,jobs'))
            if evidence['headSha'] != commit:
                raise ValueError(f'main-quick run {number} is not for {commit}')
            jobs = {job['name']: job for job in evidence['jobs']}
            done = [name for name in RELEASE_JOBS if jobs.get(name, {}).get('status') == 'completed']
            failed = [name for name in done if jobs[name]['conclusion'] != 'success']
            if evidence['status'] == 'completed':
                failed += [name for name in RELEASE_JOBS if name not in jobs]
            if failed and evidence['conclusion'] == 'cancelled':
                raise ValueError(f'main-quick run {number} for {commit} was cancelled, usually because a newer commit '
                                 'replaced it; deploy a newer commit')
            if failed:
                raise ValueError(f'no passing {", ".join(failed)} check for {commit} in main-quick run {number}')
            if len(done) == len(RELEASE_JOBS):
                print(f'ci: {", ".join(done)} passed in main-quick run {number}', file=out, flush=True)
                return
        elif time.monotonic() > deadline:
            raise ValueError(f'main-quick never started for {commit}')
        time.sleep(CI_POLL)


def check_real_mac(log):
    """Hosted macOS runners can't run these packages, so CI leaves them here."""
    result = subprocess.run(['bash', 'scripts/gate.sh', 'release-real-mac'], stdout=log, stderr=subprocess.STDOUT,
                            env=dict(os.environ, MYCE_GATE='native'))
    if result.returncode:
        raise ValueError(f'release checks failed on this Mac (exit {result.returncode}), see {log.name}')


PROVE = """
dir=$(mktemp -d /private/tmp/myce-prove-XXXXXX) && trap 'rm -rf "$dir"' EXIT && chmod 755 "$dir" && tar -xf - -C "$dir" &&
    cd "$dir/v7/scenario" && MYCE_CANDIDATE="$dir/myce" ./scenario.test -test.v -test.timeout 20m -test.run '^TestCandidate$' 2>&1
"""


def prove(cfg, out, log):
    """Run this exact Mac build as its own small fleet on the spare Macs,
    beside their workers, before any machine can fetch it."""
    if not cfg.get('spare_macs'):
        raise ValueError('name spare_macs in the deploy config, or pass --outage to restore service without them')
    checkpoint = Path('clients/python/src/mycelium/checkpoint.py')
    root = out / 'prove'
    (root / 'v7/scenario').mkdir(parents=True)
    (root / checkpoint.parent).mkdir(parents=True)
    shutil.copy(checkpoint, root / checkpoint)
    shutil.copy(out / 'myce-darwin-arm64', root / 'myce')
    run('go', 'test', '-c', '-o', str(root / 'v7/scenario/scenario.test'), './v7/scenario', capture=False,
        env=dict(os.environ, GOOS='darwin', GOARCH='arm64', CGO_ENABLED='1'))
    bundle = root.with_suffix('.tar')
    subprocess.run(['tar', 'cf', str(bundle), '-C', str(root), '.'], check=True)

    def on(host):
        with bundle.open('rb') as stream:
            return subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', host, PROVE], stdin=stream,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    with ThreadPoolExecutor() as pool:
        results = list(pool.map(on, cfg['spare_macs']))
    log.write_bytes(b''.join(r.stdout for r in results))
    if any(r.returncode not in (0, 255) for r in results):
        raise ValueError(f'the release failed on a spare Mac, see {log}')
    # ssh exits 255 when it can't reach the Mac. One that is away proves nothing.
    if not any(r.returncode == 0 and b'--- PASS: TestCandidate' in r.stdout for r in results):
        raise ValueError(f'no spare Mac could try the release, see {log}')


def fresh_workers(snapshot):
    # An off worker can still check in. The compact state alone cannot
    # distinguish that worker from one that has stopped reporting.
    return {m['id'] for m in snapshot.get('machines') or [] if m.get('fresh') and not m.get('silent')}


def machine_rows(snapshot):
    rows = {m['id']: dict(m) for m in snapshot.get('hyphas') or []}
    for m in snapshot.get('machines') or []:
        row = rows.setdefault(m['id'], {})
        row.setdefault('version', (m.get('release') or {}).get('version', ''))
        row['inventory'] = m.get('inventory', {})
    return rows


def convergence(cli, auth, version, expected, start, deadline, *, roster, artifacts):
    """Keep first-seen times, but require one complete status snapshot."""
    queue_time = None
    seen = {}
    final = {}
    machines = dict(roster)
    current = set()
    complete = False
    while time.monotonic() < deadline:
        final = status(cli, auth) or {}
        rows = machine_rows(final)
        machines.update(rows)
        expected.update(fresh_workers(final))
        if final.get('queue_release') == version:
            now = round(time.monotonic() - start, 1)
            if queue_time is None:
                queue_time = now
            fresh = fresh_workers(final)
            current = set()
            for name in fresh:
                m = rows[name]
                inv = m['inventory']
                kind = inv.get('kind', {})
                digest = artifacts.get(f"myce-{kind.get('os')}-{kind.get('arch')}")
                if (digest and inv.get('binary_sha256') == digest and m.get('version') == version
                        and m.get('state') not in WAITING):
                    current.add(name)
            for machine in current:
                seen.setdefault(machine, now)
            if expected <= current:
                complete = True
                break
        time.sleep(POLL)

    fresh = fresh_workers(final)

    for name in sorted(expected - machines.keys()):
        machines[name] = {'state': 'missing'}
    return {
        'online_converged': complete,
        'all_converged': complete and machines.keys() <= current,
        'queue': {'version': final.get('queue_release'), 'converged_s': queue_time},
        'machines': [{'machine': name, 'version': m.get('version', ''), 'state': m.get('state', ''),
                      'fresh': name in fresh, 'converged_s': seen.get(name),
                      'binary': ('offline' if name not in fresh else
                                 'current' if final.get('queue_release') == version and name in current else 'pending'),
                      'sha256': m.get('inventory', {}).get('binary_sha256'),
                      'service': m.get('inventory', {}).get('worker_service', 'unknown')} for name, m in machines.items()],
    }


def save(path, value):
    tmp = path.with_suffix('.tmp')
    with tmp.open('w') as out:
        out.write(json.dumps(value, indent=2) + '\n')
        out.flush()
        os.fsync(out.fileno())
    tmp.replace(path)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def deploy(cfg, timeout, *, prepare_only=False, outage=False):
    root = Path(cfg.get('ledger', Path.home() / '.local/state/mycelium/deploys')).expanduser()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / 'deploy.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return deploy_locked(cfg, timeout, root, prepare_only=prepare_only, outage=outage)


def release_binary(cfg, out, target, artifact):
    # On resume, fetch the exact qualified bytes from the immutable release.
    binary = out / artifact
    if not binary.exists() or hashlib.sha256(binary.read_bytes()).hexdigest() != target['artifacts'][artifact]:
        with binary.open('wb') as dst:
            remote = cfg['publisher_dir'] + '/' + shlex.quote(target['version'] + '/' + artifact)
            subprocess.run(shlex.split(cfg['publisher_sh']) + ['cat ' + remote], stdout=dst, check=True)
    return binary


def prepare_environments(cfg, out, target, *flags):
    """Build what the named extensions need under the new release's keys, beside each running worker.
    What is already built is only checked. With --adopted, check that the new worker took it over."""
    for spec in cfg.get('prepare', []):
        # The remote binary goes away with the shell. The images it built stay.
        script = ('t=$(mktemp "$HOME/.myce-prepare.XXXXXX") && trap \'rm -f "$t"\' EXIT && cat > "$t" && chmod 700 "$t" && "$t" prepare '
                  + shlex.join([*flags, *spec['extensions']]))
        subprocess.run(shlex.split(spec['shell']) + [script], stdout=sys.stderr, check=True,
                       input=release_binary(cfg, out, target, spec['artifact']).read_bytes())


def upgrade_queue(cfg, out, target):
    spec = cfg['queue_upgrade']
    artifact = spec['artifact']
    version = target['version']
    request = dict(previous=target['upgrade_from'], version=version,
                   origin=target['publisher'] + '/' + version,
                   signed=base64.b64encode((out / 'release.json').read_bytes()).decode(),
                   digest=target['artifacts'][artifact])
    run_queue_step(spec, request, release_binary(cfg, out, target, artifact))


def run_queue_step(spec, request, binary):
    script = Path(__file__).with_name('v7-queue-upgrade.py').read_text()
    header = json.dumps(dict(config=spec, request=request)).encode() + b'\n'
    result = subprocess.run(shlex.split(spec['shell']) + ['python3 -c ' + shlex.quote(script)],
                            input=header + binary.read_bytes(), stdout=sys.stderr)
    result.check_returncode()


def deploy_locked(cfg, timeout, root, *, prepare_only, outage):
    start = time.monotonic()
    phases = {}

    def mark(name, since):
        phases[name] = round(time.monotonic() - since, 1)
        print(f'{name}: {phases[name]} s', file=sys.stderr, flush=True)
        return time.monotonic()

    if (platform.system(), platform.machine()) != ('Darwin', 'arm64'):
        raise ValueError('run on the signing Mac (macOS arm64)')
    commit = clean_commit()
    publisher = cfg['publisher_url'].rstrip('/')
    intent = root / f'{commit}.json'
    if intent.exists():
        target = json.loads(intent.read_text())
        if target['publisher'] != publisher:
            raise ValueError('publisher changed for an existing release intent')
    else:
        target = dict(version=f"v7.0.{datetime.now(timezone.utc):%Y%m%d%H%M%S}-g{commit[:9]}", publisher=publisher)
        save(intent, target)
    version = target['version']
    auth = ['--config', cfg['myce_config']] if cfg.get('myce_config') else []
    ledger = root / version
    ledger.mkdir(exist_ok=True)
    print(f'deploying {version}', file=sys.stderr, flush=True)
    with tempfile.TemporaryDirectory(prefix='myce-deploy-') as tmp:
        out = Path(tmp)
        t = time.monotonic()
        cli = str(out / 'myce-darwin-arm64')
        log = ledger / 'tests.log'
        if target.get('published') or (ledger / 'pending.tar').exists():
            # The already qualified artifacts are immutable. Only the local
            # operator CLI is needed to reconcile an interrupted release.
            build(out, version, [spec for spec in TARGETS if spec[0] == 'darwin'])
            sign(out / 'myce-darwin-arm64', version)
        else:
            build(out, version)
            t = mark('build', t)
            sign(out / 'myce-darwin-arm64', version)
            t = mark('sign', t)
            with log.open('w') as evidence, ThreadPoolExecutor() as pool:
                proof = None if outage else pool.submit(prove, cfg, out, ledger / 'prove.log')
                check_real_mac(evidence)
                if proof:
                    proof.result()
                check_ci(commit, evidence, time.monotonic() + CI_TIMEOUT)
            t = mark('tests', t)
            target.update(artifacts={f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in out.glob('myce-*')})
            save(intent, target)
        if clean_commit() != commit:
            raise ValueError('checkout changed during release checks')
        publish(cfg, out, version, ledger, target)
        release_flags = ['--release-manifest', str(out / 'release.json'),
                         '--release-key', str(out / 'public.pem'), '--release-url', publisher + '/' + version]
        if cfg.get('ca'):
            release_flags += ['--release-ca', str(out / 'ca.pem')]
        run(cli, 'release', 'approve', '--verify-only', *release_flags)
        manifest = json.loads((out / 'release.json').read_text())['manifest']
        if (manifest['version'] != version or
                {a['file']: a['sha256'] for a in manifest['artifacts']} != target['artifacts']):
            raise ValueError('publisher returned a different release than the qualified build')
        target['published'] = True
        save(intent, target)
        (ledger / 'pending.tar').unlink(missing_ok=True)
        t = mark('publish', t)
        # An interrupted queue upgrade must finish first: preparing needs the queue.
        # It hasn't begun while the queue still reports the old release.
        preparing = cfg.get('prepare') and not outage and not target.get('upgraded') and (
            not target.get('upgrading') or (status(cli, auth) or {}).get('queue_release') == target['upgrade_from'])
        if preparing:
            prepare_environments(cfg, out, target)
            t = mark('prepare', t)
        elif cfg.get('prepare'):
            print('prepare: skipped by --outage. PRODUCTION MAY REBUILD ITS ENVIRONMENTS after this release takes over'
                  if outage else 'prepare: skipped, the queue upgrade has already begun', file=sys.stderr, flush=True)
        if prepare_only:
            print(json.dumps(dict(version=version, commit=commit, log=str(log))))
            return 0
        if 'upgrade_from' not in target:
            before = status(cli, auth)
            if before is None:
                raise ValueError(f'{version} published, approval stopped: restore queue authority and rerun')
            running = before.get('queue_release')
            if before.get('hyphas') and not before.get('machines'):
                raise ValueError('queue omitted machine freshness before approval')
            roster = target.setdefault('roster', {})
            expected = set(target.get('expected', [])) | fresh_workers(before)
            target['expected'] = sorted(expected)
            for name, row in machine_rows(before).items():
                inv = row.get('inventory', {})
                roster[name] = dict(version=row.get('version'), state=row.get('state'),
                                    inventory={k: inv[k] for k in ('binary_sha256', 'worker_service') if k in inv})
            if 'queue_upgrade' in cfg and running != version:
                if not running:
                    raise ValueError('queue upgrade requires the current release identity')
                target.update(upgrade_from=running,
                              upgrade_config=hashlib.sha256(json.dumps(cfg['queue_upgrade'], sort_keys=True).encode()).hexdigest())
            save(intent, target)
        if preparing:
            # The running workers may have evicted an image during a long build elsewhere.
            prepare_environments(cfg, out, target)
            t = mark('recheck', t)
        if 'upgrade_from' in target:
            roster, expected = target['roster'], set(target['expected'])
            if not target.get('upgraded'):
                config_hash = hashlib.sha256(json.dumps(cfg.get('queue_upgrade'), sort_keys=True).encode()).hexdigest()
                if config_hash != target['upgrade_config']:
                    raise ValueError('restore the original queue upgrade configuration to resume')
                target['upgrading'] = True
                save(intent, target)
                upgrade_queue(cfg, out, target)
                target['upgraded'] = True
                save(intent, target)
                t = mark('queue_upgrade', t)
        else:
            try:
                run(cli, 'release', 'approve', '--standalone-only', *release_flags, *auth)
            except subprocess.CalledProcessError as exc:
                raise ValueError(f'{version} approval unconfirmed: check authority and rerun this commit') from exc
        approved = t = mark('approve', t)

        receipt = convergence(cli, auth, version, expected, start, approved + timeout,
                              roster=roster, artifacts=target['artifacts'])
        mark('converge', t)
        receipt.update(version=version, commit=commit, phases_s=phases, tests='PASS', log=str(log),
                       total_s=round(time.monotonic() - start, 1))
        print(f"queue {receipt['queue']['version']} at {receipt['queue']['converged_s']} s", file=sys.stderr)
        for m in receipt['machines']:
            print(f"{m['machine']} {m['version']} binary={m['binary']} service={m['service']}", file=sys.stderr)
        print(f"deployed {version} to {'every machine' if receipt['all_converged'] else 'part of the fleet'} "
              f"in {receipt['total_s']} s", file=sys.stderr, flush=True)
        if cfg.get('prepare') and not outage:
            save(ledger / 'receipt.json', receipt)  # the worker may still be reading them
            try:
                prepare_environments(cfg, out, target, '--adopted')
                receipt['environments_ready'] = True
            except subprocess.CalledProcessError:
                receipt['environments_ready'] = False
                print('some prepared environments are not in use: see the lines above before production resumes', file=sys.stderr)
        save(ledger / 'receipt.json', receipt)
        print(json.dumps(receipt, indent=2))
        return 0 if receipt['all_converged'] and receipt.get('environments_ready', True) else 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--rehearse-queue-upgrade', type=Path, metavar='COPY_DIR')
    p.add_argument('--prepare-only', action='store_true',
                   help='qualify and publish the signed release, prepare its environments and stop before approval')
    p.add_argument('--outage', action='store_true',
                   help='restore service without proving the release on the spare Macs or preparing environments first')
    p.add_argument('config', nargs='?', type=Path, help='private deploy config (JSON; see docs/operations.md#deploy-a-v7-hotfix)')
    p.add_argument('--timeout', type=float, default=300,
                   help='seconds to wait for convergence after approval before printing a partial receipt')
    args = p.parse_args()
    os.environ.update(GOENV='off', GOWORK='off', GOFLAGS='')
    if args.rehearse_queue_upgrade:
        if args.config or args.prepare_only:
            p.error('rehearsal takes only an offline copy directory')
        return subprocess.call(['go', 'run', './v7/cmd', 'queue', 'upgrade', '--dry-run',
                                str(args.rehearse_queue_upgrade.resolve())])
    if not args.config:
        p.error('a deploy config is required')
    cfg = json.loads(args.config.read_text())
    return deploy(cfg, args.timeout, prepare_only=args.prepare_only, outage=args.outage)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as exc:
        # Do not repeat argv: codesign's carries the private identity.
        print('deploy failed: ' + (f'{exc.cmd[0]} exited {exc.returncode}' if isinstance(exc, subprocess.CalledProcessError) else str(exc)),
              file=sys.stderr)
        sys.exit(1)
