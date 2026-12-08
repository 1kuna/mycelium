#!/usr/bin/env python3
"""One-command release: qualify through the queue, build, sign, publish, tag, approve."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys

SIGN_REQUIREMENT = ('anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] '
                    'exists and identifier "io.github.1kuna.mycelium"')
PREFIX = 'mycelium/internal/myce.'


def run(*args, capture=False, env=None):
    return subprocess.run(args, check=True, text=True, env=env,
                          stdout=subprocess.PIPE if capture else None).stdout


def validate(version, commit):
    number = r'(?:0|[1-9][0-9]*)'
    ident = r'(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
    if not re.fullmatch(rf'v{number}\.{number}\.{number}(?:-{ident}(?:\.{ident})*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?', version):
        raise ValueError('version must be a full v-prefixed semver')
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise ValueError('commit must be a full lowercase 40-character Git SHA')


def native_mac():
    if (platform.system(), platform.machine()) != ('Darwin', 'arm64'):
        raise ValueError('native macOS arm64 release host required')


def verify_signature(path):
    run('codesign', '--verify', '--strict', '-R=' + SIGN_REQUIREMENT, str(path))


def metadata(path, version, commit, target):
    # Read cross-platform Go build metadata; never execute a foreign binary.
    settings = {}
    for line in run('go', 'version', '-m', str(path.resolve()), capture=True).splitlines():
        if line.startswith('\tbuild\t'):
            key, _, value = line[len('\tbuild\t'):].partition('=')
            if value.startswith('"'):
                value = json.loads(value)
            settings[key] = value
    # -trimpath intentionally removes -ldflags from Go build info. Stamp the
    # exact same inputs into the build ID so foreign artifacts remain verifiable.
    build_id = run('go', 'tool', 'buildid', str(path.resolve()), capture=True).strip()
    if build_id != f'myce-release:{version}:{commit}':
        raise ValueError('artifact version/commit mismatch: ' + path.name)
    if (settings.get('GOOS'), settings.get('GOARCH'), settings.get('CGO_ENABLED')) != target:
        raise ValueError('artifact target/CGO mismatch: ' + path.name)


def artifact(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError('artifact must be a regular file: ' + path.name)
    digest = hashlib.sha256()
    with path.open('rb') as src:
        for block in iter(lambda: src.read(1024 * 1024), b''):
            digest.update(block)
    return {'file': path.name, 'sha256': digest.hexdigest(), 'size': path.stat().st_size}


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + '\n')


def targets():
    rows = run('go', 'run', './cmd/myce', 'release', 'build-targets', capture=True)
    return [tuple(row.split()) for row in rows.splitlines()]


def build(kind, version, commit, output):
    validate(version, commit)
    if kind == 'darwin':
        native_mac()
        if not os.environ.get('MYCE_DEVELOPER_ID'):
            raise ValueError('MYCE_DEVELOPER_ID is required for a native Darwin release')
    elif platform.system() != 'Linux':
        raise ValueError('Linux release profile requires a Linux worker')
    # Job source archives have no Git history. The fleet submitter fences HEAD;
    # local checkouts must independently match the requested source commit.
    if Path('.git').exists():
        if run('git', 'rev-parse', 'HEAD', capture=True).strip() != commit:
            raise ValueError('source commit mismatch')
        if run('git', 'status', '--porcelain', '--untracked-files=normal', capture=True).strip():
            raise ValueError('release source must be committed and clean')
    output.mkdir(parents=True, exist_ok=False)
    records = []
    for osname, arch, cgo in targets():
        if osname != kind:
            continue
        path = output / f'myce-{osname}-{arch}'
        env = dict(os.environ, GOOS=osname, GOARCH=arch, CGO_ENABLED=cgo,
                   GOTOOLCHAIN='local', GOFLAGS='-p=2', GOWORK='off')
        run('go', 'build', '-trimpath', '-buildvcs=false', '-ldflags',
            f'-buildid=myce-release:{version}:{commit} -X {PREFIX}BuildVersion={version} -X {PREFIX}BuildCommit={commit}',
            '-o', str(path), './cmd/myce', env=env)
        if kind == 'darwin':
            run('codesign', '--force', '--options', 'runtime', '--timestamp',
                '--identifier', 'io.github.1kuna.mycelium', '--sign',
                os.environ['MYCE_DEVELOPER_ID'], str(path))
            verify_signature(path)
            info = json.loads(run(str(path.resolve()), 'version', '--json', capture=True))
            if (info['version'], info['commit'], info['native_sensing']) != (version, commit, True):
                raise ValueError('Darwin version/commit/native sensing mismatch')
        metadata(path, version, commit, (osname, arch, cgo))
        records.append(artifact(path))
    if not records:
        raise ValueError('release matrix has no matching targets')
    write_json(output / f'{kind}-build.json', {'version': version, 'commit': commit, 'artifacts': records})


def check_linux(output):
    receipt = json.loads((output / 'linux-build.json').read_text())
    validate(receipt['version'], receipt['commit'])
    records = []
    for osname, arch, cgo in targets():
        if osname != 'linux':
            continue
        path = output / f'myce-{osname}-{arch}'
        metadata(path, receipt['version'], receipt['commit'], (osname, arch, cgo))
        records.append(artifact(path))
    if not records or records != receipt['artifacts']:
        raise ValueError('Linux artifact hash/size mismatch')


def assemble(version, commit, linux, darwin, output, signing_key=None):
    validate(version, commit)
    native_mac()
    binary = darwin / 'myce-darwin-arm64'
    # Fail mismatched receipts before invoking the candidate executable or key.
    receipts = {}
    for kind, directory in [('linux', linux), ('darwin', darwin)]:
        receipt = json.loads((directory / f'{kind}-build.json').read_text())
        if receipt['version'] != version:
            raise ValueError('build receipt version mismatch: ' + kind)
        if receipt['commit'] != commit:
            raise ValueError('build receipt commit mismatch: ' + kind)
        receipts[kind] = receipt
    verify_signature(binary)
    info = json.loads(run(str(binary.resolve()), 'version', '--json', capture=True))
    if (info['version'], info['commit'], info['os'], info['arch'], info['native_sensing']) != (version, commit, 'darwin', 'arm64', True):
        raise ValueError('Darwin version/commit/target/native sensing mismatch')
    matrix = [tuple(row.split()) for row in run(str(binary.resolve()), 'release', 'build-targets', capture=True).splitlines()]
    records = []
    for osname, arch, cgo in matrix:
        directory = linux if osname == 'linux' else darwin
        path = directory / f'myce-{osname}-{arch}'
        metadata(path, version, commit, (osname, arch, cgo))
        actual = artifact(path)
        expected = [r for r in receipts[osname]['artifacts'] if r['file'] == path.name]
        if expected != [actual]:
            raise ValueError('artifact hash/size mismatch: ' + path.name)
        records.append(dict(actual, os=osname, arch=arch, native_sensing=(osname == 'darwin')))
    output.mkdir(parents=True, exist_ok=False)
    for record in records:
        directory = linux if record['os'] == 'linux' else darwin
        shutil.copy2(directory / record['file'], output / record['file'])
        if artifact(output / record['file']) != {k: record[k] for k in ('file', 'sha256', 'size')}:
            raise ValueError('assembled artifact hash mismatch')
    manifest = {'version': version, 'start_gate': info['start_gate'],
                'attempt_protocol': info['attempt_protocol'], 'artifacts': records}
    write_json(output / 'manifest.unsigned.json', manifest)
    write_json(output / 'build-provenance.json', {
        'version': version, 'commit': commit, 'builds': receipts,
        'manifest_sha256': artifact(output / 'manifest.unsigned.json')['sha256'],
        'darwin': {'info': info, 'developer_id_verified': True}})
    receipt_hash = artifact(output / 'build-provenance.json')['sha256']
    (output / 'build-provenance.sha256').write_text(receipt_hash + '\n')
    (output / 'SHA256SUMS').write_text(''.join(f"{r['sha256']}  {r['file']}\n" for r in records))
    if signing_key:
        run(str((output / binary.name).resolve()), 'release', 'manifest', '--dir', str(output),
            '--version', version, '--commit', commit,
            '--assembly-receipt', str(output / 'build-provenance.json'),
            '--assembly-sha256', receipt_hash, '--signing-key', signing_key)


def first_failure(jobs):
    """Wait on every job; return the first that fails, or None once all succeed."""
    waits = {job: subprocess.Popen(['myce', 'wait', job], stdout=subprocess.DEVNULL) for job in jobs}
    with ThreadPoolExecutor(len(waits)) as pool:
        futures = {pool.submit(proc.wait): job for job, proc in waits.items()}
        try:
            for done in as_completed(futures):
                job, code = futures[done], done.result()
                if code == 1:
                    return job
                if code:
                    raise ValueError(f'myce wait {job} exited {code}')
        finally:
            for proc in waits.values():
                if proc.poll() is None:
                    proc.terminate()  # The waiter detaches; its job continues.
    return None


def submit(entry, *args):
    job = json.loads(run('myce', 'run', '--entry', entry, '--', *args, capture=True))['job_id']
    print(f'{entry}: job {job}', file=sys.stderr, flush=True)
    return job


def settle(jobs):
    """Stop at the first failed job with its attempt and the fetch for its kept files."""
    failed = first_failure(list(jobs))
    if failed:
        attempt = json.loads(run('myce', 'status', failed, '--json', capture=True))['attempt']
        others = ' '.join(job for job in jobs if job != failed)
        raise ValueError(f'{jobs[failed]} failed: job {failed} attempt {attempt}\n'
                         f'fetch: myce result {failed} --attempt {attempt} --out DIR'
                         + (f'\nstill running: myce wait {others}' if others else ''))


def qualify(output):
    # Each release target runs the full gate natively, against the deployed
    # release as the adjacent predecessor (MY-42).
    deployed = json.loads(run('myce', 'status', '--json', capture=True))['queue_release']
    jobs = {}
    for osname, arch, _ in targets():
        entry = f'mycelium-gate-full-{osname}-{arch}'
        jobs[submit(entry, '--previous', deployed['commit'], '--old-version', deployed['version'])] = entry
    write_json(output / 'gate-jobs.json', jobs)
    settle(jobs)
    return jobs


def release(version, commit, output, dry_run=False):
    validate(version, commit)
    native_mac()
    private = {name: os.environ.get(name) for name in ('MYCE_DEVELOPER_ID', 'MYCE_RELEASE_SIGNING_KEY', 'MYCE_RELEASE_PUBLISH')}
    if not dry_run and not all(private.values()):
        raise ValueError('the release environment needs ' + ', '.join(name for name, value in private.items() if not value))
    if run('git', 'rev-parse', 'HEAD', capture=True).strip() != commit:
        raise ValueError('source commit mismatch')
    if run('git', 'status', '--porcelain', '--untracked-files=normal', capture=True).strip():
        raise ValueError('release source must be committed and clean')
    output.mkdir(parents=True, exist_ok=False)
    receipt = {'version': version, 'commit': commit, 'gates': qualify(output)}
    if dry_run:
        receipt['dry_run'] = 'qualified; skipped build, sign, publish, tag and approve'
    else:
        linux = receipt['linux_build'] = submit('mycelium-release-build', version, commit)
        settle({linux: 'mycelium-release-build'})
        run('myce', 'result', linux, '--out', str(output / 'linux'))
        build('darwin', version, commit, output / 'darwin')
        assembled = output / 'release'
        assemble(version, commit, output / 'linux' / 'release-linux', output / 'darwin', assembled,
                 private['MYCE_RELEASE_SIGNING_KEY'])
        # Publish beside the approved release; the candidate verifies what the
        # fleet will fetch, with the queue's publisher key, before tag and approval.
        run('rsync', '-rt', f'{assembled}/', private['MYCE_RELEASE_PUBLISH'].rstrip('/') + f'/{version}/')
        candidate = str((assembled / 'myce-darwin-arm64').resolve())
        run(candidate, 'release', 'approve', version, '--verify-only', capture=True)
        run('git', 'tag', '-a', version, commit, '-m', 'Mycelium ' + version)
        run('git', 'push', 'origin', 'refs/tags/' + version)
        receipt.update(json.loads(run(candidate, 'release', 'approve', version, capture=True)), tag=version)
    receipt['acceptance'] = 'myce status: fleet convergence, request_latencies, rejected_requests'
    write_json(output / 'receipt.json', receipt)
    print(json.dumps(receipt, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    sub.add_parser('check-linux').add_argument('output', type=Path)
    linux = sub.add_parser('linux', help='the mycelium-release-build job command')
    release_args = sub.add_parser('release', help='qualify, build, sign, publish, tag and approve')
    for p in (linux, release_args):
        p.add_argument('version')
        p.add_argument('commit')
    linux.add_argument('output', type=Path, nargs='?', default=Path('release-linux'))
    release_args.add_argument('output', type=Path, help='fresh private directory outside the checkout')
    release_args.add_argument('--dry-run', action='store_true', help='qualify only; skip build, sign, publish, tag and approve')
    args = vars(parser.parse_args())
    action = args.pop('action')
    if action == 'check-linux':
        check_linux(**args)
    elif action == 'linux':
        build('linux', **args)
    else:
        release(**args)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as exc:
        # Do not repeat argv: codesign arguments contain the private identity.
        print('release failed: ' + (f'tool exited {exc.returncode}' if isinstance(exc, subprocess.CalledProcessError) else str(exc)), file=sys.stderr)
        sys.exit(1)
