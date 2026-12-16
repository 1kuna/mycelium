"""Run on the queue host through v7-deploy.py's private queue shell."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile


@contextmanager
def locked_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def published_root(db):
    # Observe committed state, including the WAL after abrupt process exit.
    conn = sqlite3.connect(db.as_uri() + '?mode=ro', uri=True)
    try:
        return conn.execute('SELECT root FROM active JOIN generations ON id=gen WHERE singleton=1').fetchone()[0]
    finally:
        conn.close()


def installed_version(exe, directory):
    # If the publication launcher is installed, this resolves it under
    # the same directory lock before systemd tries to execute the service.
    env = dict(os.environ, MYCE_UPGRADE_LOCK=str(directory))
    return json.loads(subprocess.check_output([exe, 'version'], pass_fds=(directory,), env=env))['version']


@contextmanager
def service_pause(exe, directory, stop, start):
    # Arm recovery before stop. The guard owns the restart even if the
    # remote driver dies without unwinding its stack. Stop and the writer
    # inherit the socket so restart cannot race an unfinished child.
    reader, lifetime = socket.socketpair()
    guard = os.fork()
    if not guard:
        lifetime.close()
        try:
            os.setsid()
            reader.sendall(b'1')
            reader.recv(1)
            try:
                installed_version(exe, directory)
            finally:
                subprocess.run(start, check=True)
        except BaseException as exc:
            print('queue recovery failed:', exc, file=sys.stderr, flush=True)
            os._exit(1)
        os._exit(0)
    reader.close()
    try:
        if lifetime.recv(1) != b'1':
            raise RuntimeError('queue restart guard did not start')
        subprocess.run(stop, check=True, pass_fds=(lifetime.fileno(),))
        yield lifetime.fileno()
    finally:
        lifetime.close()
        _, status = os.waitpid(guard, 0)
        if status:
            raise RuntimeError('queue restart failed; rerun this release')


def upgrade(config, request, source):
    exe = Path(config['binary']).expanduser()
    member = Path(config['member']).expanduser()
    if not exe.is_absolute() or not member.is_absolute() or exe.is_symlink():
        raise ValueError('require the absolute service binary and member directory')
    if not (member / 'retired.json').is_file():
        raise ValueError('queue has no retirement receipt')
    stop, start = config['stop'], config['start']
    if not all(isinstance(argv, list) and argv and all(isinstance(v, str) for v in argv)
               for argv in (stop, start)):
        raise ValueError('stop and start must be argument lists')
    previous = exe.with_name(exe.name + '.before-upgrade')
    pending = exe.with_name(exe.name + '.pending-upgrade')
    db = member / 'projection' / 'projection.db'
    with locked_directory(exe.parent) as directory:
        with tempfile.TemporaryDirectory(dir=exe.parent) as tmp:
            candidate = Path(tmp) / 'myce'
            with candidate.open('wb') as out:
                shutil.copyfileobj(source, out)
                out.flush()
                os.fsync(out.fileno())
            if hashlib.sha256(candidate.read_bytes()).hexdigest() != request['digest']:
                raise ValueError('queue binary differs from the qualified build')
            candidate.chmod(0o755)
            version = json.loads(subprocess.check_output([candidate, 'version']))['version']
            if version != request['version']:
                raise ValueError('queue binary reports a different version')
            current = installed_version(exe, directory)
            if request.get('rehearse'):
                with service_pause(exe, directory, stop, start) as lifetime:
                    return subprocess.call([candidate, 'queue', 'upgrade', '--dry-run', db.parent],
                                           pass_fds=(lifetime,))
            if current == version:
                if hashlib.sha256(exe.read_bytes()).hexdigest() != request['digest']:
                    raise ValueError('installed release digest differs')
                subprocess.run(start, check=True)
                previous.unlink(missing_ok=True)
                pending.unlink(missing_ok=True)
                return 0
            if current != request['previous']:
                raise ValueError('service binary changed before the upgrade')
            previous.unlink(missing_ok=True)
            pending.unlink(missing_ok=True)
            with service_pause(exe, directory, stop, start) as lifetime:
                before = published_root(db)
                os.link(exe, previous)
                os.link(candidate, pending)
                # Keep the service bootable even if the driver itself dies.
                # Approval, expiry and the new format publish in one root.
                launcher = Path(tmp) / 'resume'
                launcher.write_text(f"""#!/usr/bin/env python3
import fcntl, os, sqlite3, sys
fd = os.environ.pop('MYCE_UPGRADE_LOCK', None)
lock = int(fd) if fd else os.open({str(exe.parent)!r}, os.O_RDONLY)
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
with sqlite3.connect({db.as_uri() + '?mode=ro'!r}, uri=True) as conn:
    root = conn.execute('SELECT root FROM active JOIN generations ON id=gen WHERE singleton=1').fetchone()[0]
conn.close()
path = {str(previous)!r} if root == {before!r} else {str(pending)!r}
if os.path.exists(path):
    os.replace(path, {str(exe)!r})
    os.fsync(lock)
os.close(lock)
os.execv({str(exe)!r}, sys.argv)
""")
                launcher.chmod(0o755)
                with launcher.open('rb') as f:
                    os.fsync(f.fileno())
                os.fsync(directory)
                launcher.replace(exe)
                os.fsync(directory)
                result = subprocess.run([candidate, 'queue', 'upgrade', '--apply', member],
                                        input=json.dumps(request).encode(), pass_fds=(lifetime,))
                committed = published_root(db) != before
            previous.unlink(missing_ok=True)
            pending.unlink(missing_ok=True)
            return 0 if committed else result.returncode or 1


if __name__ == '__main__':
    header = json.loads(sys.stdin.buffer.readline())
    sys.exit(upgrade(header['config'], header['request'], sys.stdin.buffer))
