"""Run on the queue host through v7-deploy.py's private queue shell."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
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
            if exe.exists():
                current = json.loads(subprocess.check_output([exe, 'version']))['version']
                if current == version:
                    if hashlib.sha256(exe.read_bytes()).hexdigest() != request['digest']:
                        raise ValueError('installed release digest differs')
                    subprocess.run(start, check=True)
                    previous.unlink(missing_ok=True)
                    return 0
                if current != request['previous'] or previous.exists():
                    raise ValueError('service binary changed before the upgrade')
            elif not previous.exists():
                raise ValueError('missing service binary')
            subprocess.run(stop, check=True)
            # Fence service restarts across a reboot or lost transport.
            # An ambiguous result leaves the old binary out of service.
            if exe.exists():
                exe.rename(previous)
                os.fsync(directory)
            result = subprocess.run([candidate, 'queue', 'upgrade', '--apply', member],
                                    input=json.dumps(request).encode())
            if result.returncode == 3:
                previous.rename(exe)
            elif result.returncode == 0:
                candidate.rename(exe)
            else:
                print('queue remains fenced; resume this deployment after correcting the failure',
                      file=sys.stderr)
                return 1
            os.fsync(directory)
            subprocess.run(start, check=True)
            if result.returncode == 0:
                previous.unlink(missing_ok=True)
            return result.returncode


if __name__ == '__main__':
    header = json.loads(sys.stdin.buffer.readline())
    sys.exit(upgrade(header['config'], header['request'], sys.stdin.buffer))
