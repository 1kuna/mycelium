"""Disposable localhost TLS material for transfer tests."""
from pathlib import Path
import subprocess
import tempfile


def transfer_tls(test):
    directory = tempfile.TemporaryDirectory()
    test.addCleanup(directory.cleanup)
    root = Path(directory.name)
    config = root / "localhost.cnf"
    config.write_text("""[req]
distinguished_name = subject
prompt = no
x509_extensions = extensions
[subject]
CN = localhost
[extensions]
subjectAltName = DNS:localhost
basicConstraints = critical,CA:FALSE
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always
""")
    cert, key = root / "localhost.pem", root / "localhost.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-days", "1", "-config", config, "-keyout", key, "-out", cert],
                   check=True, capture_output=True)
    return cert, key
