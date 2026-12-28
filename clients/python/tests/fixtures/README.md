The public localhost certificate is a test fixture. Tests that need a matching
private key generate a temporary pair with OpenSSL in `transfer_tls.py`.
