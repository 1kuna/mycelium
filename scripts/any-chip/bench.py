"""One kind of real work: bench.py KIND. Prints a line per step: name, seconds, digest of the answer."""
import hashlib, os, re, subprocess, sys, time

def sha(b): return hashlib.sha256(b).hexdigest()[:12]
def step(name, fn):
    t = time.time()
    try: r = sha(fn())
    except Exception as e: r = "FAILED " + repr(e)[:200].replace("\n", " ")
    print(f"{name}\t{time.time()-t:.2f}\t{r}", flush=True)
def sh(cmd, **k): return subprocess.run(cmd, shell=True, check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **k).stdout

def python():
    def f():
        d = {}
        for i in range(3_000_000): d[i % 5003] = d.get(i % 5003, 0) + i * i % 7
        return repr(sorted(d.items())).encode()
    step("pure python", f)

def numpy():
    import numpy as np
    g = np.random.default_rng(3); A = g.standard_normal((1600, 1600)); x = g.standard_normal(2_000_000)
    step("sort", lambda: np.sort(g.integers(0, 1 << 40, 8_000_000)).tobytes())
    step("exp and sin", lambda: (np.exp(-x * x) + np.sin(x)).tobytes())
    step("matmul", lambda: [A @ A for _ in range(6)][0].tobytes())
    step("svd", lambda: np.linalg.svd(A[:700, :700], compute_uv=False).tobytes())
    from scipy import signal, optimize
    w = np.random.default_rng(4).standard_normal(16000 * 300)
    step("scipy filter", lambda: signal.sosfiltfilt(signal.butter(6, .2, output="sos"), w).tobytes())
    step("scipy optimize", lambda: optimize.minimize(optimize.rosen, np.full(60, 1.3), method="L-BFGS-B").x.tobytes())
    from sklearn.ensemble import RandomForestClassifier
    X = g.standard_normal((20000, 60)); y = X[:, :5].sum(1) > 0
    step("random forest", lambda: RandomForestClassifier(60, random_state=1, n_jobs=4).fit(X, y).predict_proba(X).tobytes())

def torch():
    import torch as t
    t.manual_seed(0); t.set_num_threads(4)
    m = t.nn.TransformerEncoder(t.nn.TransformerEncoderLayer(512, 8, 2048, batch_first=True, dropout=0), 6, enable_nested_tensor=False).eval()
    q = t.randn(4, 500, 512); c = t.nn.Sequential(*[t.nn.Conv1d(256, 256, 5, padding=2) for _ in range(6)]); u = t.randn(4, 256, 6000)
    with t.inference_mode():
        step("transformer", lambda: [m(q) for _ in range(5)][0].numpy().tobytes())
        step("convolution", lambda: [c(u) for _ in range(5)][0].numpy().tobytes())

def jit():
    import numba
    def f(n):
        s = 0.0
        for i in range(n): s += (i % 7) * 0.5 / (1 + i)
        return s
    j = numba.njit(f)
    step("numba compile", lambda: repr(j(1)).encode()); step("numba run", lambda: repr(j(300_000_000)).encode())

def build():
    os.chdir(os.environ.get("TMPDIR", "/tmp")); sh("tar xf /zstd.tgz")
    def f(): sh("make -j4 zstd V=1 ZSTD_LEGACY_SUPPORT=0", cwd="zstd-1.5.7/programs"); return open("zstd-1.5.7/programs/zstd", "rb").read()
    step("compile zstd", f)
    data = b"".join(hashlib.sha256(str(i // 3).encode()).digest() for i in range(2_000_000)); open("data", "wb").write(data)
    step("run what was built", lambda: sh("zstd-1.5.7/programs/zstd -q -T1 -12 -c data > data.zst && zstd-1.5.7/programs/zstd -dc data.zst | cmp - data && sha256sum data.zst"))

def tests():
    for m in ("numpy.linalg", "numpy.fft", "numpy.random", "scipy.special"):
        def f():
            p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-x" if 0 else "-q", "--tb=no", "-rf", "--pyargs", m], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd="/tmp")
            tail = [l for l in p.stdout.splitlines() if l.startswith("FAILED")] + p.stdout.splitlines()[-1:]
            print("  " + "\n  ".join(l[:200] for l in tail[-12:]), flush=True)
            return re.sub(r" in [\d.]+s.*", "", "\n".join(tail)).encode()
        step("tests " + m, f)

def ffmpeg():
    os.chdir(os.environ.get("TMPDIR", "/tmp")); q = "ffmpeg -hide_banner -loglevel error -y -threads 4 "
    step("encode h264", lambda: (sh(q + "-f lavfi -i testsrc2=s=1280x720:r=30:d=8 -c:v libx264 -preset medium -threads 4 -bitexact v.mp4"), open("v.mp4", "rb").read())[1])
    step("decode and scale", lambda: sh(q + "-i v.mp4 -vf scale=640:360:flags=bicubic+bitexact -bitexact -f md5 -"))
    step("encode aac", lambda: (sh(q + "-f lavfi -i 'aevalsrc=0.3*sin(440*t*6.283)+0.1*random(0):d=60' -c:a aac -bitexact a.m4a"), open("a.m4a", "rb").read())[1])

for kind in sys.argv[1:]: globals()[kind]()
