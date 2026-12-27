"""Standalone worker entry point for the gateway's GGUF probe and sidecar."""
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import tempfile
import urllib.request


# Official llama.cpp b13171 release assets. The worker selects its own build.
BUILDS = {
    ("metal", "arm64"): ("macos-arm64", "2aabc6be47f7287c30c734c6af2118a765b8e1db17bde84af3a34c134561d84b"),
    ("cuda", "aarch64"): ("ubuntu-cuda-13.5-arm64", "8d541a7fdb7d6fc4eda2a460a8b0caadf6739deabe4e6e7b949bdb6127404932"),
    ("xpu", "x86_64"): ("ubuntu-sycl-fp16-x64", "5194d16ca6be91a8576b7787d31584197067e44ee349c1335d20263b5855f8b6"),
}


def install():
    if os.environ["MYCE_GPU_COUNT"] != "1":
        raise RuntimeError("expected a single accelerator")
    backend = os.environ["MYCE_PLATFORM"]
    dist, expected = BUILDS[backend, platform.machine()]
    url = f"https://github.com/ggml-org/llama.cpp/releases/download/b13171/llama-b13171-bin-{dist}.tar.gz"
    digest = hashlib.sha256()
    with tempfile.TemporaryFile(dir=".") as archive:
        with urllib.request.urlopen(url, timeout=90) as source:
            while chunk := source.read(1 << 20):
                if archive.tell() + len(chunk) > 256 << 20:
                    raise ValueError("unexpected runtime size")
                digest.update(chunk)
                archive.write(chunk)
        if digest.hexdigest() != expected:
            raise ValueError("runtime digest mismatch")
        archive.seek(0)
        with tarfile.open(fileobj=archive, mode="r:gz") as bundle:
            bundle.extractall(filter="data")
    if backend == "metal":
        return
    libs = [str(Path("llama-b13171").resolve())]
    if backend == "xpu":
        if not os.environ.get("ZE_AFFINITY_MASK", "").isdigit():
            raise RuntimeError("expected one masked XPU")
        os.environ["ONEAPI_DEVICE_SELECTOR"] = "level_zero:gpu"
        libs.extend(["/opt/intel/oneapi/compiler/latest/lib", "/opt/intel/oneapi/dnnl/latest/lib"])
    else:
        libs.append("/usr/local/cuda/lib64")
    if os.environ.get("LD_LIBRARY_PATH"):
        libs.append(os.environ["LD_LIBRARY_PATH"])
    os.environ["LD_LIBRARY_PATH"] = ":".join(libs)


def arguments(model, context, width):
    return ["-m", model, "--parallel", str(width), "--ctx-size", str(width * context),
            "--load-mode", "mmap" if os.environ["MYCE_PLATFORM"] == "metal" else "none",
            "--flash-attn", "on", "-ngl", "all", "-ctk", "q8_0", "-ctv", "q8_0",
            "--threads", "4", "--batch-size", "128", "--ubatch-size", "64"]


def footprint(args):
    """Project buffer sizes with the loader, without allocating the model."""
    result = subprocess.run(["llama-b13171/llama-fit-params", "--fit-print", "on", *args],
                            check=True, capture_output=True, text=True, timeout=120)
    rows = [line.split() for line in result.stdout.splitlines() if line.strip()]
    if len(rows) != 2 or rows[1][0] != "Host" or any(len(row) != 4 for row in rows):
        raise ValueError("missing single-device memory projection")
    device, host = [sum(map(int, row[1:])) for row in rows]
    if device <= 0 or host < 0:
        raise ValueError("invalid device memory projection")
    return device, host


def reservation(args):
    # Preserve workspace, driver, Python and server headroom on every backend.
    device, host = footprint(args)
    return device + 512, host + 1024


def verify(alias, context, slots, *relay):
    headers = {"Authorization": "Bearer " + Path("relay.key").read_text().strip()}

    def read(path, data=None):
        request = urllib.request.Request(os.environ["MYCE_SIDECAR_ENGINE_URL"] + path, headers=headers, data=data)
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.load(response)

    model = read("/v1/models")["data"][0]
    if (model["id"] != alias or model["meta"]["n_ctx"] != int(context)
            or model["meta"]["n_ctx_train"] < int(context) or read("/props")["total_slots"] != int(slots)):
        raise ValueError("engine did not provide the verified context and parallelism")
    if relay:
        os.execv(sys.executable, [sys.executable, *relay])
    # A calibration run exits after decode so the queue captures its full peak.
    headers["Content-Type"] = "application/json"
    body = {"model": alias, "messages": [{"role": "user", "content": "Hello"}], "max_tokens": 1}
    if not read("/v1/chat/completions", json.dumps(body).encode()).get("choices"):
        raise ValueError("engine failed the warm-up request")


def main(mode, filename, context, slots, *params):
    model = str(Path(os.environ["MYCE_MODEL_CHAT"], filename))
    context, slots = int(context), int(slots)
    install()
    if mode == "fit":
        profile = []
        for width in range(1, slots + 1):
            device, host = reservation(arguments(model, context, width))
            profile.append((width, device, host))
        Path("fit.json").write_text(json.dumps(profile))
        return

    alias, device_limit, host_limit = params
    args = arguments(model, context, slots)
    if Path("engine_pool.py").exists():  # staged for serving, not for the memory probe
        import engine_pool
        args, values = engine_pool.tune(args, engine_pool.tuned_steps())
        engine_pool.record_settings(values, context, slots * context, slots)
    device, host = reservation(args)
    if device > int(device_limit) or host > int(host_limit):
        raise ValueError("backend projection exceeds the admitted memory")
    binary = "llama-b13171/llama-server"
    os.execv(binary, [binary, *args, "--fit", "off", "--alias", alias, "--host", "127.0.0.1",
                      "--port", os.environ["MYCE_SIDECAR_PORT"], "--api-key-file", "relay.key",
                      "--no-webui", "--no-slots", "--no-mmproj", "--log-disable", "--cont-batching",
                      "--kv-unified", "--kv-unified-per-slot", str(context), "--cache-ram", "0",
                      "--ctx-checkpoints", "0", "--no-context-shift"])


if __name__ == "__main__":
    if sys.argv[1] == "verify":
        verify(*sys.argv[2:])
    else:
        main(*sys.argv[1:])
