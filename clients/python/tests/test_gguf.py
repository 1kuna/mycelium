import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from mycelium import llama
from mycelium.gguf import Model, Refusal, TARGETS, capacity, measured, plan, project


def shard(name):
    return {"rfilename": name, "size": 100, "lfs": {"size": 100, "sha256": "a" * 64}}


class GGUFSelectionTests(unittest.TestCase):
    def test_revision_without_weights_does_not_ask_for_quantization(self):
        model = Model.parse(dict(model="chat", repo="ggml-org/Example", revision="a" * 40, context=4096))
        info = dict(id=model.repo, sha=model.revision, private=False, gguf={"context_length": 8192},
                    siblings=[shard("mmproj-Example-Q4_K_M.gguf")])
        with self.assertRaisesRegex(Refusal, "no supported top-level GGUF weights") as raised:
            model.select(info)
        self.assertEqual(raised.exception.details["code"], "unsupported_model")


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class GGUFTests(unittest.TestCase):
    def setUp(self):
        self.body = dict(model="chat", repo="https://huggingface.co/ggml-org/Example-GGUF",
                         revision="a" * 40, context=272000, quantization="q4_k_m")
        self.model = Model.parse(self.body)
        self.files = ["Example-Q4_K_M-00001-of-00002.gguf", "Example-Q4_K_M-00002-of-00002.gguf"]
        self.info = dict(id=self.model.repo, sha=self.model.revision, private=False,
                         gguf={"context_length": 400000}, siblings=list(map(shard, reversed(self.files))))

    def test_exact_selection_and_ambiguity(self):
        self.info["siblings"].extend(map(shard, ["model.py", "mtp-Example-Q4_K_M.gguf",
                                                 "mmproj-Example-Q4_K_M.gguf", "Example-Q4_K.gguf"]))
        self.assertEqual(self.model.select(self.info), dict(repo=self.model.repo,
                                                            revision=self.model.revision,
                                                            files=[*self.files, "mmproj-Example-Q4_K_M.gguf"]))
        self.assertEqual(self.model.pins(self.info), dict(repo=self.model.repo, revision=self.model.revision,
                         quantization="Q4_K_M", files=[dict(name=name, size_bytes=100, sha256="a" * 64)
                                                      for name in self.files]))
        del self.body["quantization"]
        with self.assertRaises(Refusal) as raised:
            Model.parse(self.body).select(self.info)
        self.assertEqual(raised.exception.details["quantizations"], ["Q4_K", "Q4_K_M"])

    def test_projector_prefers_matching_quantization_and_requires_a_pin(self):
        projectors = [shard("mmproj-Example-F16.gguf"), shard("mmproj-Example-Q4_K_M.gguf")]
        self.info["siblings"].extend(projectors)
        self.assertEqual(self.model.select(self.info)["files"][-1], projectors[1]["rfilename"])
        self.info["siblings"].remove(projectors[1])
        self.assertEqual(self.model.select(self.info)["files"][-1], projectors[0]["rfilename"])
        projectors[0]["lfs"] = {}
        with self.assertRaisesRegex(Refusal, "projector needs a size and SHA-256"):
            self.model.select(self.info)

    def test_projector_increases_both_budgets(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(llama, "footprint", return_value=(500, 100)):
            projector = Path(tmp, "mmproj.gguf")
            projector.write_bytes(b"GGUF")
            self.assertEqual(llama.reservation([]), (1012, 1124))
            self.assertEqual(llama.reservation([], projector), (2037, 1637))

    def test_pinned_and_verified(self):
        for invalid in (dict(sha="b" * 40), dict(id="elsewhere/Example"), dict(private=True),
                        dict(siblings=self.info["siblings"][1:]), dict(siblings=[shard("Example-Q4_K_M.gguf")] * 2),
                        dict(siblings=[dict(shard("Example-Q4_K_M.gguf"), lfs={})])):
            with self.subTest(invalid=invalid), self.assertRaises(Refusal):
                self.model.select({**self.info, **invalid})
        with self.assertRaises(Refusal) as raised:
            self.model.select(dict(self.info, gguf={"context_length": 8192}))
        self.assertEqual(raised.exception.details["max_context"], 8192)

    @unittest.skipUnless(os.name == "posix", "qualification requires POSIX locks")
    def test_publisher_encoding_identity_uses_the_pinned_header(self):
        from hashlib import sha256
        import struct
        from mycelium.qualification import digest
        from mycelium.qualification_gguf import verify_encodings

        def string(text):
            return struct.pack("<Q", len(text)) + text

        tokens = struct.pack("<IIQ", 9, 8, 2) + string(b"a") + string(b"b")
        target = dict(model="chat", native_window=4096,
                      tokenizer=digest({"tokenizer.ggml.tokens": sha256(tokens).hexdigest()}),
                      template=sha256(b"template").hexdigest())

        def encoding(quant, **overrides):
            metadata = {"general.architecture": struct.pack("<I", 8) + string(b"arch"),
                        "arch.context_length": struct.pack("<II", 4, 4096),
                        "tokenizer.ggml.tokens": tokens,
                        "tokenizer.chat_template": struct.pack("<I", 8) + string(b"template")} | overrides
            data = (struct.pack("<4sIQQ", b"GGUF", 3, 1, len(metadata))
                    + b"".join(string(k.encode()) + v for k, v in metadata.items()) + quant.encode())
            sha = sha256(data).hexdigest()
            path = Path(directory) / sha
            path.write_bytes(data)
            artifacts[sha] = str(path)
            name = f"Example-{quant}.gguf"
            info["siblings"].append(dict(rfilename=name, size=len(data), lfs=dict(size=len(data), sha256=sha)))
            return dict(repo=self.model.repo, revision=self.model.revision, quantization=quant,
                        files=[dict(name=name, size_bytes=len(data), sha256=sha)])

        with tempfile.TemporaryDirectory() as directory:
            for key, value in (("arch.context_length", struct.pack("<II", 4, 8192)),
                               ("tokenizer.chat_template", struct.pack("<I", 8) + string(b"other")),
                               ("tokenizer.ggml.tokens", tokens[:-1]+b"x"),
                               ("tokenizer.ggml.tokens", struct.pack("<IIQ", 9, 8, 2**63)),
                               ("arch.block_count", struct.pack("<II", 4, 42)), (None, None)):
                artifacts = {}
                info = dict(self.info, siblings=[], cardData={"base_model": ["publisher/model"]})
                target["reference"] = encoding("Q8_0")
                other = encoding("Q4_K_M", **({key: value} if key else {}))
                manifest = dict(target=target, weight_sources=[other])
                with patch.object(Model, "revision_info", return_value=info):
                    if key:
                        with self.subTest(key=key), self.assertRaises(ValueError):
                            verify_encodings(manifest, artifacts)
                        continue
                    self.assertEqual(verify_encodings(manifest, artifacts), "publisher/model")
                    row = info["siblings"][-1]
                    with patch.dict(row["lfs"], sha256="a"*64), self.assertRaisesRegex(ValueError, "publisher"):
                        verify_encodings(manifest, artifacts)
                    with patch.dict(info["cardData"], base_model=["other", "third"]), self.assertRaises(ValueError):
                        verify_encodings(manifest, artifacts)
                    path = Path(artifacts[row["lfs"]["sha256"]])
                    path.write_bytes(path.read_bytes()[:-1]+b"X")
                    with self.assertRaisesRegex(ValueError, "SHA-256"):
                        verify_encodings(manifest, artifacts)

    def test_request_is_only_model_data(self):
        import asyncio
        from dataclasses import replace
        for repo in ("../owner/repo", "owner/name?extra=x", "https://example.invalid/repo"):
            with self.subTest(repo=repo), self.assertRaises(Refusal):
                asyncio.run(replace(self.model, repo=repo).revision_info())
        for invalid in (dict(model="../name"), dict(repo="https://example.org/ggml-org/Example"),
                        dict(repo="other/Example"), dict(repo="ggml-org/../Example"), dict(revision="main"),
                        dict(context=True), dict(command=["run"]), dict(quantization="Q4 --tools all")):
            with self.subTest(invalid=invalid), self.assertRaises(Refusal):
                Model.parse({**self.body, **invalid})

    def test_shared_and_discrete_pools(self):
        def machine(target, ram, *cards):
            kind = dict(target, platforms=[target["platform"]], memory_layout="discrete" if cards else "unified")
            pools = [dict(pool="ram", free_bytes=ram << 20, reserve_bytes=100 << 20)]
            pools.extend(dict(pool=f"xpu:{i}", free_bytes=size << 20) for i, size in enumerate(cards))
            devices = [dict(id=f"{target['platform']}:{i}", platform=target["platform"])
                       for i in range(len(cards) or 1)]
            return dict(inventory={"kind": kind, "devices": devices}, fresh=True, lending=True,
                        sample={"pools": pools})

        profile = [(1, 500, 100), (2, 800, 200), (4, 1200, 300)]
        mac = machine(TARGETS[0], 1599)
        xpu = machine(TARGETS[2], 500, 810, 820)
        self.assertEqual(plan(profile, [mac, xpu], TARGETS), profile[1])
        cpu = machine(TARGETS[0], 16000)
        cpu["inventory"].update(devices=None)
        cpu["inventory"]["kind"]["platforms"] = ["cpu"]
        self.assertEqual(plan(profile, [cpu, mac, xpu], TARGETS), profile[1])
        self.assertEqual(plan(profile, [machine(TARGETS[0], 1600)], TARGETS), profile[2])
        self.assertEqual(plan(profile, [dict(xpu, disabled="maintenance")], TARGETS), profile[0])
        xpu = machine(TARGETS[2], 600, 1400, 1400, 810, 810)
        xpu["devices_off"] = {"xpu:0": "off"}
        xpu["inventory"]["devices"][1]["fault"] = "unavailable"
        self.assertEqual(plan(profile, [xpu], TARGETS), profile[1])
        mac["devices_off"] = {"metal:0": "off"}
        self.assertEqual(plan(profile, [mac], TARGETS), profile[0])

    def test_pool_room_accounts_for_pending_growth_and_shared_limits(self):
        from mycelium.gguf import pool_room

        ram = dict(pool="ram", capacity_bytes=100, free_bytes=70,
                   reserve_bytes=5, interactive_reserve_bytes=10)
        card = dict(pool="xpu:0", capacity_bytes=60, free_bytes=35, slice_bytes=40)
        attempt = dict(footprint={"ram": 20, "xpu:0": 10}, high_water={"ram": 28, "xpu:0": 12})
        sample = dict(pools=[ram, card], attempts=[attempt])
        self.assertEqual(pool_room(sample), {"ram": 52, "xpu:0": 28})
        ram["free_bytes"] = 30
        self.assertEqual(pool_room(sample)["ram"], 12)
        self.assertEqual(pool_room(dict(sample, memory_stale=True)), {})

    def test_second_backend_must_preserve_both_margins(self):
        with (patch.dict(os.environ, MYCE_PLATFORM="metal", MYCE_MODEL_CHAT="weights", MYCE_SIDECAR_PORT="8000"),
              patch.object(llama, "install"), patch.object(llama.subprocess, "run") as project,
              patch.object(llama.os, "execv") as start):
            for device, host in ((1536, 512), (1024, 1536)):
                project.return_value = Mock(stdout=f"Metal {device} 0 0\nHost {host} 0 0\n")
                with self.assertRaisesRegex(ValueError, "exceeds the admitted memory"):
                    llama.main("serve", "model.gguf", "8192", "1", "demo", "1536", "1536")
            start.assert_not_called()

    def test_measure_one_step_before_growing(self):
        attempt = {"attempt": 1, "memory_peak": {"pools_gb": {"ram": 41}},
                   "memory_envelope": {"pools": {"ram": {}}}}
        job = {"attempt": 1, "memory_attempts": [attempt]}
        peak = measured(job)
        projected = project((5, 36 * 1024, 4 * 1024), (4, 30 * 1024, 4 * 1024), peak)
        self.assertGreater(sum(projected[1:]), 48 * 1024)
        self.assertEqual(capacity(projected, [(48 * 1024, None)]), 0)
        with self.assertRaises(ValueError):
            project((10, 63000, 5000), (4, 30000, 4000), peak)
        with self.assertRaises(Refusal):
            measured(dict(job, attempt=2))
        attempt["memory_envelope"]["pools"]["xpu:0"] = {}
        with self.assertRaises(Refusal):
            measured(job)
        attempt["memory_peak"]["pools_gb"]["xpu:0"] = 2
        self.assertEqual(project((2, 2000, 4000), (1, 1000, 4000), measured(job)), (2, 4096, 41 * 1024))

    def test_runtime_digest_checked_before_unpacking(self):
        from io import BytesIO
        with (patch.dict(os.environ, MYCE_PLATFORM="metal", MYCE_GPU_COUNT="1"),
              patch.object(llama.platform, "machine", return_value="arm64"),
              patch.object(llama.urllib.request, "urlopen", return_value=BytesIO(b"broken")),
              patch.object(llama.tempfile, "TemporaryFile", return_value=BytesIO()),
              patch.object(llama.tarfile, "open") as unpack,
              self.assertRaisesRegex(ValueError, "digest mismatch")):
            llama.install()
        unpack.assert_not_called()

    def test_runtime_archive_is_removed_after_checksum_failure(self):
        from io import BytesIO
        with (tempfile.TemporaryDirectory() as tmp,
              patch.dict(os.environ, MYCE_PLATFORM="metal", MYCE_GPU_COUNT="1"),
              patch.object(llama.platform, "machine", return_value="arm64"),
              patch.object(llama.urllib.request, "urlopen", return_value=BytesIO(b"broken"))):
            previous = os.getcwd()
            os.chdir(tmp)
            try:
                with self.assertRaisesRegex(ValueError, "digest mismatch"):
                    llama.install()
                self.assertEqual(os.listdir(tmp), [])
            finally:
                os.chdir(previous)
