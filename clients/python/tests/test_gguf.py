import importlib.util
import os
import unittest
from unittest.mock import Mock, patch

from mycelium import llama

if importlib.util.find_spec("aiohttp"):
    from mycelium.gguf import Model, Refusal, TARGETS, capacity, measured, plan, project


def shard(name):
    return {"rfilename": name, "size": 100, "lfs": {"size": 100, "sha256": "a" * 64}}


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
                                                            revision=self.model.revision, files=self.files))
        del self.body["quantization"]
        with self.assertRaises(Refusal) as raised:
            Model.parse(self.body).select(self.info)
        self.assertEqual(raised.exception.details["quantizations"], ["Q4_K", "Q4_K_M"])

    def test_pinned_and_verified(self):
        for invalid in (dict(sha="b" * 40), dict(id="elsewhere/Example"), dict(private=True),
                        dict(siblings=self.info["siblings"][1:]), dict(siblings=[shard("Example-Q4_K_M.gguf")] * 2),
                        dict(siblings=[dict(shard("Example-Q4_K_M.gguf"), lfs={})])):
            with self.subTest(invalid=invalid), self.assertRaises(Refusal):
                self.model.select({**self.info, **invalid})
        with self.assertRaises(Refusal) as raised:
            self.model.select(dict(self.info, gguf={"context_length": 8192}))
        self.assertEqual(raised.exception.details["max_context"], 8192)

    def test_request_is_only_model_data(self):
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
        self.assertEqual(plan(profile, [mac, xpu], TARGETS, 4), profile[1])
        cpu = machine(TARGETS[0], 16000)
        cpu["inventory"].update(devices=None)
        cpu["inventory"]["kind"]["platforms"] = ["cpu"]
        self.assertEqual(plan(profile, [cpu, mac, xpu], TARGETS, 4), profile[1])
        self.assertEqual(plan(profile, [machine(TARGETS[0], 1600)], TARGETS, 4), profile[2])
        self.assertEqual(plan(profile, [dict(xpu, disabled="maintenance")], TARGETS, 4), profile[0])
        xpu = machine(TARGETS[2], 600, 1400, 1400, 810, 810)
        xpu["devices_off"] = {"xpu:0": "off"}
        xpu["inventory"]["devices"][1]["fault"] = "unavailable"
        self.assertEqual(plan(profile, [xpu], TARGETS, 4), profile[1])
        mac["devices_off"] = {"metal:0": "off"}
        self.assertEqual(plan(profile, [mac], TARGETS, 2), profile[0])

    def test_pool_room_accounts_for_pending_growth_and_shared_limits(self):
        from mycelium.gguf import pool_room

        ram = dict(pool="ram", capacity_bytes=100, free_bytes=70, owners_peak_bytes=15,
                   reserve_bytes=5, interactive_reserve_bytes=10)
        card = dict(pool="xpu:0", capacity_bytes=60, free_bytes=35, slice_bytes=40)
        attempt = dict(footprint={"ram": 20, "xpu:0": 10}, high_water={"ram": 28, "xpu:0": 12})
        sample = dict(pools=[ram, card], attempts=[attempt])
        self.assertEqual(pool_room(sample), {"ram": 47, "xpu:0": 28})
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
              patch.object(llama.Path, "open", return_value=BytesIO()),
              patch.object(llama.tarfile, "open") as unpack,
              self.assertRaisesRegex(ValueError, "digest mismatch")):
            llama.install()
        unpack.assert_not_called()
