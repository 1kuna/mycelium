import importlib.util
import unittest
from unittest.mock import patch

from mycelium import llama

if importlib.util.find_spec("aiohttp"):
    from mycelium.gguf import Model, Refusal, TARGETS, plan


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
            return dict(inventory={"kind": kind}, fresh=True, lending=True, sample={"pools": pools})

        profile = [(1, 500, 100), (2, 800, 200), (4, 1200, 300)]
        mac = machine(TARGETS[0], 1599)
        xpu = machine(TARGETS[2], 500, 810, 820)
        self.assertEqual(plan(profile, [mac, xpu], TARGETS, 4), profile[1])
        self.assertEqual(plan(profile, [machine(TARGETS[0], 1600)], TARGETS, 4), profile[2])
        self.assertEqual(plan(profile, [dict(xpu, disabled="maintenance")], TARGETS, 4), profile[0])

    def test_runtime_digest_checked_before_unpacking(self):
        from io import BytesIO
        import os
        with (patch.dict(os.environ, MYCE_PLATFORM="metal", MYCE_GPU_COUNT="1"),
              patch.object(llama.platform, "machine", return_value="arm64"),
              patch.object(llama.urllib.request, "urlopen", return_value=BytesIO(b"broken")),
              patch.object(llama.Path, "open", return_value=BytesIO()),
              patch.object(llama.tarfile, "open") as unpack,
              self.assertRaisesRegex(ValueError, "digest mismatch")):
            llama.install()
        unpack.assert_not_called()
