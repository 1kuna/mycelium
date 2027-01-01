import asyncio
from contextlib import redirect_stderr
import io
import importlib.util
import json
import unittest
from unittest.mock import AsyncMock

if not importlib.util.find_spec("aiohttp"):
    raise unittest.SkipTest("install the serving extra")

from mycelium import engine_pool as engine, relay  # noqa: E402

GIB = 1 << 30
WINDOW = 272000


def linear(base=22 * GIB, per_token=11 * 1024, per_sequence=70 << 20):
    def measure(parallel, pool):
        return base + per_token * pool + per_sequence * parallel
    return measure


class SizeTests(unittest.TestCase):
    def test_fills_grant_beside_one_full_window(self):
        measure = linear()
        budget = 29 * GIB
        parallel, pool = engine.size(measure, budget, WINDOW)
        self.assertGreaterEqual(pool, WINDOW)
        self.assertLessEqual(measure(parallel, pool), budget)
        self.assertLessEqual(parallel, engine.parallel_for(pool, WINDOW))
        self.assertGreater(parallel, 4)
        # Most of the grant goes to the pool, not to unused headroom.
        self.assertGreater(measure(parallel, pool), budget - 256 * 11 * 1024 - (70 << 20))

    def test_exact_window_runs_one_turn(self):
        measure = linear()
        parallel, pool = engine.size(measure, measure(1, WINDOW), WINDOW)
        self.assertEqual((parallel, pool), (1, WINDOW))

    def test_grant_below_one_window_refuses(self):
        measure = linear()
        with self.assertRaises(RuntimeError):
            engine.size(measure, measure(1, WINDOW) - 1, WINDOW)

    def test_underestimated_slope_shrinks_until_the_projection_fits(self):
        slopes = linear(per_token=8 * 1024)
        actual = linear(per_token=14 * 1024)
        calls = iter(range(10**6))

        def measure(parallel, pool):
            # The first three readings set the slopes; later ones are real.
            return slopes(parallel, pool) if next(calls) < 3 else actual(parallel, pool)
        budget = 30 * GIB
        parallel, pool = engine.size(measure, budget, WINDOW)
        self.assertLessEqual(actual(parallel, pool), budget)
        self.assertGreaterEqual(pool, WINDOW)


class PoolTests(unittest.IsolatedAsyncioTestCase):
    async def test_admits_in_order_while_tokens_fit(self):
        pool = relay.Pool(WINDOW * 2, WINDOW, 8)
        long = relay.Turn(262200, 16384, WINDOW)
        await pool.admit(long)
        shorts = [relay.Turn(40000, 16384, WINDOW) for _ in range(6)]
        tasks = [asyncio.create_task(pool.admit(turn)) for turn in shorts]
        await asyncio.sleep(0)
        admitted = [turn for turn in shorts if turn in pool.turns]
        # Six 56K turns cannot all fit beside a full window in two windows.
        self.assertEqual(len(admitted), (WINDOW * 2 - relay.MARGIN - WINDOW) // 56384)
        self.assertEqual(pool.load_frame()["load"]["waiting"], 6 - len(admitted))
        pool.release(long)
        await asyncio.gather(*tasks)
        self.assertEqual(pool.turns, set(shorts))

    async def test_head_of_line_turn_is_not_starved_by_later_small_turns(self):
        pool = relay.Pool(100000, 90000, 8)
        first = relay.Turn(50000, 0, 90000)
        await pool.admit(first)
        big = relay.Turn(80000, 0, 90000)
        small = relay.Turn(1000, 0, 90000)
        waiting = [asyncio.create_task(pool.admit(big)), asyncio.create_task(pool.admit(small))]
        await asyncio.sleep(0)
        self.assertNotIn(small, pool.turns)
        pool.release(first)
        await asyncio.gather(*waiting)
        self.assertEqual(pool.turns, {big, small})

    async def test_parallel_limit_and_cancelled_waiter(self):
        pool = relay.Pool(WINDOW * 4, WINDOW, 1)
        first = relay.Turn(10, 10, WINDOW)
        await pool.admit(first)
        second = relay.Turn(10, 10, WINDOW)
        task = asyncio.create_task(pool.admit(second))
        await asyncio.sleep(0)
        task.cancel()
        # The serving turn can finish before the cancelled waiter resumes.
        pool.release(first)
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(list(pool.waiting), [])
        self.assertEqual(pool.turns, set())

    async def test_unlimited_turn_holds_a_whole_window(self):
        pool = relay.Pool(WINDOW * 2, WINDOW, 8)
        first = relay.Turn(3000, None, WINDOW)
        await pool.admit(first)
        second = asyncio.create_task(pool.admit(relay.Turn(3000, None, WINDOW)))
        limited = relay.Turn(3000, 20000, WINDOW)
        third = asyncio.create_task(pool.admit(limited))
        await asyncio.sleep(0)
        # No room is lent against an open-ended turn, so none is ever stopped.
        self.assertEqual(pool.turns, {first})
        pool.release(first)
        await asyncio.gather(second, third)
        self.assertIn(limited, pool.turns)


class VisionRelayTests(unittest.IsolatedAsyncioTestCase):
    def test_inline_image_checks_the_entire_base64_value(self):
        picture = dict(type="image_url", image_url={})
        body = dict(messages=[dict(role="user", content=[picture])])
        for suffix in ("AA==junk", "AAAA!", "AAAA====", "AA", "AA=é"):
            with self.subTest(suffix=suffix):
                picture["image_url"]["url"] = "data:image/png;base64," + suffix
                self.assertEqual(relay.invalid_media(body), ("invalid_image", relay.INLINE_IMAGES))
        picture["image_url"]["url"] = "data:image/png;base64,AA=="
        self.assertIsNone(relay.invalid_media(body))

    async def test_image_turn_admission_uses_native_count(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        picture = dict(type="image_url", image_url=dict(url="data:image/png;base64,AA=="))
        body = dict(messages=[dict(role="user", content=[picture])])
        seen = []

        async def props(request):
            return web.json_response({"modalities": {"vision": True}})

        async def count(request):
            seen.append(await request.json())
            return web.json_response({"object": "response.input_tokens", "input_tokens": 576})

        app = web.Application()
        app.router.add_get("/props", props)
        app.router.add_post("/v1/chat/completions/input_tokens", count)
        async with TestClient(TestServer(app)) as client:
            url = str(client.make_url("/")).rstrip("/")
            self.assertEqual(await relay.count_image(client.session, url, {}, body, object()), (200, 576))
        self.assertEqual(seen, [body])
        picture["image_url"]["url"] = "https://example.invalid/image.png"
        self.assertEqual(relay.invalid_media(body)[0], "invalid_image")

    async def test_native_decode_errors_are_client_errors_with_or_without_a_pool(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        picture = dict(type="image_url", image_url=dict(url="data:image/png;base64,AA=="))
        body = dict(messages=[dict(role="user", content=[picture])])
        seen = []
        failure = "Failed to load image or audio file"

        async def props(request):
            return web.json_response({"modalities": {"vision": True}})

        async def reject(request):
            seen.append(request.path)
            return web.json_response({"error": {"code": 500, "type": "server_error",
                                                "message": failure}}, status=500)

        app = web.Application()
        app.router.add_get("/props", props)
        chat_path = "/v1/chat/completions"
        count_path = chat_path + "/input_tokens"
        app.router.add_post(chat_path, reject)
        app.router.add_post(count_path, reject)
        async with TestClient(TestServer(app)) as client:
            engine_url = str(client.make_url("/")).rstrip("/")
            for pool, path in ((None, chat_path), (object(), count_path)):
                with self.subTest(path=path):
                    ws = AsyncMock(closed=False)
                    await relay.complete(client.session, ws, engine_url, {}, {"id": 1, "body": body}, pool)
                    self.assertEqual(seen[-1], path)
                    ws.send_json.assert_any_await({"id": 1, "status": 400, "stream": False})
                    ws.send_json.assert_awaited_with({"id": 1, "done": True})
                    payload = ws.send_bytes.await_args.args[0][8:]
                    self.assertEqual(json.loads(payload)["error"],
                                     {"code": "invalid_image", "message": relay.BROKEN_IMAGE})

            failure = "Engine failed unexpectedly"
            ws = AsyncMock(closed=False)
            await relay.complete(client.session, ws, engine_url, {}, {"id": 1, "body": body}, None)
            ws.send_json.assert_awaited_once_with({"id": 1, "error": True})



class UsageTests(unittest.TestCase):
    def test_missing_server_reports_usage(self):
        for remainder in ([], ["--"]):
            with self.subTest(remainder=remainder), redirect_stderr(io.StringIO()) as stderr:
                with self.assertRaises(SystemExit) as raised:
                    engine.main(["--window", "1024", *remainder])
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("the server command", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
