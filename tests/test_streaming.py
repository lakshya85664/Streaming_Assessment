import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from src.streaming import Limits, Trace, stream_tokens, stream_async
from src.benchmark import benchmark

class Fake:
    def __init__(self, chunks=("Hello", " world")):
        self.chunks = chunks
        self.closed = False

    def stream(self, data):
        try:
            yield from self.chunks
        finally:
            self.closed = True

    async def astream(self, data):
        try:
            for value in self.chunks:
                await asyncio.sleep(0)
                yield value
        finally:
            self.closed = True

    async def astream_events(self, data, version):
        for name in ["on_retriever_start","on_retriever_end","on_tool_start","on_tool_end"]:
            yield {"event":name, "name":"test", "run_id":"fake"}
        async for chunk in self.astream(data):
            yield {"event":"on_parser_stream", "data":{"chunk":chunk}}

class TestStreaming(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from src.streaming import token_count
        token_count("Tokenizer warmup")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def trace(self):
        return Trace("test", self.temp.name)

    def test_token_success(self):
        t = self.trace()
        self.assertEqual("".join(stream_tokens(Fake(), "Topic", t)), "Hello world")
        self.assertEqual(t.status, "completed")
        self.assertIsNotNone(t.first)

    def test_invalid_input(self):
        t = self.trace()
        with self.assertRaisesRegex(ValueError, "empty"):
            list(stream_tokens(Fake(), "", t))
        self.assertEqual(t.status, "failed")

    def test_input_budget(self):
        with self.assertRaisesRegex(ValueError, "budget"):
            list(stream_tokens(Fake(), "a"*2001, self.trace()))

    def test_step_limit(self):
        t = self.trace()
        with self.assertRaisesRegex(ValueError, "Step limit"):
            list(stream_tokens(Fake(), "Topic", t, Limits(max_steps=1)))
        self.assertEqual(t.status, "failed")

    def test_output_budget(self):
        with self.assertRaisesRegex(ValueError, "budget"):
            list(stream_tokens(Fake(("a "*100,)), "Topic", self.trace(), Limits(output_tokens=1)))

    def test_quarantine(self):
        with self.assertRaisesRegex(ValueError, "Quarantined"):
            list(stream_tokens(Fake((42,)), "Topic", self.trace()))

    def test_retry(self):
        class Retry(Fake):
            calls = 0
            def stream(self, data):
                self.calls += 1
                if self.calls == 1:
                    raise ConnectionError("temporary")
                yield "ok"
        t = self.trace()
        self.assertEqual(list(stream_tokens(Retry(), "Topic", t, Limits(backoff=0))), ["ok"])
        self.assertTrue(any(e["event"]=="retry" for e in t.events))

    def test_error_after_first_token_no_retry(self):
        class Broken(Fake):
            def stream(self, data):
                yield "hello"
                raise ConnectionError("temporary")
        t = self.trace()
        with self.assertRaises(ConnectionError):
            list(stream_tokens(Broken(), "Topic", t))
        self.assertFalse(any(e["event"]=="retry" for e in t.events))

    def test_event_stream(self):
        async def run():
            t = self.trace()
            items = [e async for e in stream_async(Fake(), "Topic", t, event_mode=True)]
            self.assertIn("on_tool_end", [e["event"] for e in items])
            self.assertIn("on_retriever_end", [e["event"] for e in items])
            self.assertEqual(items[-1]["event"], "done")
        asyncio.run(run())

    def test_event_output_failure(self):
        async def run():
            with self.assertRaisesRegex(ValueError, "Quarantined"):
                async for _ in stream_async(Fake((None,)), "Topic", self.trace(), event_mode=True):
                    pass
        asyncio.run(run())

    def test_timeout(self):
        class Slow(Fake):
            async def astream(self, data):
                await asyncio.sleep(2)
                yield "late"
        async def run():
            t = self.trace()
            with self.assertRaises(TimeoutError):
                async for _ in stream_async(Slow(), "Topic", t, Limits(timeout=.02)):
                    pass
            self.assertEqual(t.status, "failed")
        asyncio.run(run())

    def test_consumer_disconnect(self):
        async def run():
            t, fake = self.trace(), Fake()
            iterator = stream_async(fake, "Topic", t)
            await anext(iterator)
            await iterator.aclose()
            self.assertTrue(fake.closed)
            self.assertEqual(t.status, "cancelled")
        asyncio.run(run())

    def test_benchmark(self):
        report = asyncio.run(benchmark(Fake(), "Topic", 10, trace_dir=self.temp.name))
        self.assertEqual(report["successful_runs"], 10)
        self.assertTrue(all(0 <= x["ttft_ms"] <= x["total_ms"] for x in report["results"]))

    def test_invalid_benchmark(self):
        with self.assertRaises(ValueError):
            asyncio.run(benchmark(Fake(), "Topic", 11))

    def test_sse_success_and_invalid_topic(self):
        import httpx
        from src.server import create_app
        async def run():
            app = create_app(lambda *a, **kw: Fake(), trace_dir=self.temp.name)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                result = await client.get("/stream", params={"topic":"Topic"})
                self.assertEqual(result.status_code, 200)
                self.assertTrue(result.headers["content-type"].startswith("text/event-stream"))
                self.assertEqual(result.headers["x-accel-buffering"], "no")
                self.assertIn("no-cache", result.headers["cache-control"])
                self.assertIn('"event": "done"', result.text)
                self.assertEqual((await client.get("/stream", params={"topic":" "})).status_code,400)
        asyncio.run(run())

    def test_asgi_disconnect_cancels_upstream(self):
        from src.server import create_app
        async def run():
            class Slow(Fake):
                async def astream(self, data):
                    try:
                        yield "first"
                        await asyncio.sleep(30)
                    finally:
                        self.closed = True
            fake = Slow()
            app = create_app(lambda *a, **kw: fake, trace_dir=self.temp.name)
            disconnected = asyncio.Event()
            messages = []
            async def receive():
                await disconnected.wait()
                return {"type":"http.disconnect"}
            async def send(message):
                messages.append(message)
                if message["type"]=="http.response.body" and b'"event": "token"' in message.get("body",b""):
                    disconnected.set()
            scope = {"type":"http","asgi":{"version":"3.0","spec_version":"2.4"},"http_version":"1.1",
                     "method":"GET","scheme":"http","path":"/stream","raw_path":b"/stream","root_path":"",
                     "query_string":b"topic=Topic","headers":[],"client":("127.0.0.1",12345),"server":("test",80)}
            await asyncio.wait_for(app(scope,receive,send), timeout=2)
            self.assertTrue(fake.closed)
            traces = [json.loads(p.read_text()) for p in Path(self.temp.name).glob("sse_*.json")]
            self.assertEqual(traces[0]["status"],"cancelled")
        asyncio.run(run())
