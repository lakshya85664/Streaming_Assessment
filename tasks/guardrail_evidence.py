"""Offline, deliberately injected failure cases; not live model measurements."""
import asyncio
import logging
from src.streaming import Trace, Limits, stream_tokens, stream_async

class Injected:
    def __init__(self, values):
        self.values = values
    def stream(self, data):
        yield from self.values

class Retry:
    count = 0
    def stream(self, data):
        self.count += 1
        if self.count == 1:
            raise ConnectionError("Injected transient failure")
        yield "Recovered"

class Slow:
    async def astream(self, data):
        await asyncio.sleep(2)
        yield "Too late"

async def main():
    cases = [
        ("step_limit", Injected(["a","b"]), "streaming", Limits(max_steps=1)),
        ("input_budget", Injected(["a"]), "x"*2001, Limits()),
        ("output_budget", Injected(["word "*100]), "streaming", Limits(output_tokens=1)),
        ("quarantine", Injected([None]), "streaming", Limits()),
    ]
    for kind, chain, topic, limits in cases:
        trace = Trace("guardrail_"+kind)
        try:
            list(stream_tokens(chain, topic, trace, limits))
        except ValueError as exc:
            print(f"INJECTED {kind}: {exc}")
        else:
            raise AssertionError(f"{kind} did not trigger")
    trace = Trace("guardrail_retry")
    print("INJECTED retry:", "".join(stream_tokens(Retry(), "streaming", trace, Limits(backoff=.01))))
    try:
        async for _ in stream_async(Slow(), "streaming", Trace("guardrail_timeout"), Limits(timeout=.02)):
            pass
    except TimeoutError:
        print("INJECTED timeout: timeout fired")
    else:
        raise AssertionError("Timeout did not trigger")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
