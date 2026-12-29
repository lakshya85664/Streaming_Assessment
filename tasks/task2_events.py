import asyncio
import json
import logging
from src.streaming import Trace, create_chain, stream_async

async def main():
    trace = Trace("task2_events")
    async for event in stream_async(create_chain(events=True), "Streaming, retrieval and SSE", trace, event_mode=True):
        print(json.dumps(event), flush=True)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
