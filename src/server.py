"""Real SSE transport; explicitly watches ASGI disconnects."""
import json
import logging
import asyncio
from contextlib import aclosing

from fastapi import FastAPI, HTTPException, Query
from starlette.responses import StreamingResponse
import anyio

from src.streaming import Limits, Trace, create_chain, stream_async, topic_value

log = logging.getLogger(__name__)


class DisconnectAwareResponse(StreamingResponse):
    async def __call__(self, scope, receive, send):
        async with anyio.create_task_group() as group:
            async def watch():
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        group.cancel_scope.cancel()
                        return

            async def transmit():
                try:
                    await self.stream_response(send)
                except OSError:
                    pass  # Transport closed while sending.
                finally:
                    with anyio.CancelScope(shield=True):
                        await self.body_iterator.aclose()
                    group.cancel_scope.cancel()
            group.start_soon(watch)
            group.start_soon(transmit)


def create_app(chain_factory=create_chain, limits=Limits(), trace_dir=None):
    app = FastAPI(title="Streaming Assessment")

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/stream")
    async def stream(topic: str = Query("LCEL"), events: bool = False):
        try:
            topic = topic_value(topic, limits)
            chain = chain_factory(limits, events=events)
        except ValueError as exc:
            status = 503 if "OPENAI_API_KEY" in str(exc) else 400
            raise HTTPException(status, detail=str(exc)) from exc
        trace = Trace("sse_events" if events else "sse", trace_dir)

        async def body():
            try:
                async with aclosing(stream_async(chain, topic, trace, limits, events)) as iterator:
                    async for item in iterator:
                        yield "data: " + json.dumps(item, ensure_ascii=False) + "\n\n"
            except (asyncio.CancelledError, GeneratorExit):
                trace.finish("cancelled", reason="client_disconnected")
                raise
            except Exception:
                yield 'data: {"event":"error","message":"Stream failed"}\n\n'
            finally:
                if trace.status == "running":
                    trace.finish("cancelled", reason="response_closed")

        return DisconnectAwareResponse(body(), media_type="text/event-stream", headers={
            "Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no", "X-Run-ID": trace.id
        })
    return app


app = create_app()
