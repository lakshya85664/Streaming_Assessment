"""Measure actual streaming latency using independent runs."""
from contextlib import aclosing
import statistics
import time

from src.streaming import Limits, Trace, stream_async


async def benchmark(chain, topic, runs=10, limits=Limits(), trace_dir=None):
    if not 1 <= runs <= 10:
        raise ValueError("Runs must be between 1 and 10")
    results = []
    for i in range(runs):
        trace = Trace("ttft", trace_dir)
        start = time.perf_counter()
        try:
            async with aclosing(stream_async(chain, topic, trace, limits)) as stream:
                async for event in stream:
                    if event["event"] == "done":
                        results.append({"run": i+1, "run_id": trace.id, "ttft_ms": trace.first,
                                        "total_ms": (time.perf_counter()-start)*1000, "status": "completed"})
        except Exception as exc:
            results.append({"run": i+1, "run_id": trace.id, "status":"failed","error":type(exc).__name__})
    successful = [r for r in results if r["status"] == "completed"]
    return {"runs": runs, "successful_runs": len(successful), "results": results,
            "mean_ttft_ms": statistics.mean(r["ttft_ms"] for r in successful) if successful else None,
            "mean_total_ms": statistics.mean(r["total_ms"] for r in successful) if successful else None}
