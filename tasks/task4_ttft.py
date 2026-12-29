import asyncio
import json
import logging
from src.streaming import ROOT, create_chain
from src.benchmark import benchmark

async def main():
    report = await benchmark(create_chain(), "Explain token streaming and TTFT", runs=10)
    out = ROOT / "reports" / "task4_ttft.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    if report["successful_runs"] != 10:
        raise SystemExit("Not all ten runs completed; inspect traces.")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
