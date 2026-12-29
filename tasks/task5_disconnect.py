"""Intentionally close a real HTTP connection after the first output token."""
import json
import time
import httpx
from src.streaming import ROOT

if __name__ == "__main__":
    with httpx.stream("GET", "http://127.0.0.1:8000/stream",
                      params={"topic":"Explain streaming cancellation and latency in detail"},
                      timeout=60) as response:
        response.raise_for_status()
        run_id = response.headers["x-run-id"]
        first = False
        for line in response.iter_lines():
            if line.startswith("data: ") and json.loads(line[6:])["event"] == "token":
                first = True
                print("Received first token; closing HTTP connection:", run_id, flush=True)
                break
        assert first, "No token received"
    path = ROOT / "traces" / f"sse_{run_id}.json"
    deadline = time.monotonic() + 10
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    if not path.exists():
        raise SystemExit("Cancellation trace missing")
    report = json.loads(path.read_text(encoding="utf-8"))
    print(json.dumps(report, indent=2))
    assert report["status"] == "cancelled", "Model completed before disconnect was processed; rerun."
    print("DISCONNECT CANCELLATION VERIFIED")
