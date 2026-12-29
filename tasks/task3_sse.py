"""Run against the local Uvicorn server, not an in-process mock."""
import json
import httpx

if __name__ == "__main__":
    with httpx.stream("GET", "http://127.0.0.1:8000/stream", params={"topic":"LangChain streaming", "events":"true"}, timeout=60) as response:
        response.raise_for_status()
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["x-accel-buffering"] == "no"
        assert "no-cache" in response.headers["cache-control"]
        print("Headers:", dict(response.headers), flush=True)
        done = False
        for line in response.iter_lines():
            if line.startswith("data: "):
                event = json.loads(line[6:])
                print(event, flush=True)
                done = event["event"] == "done"
        assert done, "SSE stream did not complete"
    print("SSE SUCCESS")
