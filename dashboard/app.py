"""Interactive SSE client and benchmark viewer."""
import json
import os
from pathlib import Path
import httpx
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
st.set_page_config(page_title="Streaming Lab", page_icon="⚡", layout="wide")
st.title("Streaming Lab")
st.caption("LangChain incremental generation • live SSE • latency and cancellation traces")
base_url = os.getenv("STREAMING_SERVER_URL", "http://127.0.0.1:8000").rstrip("/")
live, metrics, traces = st.tabs(["Live streaming", "TTFT benchmark", "Run traces"])
with live:
    topic = st.text_input("Topic", "Explain LangChain and SSE")
    events = st.checkbox("Show tool and retriever events", value=True)
    if st.button("Start streaming", type="primary"):
        output = st.empty()
        event_view = st.empty()
        running = []
        text = ""
        try:
            with httpx.stream("GET", base_url+"/stream", params={"topic":topic,"events":str(events).lower()}, timeout=60) as r:
                r.raise_for_status()
                st.caption("Run ID: "+r.headers.get("x-run-id",""))
                for line in r.iter_lines():
                    if not line.startswith("data: "):
                        continue
                    data = json.loads(line[6:])
                    if data["event"] == "token":
                        text += data["delta"]
                        output.markdown(text)
                    elif data["event"] == "done":
                        st.success(f"Complete — first token {data['ttft_ms']:.2f} ms")
                    elif data["event"] == "error":
                        st.error(data["message"])
                    else:
                        running.append(data)
                        event_view.json(running)
        except Exception as e:
            st.error(f"Stream unavailable: {type(e).__name__}. Verify server and credentials.")
with metrics:
    path = ROOT / "reports/task4_ttft.json"
    if path.exists():
        report = json.loads(path.read_text(encoding="utf-8"))
        cols = st.columns(3)
        cols[0].metric("Successful runs", f"{report['successful_runs']}/{report['runs']}")
        for col, label, key in [(cols[1],"Mean TTFT","mean_ttft_ms"),(cols[2],"Mean total","mean_total_ms")]:
            value = report[key]
            col.metric(label, f"{value:.2f} ms" if value is not None else "N/A")
        st.dataframe(report["results"], use_container_width=True)
        import pandas as pd
        df = pd.DataFrame(report["results"])
        if {"ttft_ms","total_ms"}.issubset(df.columns):
            st.line_chart(df.set_index("run")[["ttft_ms","total_ms"]])
    else:
        st.info("Run Task 4 to generate the benchmark report.")
with traces:
    files = sorted((ROOT/"traces").glob("*.json"), key=lambda p:p.stat().st_mtime, reverse=True)
    if files:
        selected = st.selectbox("Trace", files, format_func=lambda p:p.name)
        st.json(json.loads(selected.read_text(encoding="utf-8")))
    else:
        st.info("Execute a streaming task to generate traces.")
