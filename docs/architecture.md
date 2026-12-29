# Topic 14 — Streaming architecture

## Components

- `src/streaming.py`: prompt/model/parser LCEL chain, local notes retriever and metadata tool, validated incremental text, bounded retry, deadlines, budgets and JSON traces.
- `src/server.py`: FastAPI SSE route. An ASGI receive task watches for client disconnect and cancels the sending task. The generator is explicitly closed, including on cancellation.
- `src/benchmark.py`: ten independent streamed requests, TTFT and elapsed total measured with a monotonic clock.
- `tasks/`: individually runnable real demonstrations; guardrail evidence uses intentionally injected offline failures.
- `dashboard/app.py`: real HTTP SSE consumer, benchmark and trace viewer.

## Flow

```mermaid
flowchart LR
    A[Terminal or Streamlit] --> B[FastAPI SSE]
    B --> C[Validate topic and budgets]
    C --> D[LCEL chain]
    D --> E[Retriever and tool in event mode]
    E --> F[Prompt and OpenAI chat model]
    D --> F
    F --> G[Validate each text fragment]
    G --> H[SSE JSON frames]
    H --> A
    B --> I[ASGI disconnect watcher]
    I -->|Cancel| F
    G --> J[JSON trace]
    I --> J
```

The server uses UTF-8 text/event-stream with no-cache and proxy buffering disabled. Output is not accumulated before delivery; each fragment is validated before publication. Structural validation cannot guarantee factual accuracy. Already delivered text cannot be retracted if a later fragment fails. Retries are allowed before any visible output only to avoid duplicate text/events. The sync path uses the configured model request timeout, and checks the overall elapsed deadline between fragments; the async path uses an overall asyncio timeout. Usage counts use the configured tokenizer estimate, including a fixed prompt margin; provider accounting may differ. Traces hold timings, event names, counts and status, not secrets or raw user prompts. The local demonstrator retriever is deliberately small, not a production search engine.
