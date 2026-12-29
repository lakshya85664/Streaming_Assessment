# Implement Streaming in Code — Topic 14

## Setup

Windows CMD, project root, activated virtual environment. Keep your existing pinned requirements.txt and .env. Required packages: langchain, langchain-core, langchain-openai, fastapi, uvicorn, python-dotenv, httpx, pytest, streamlit, pandas, tiktoken, anyio.

Set OPENAI_API_KEY in .env only; optionally OPENAI_MODEL=gpt-4o-mini.

## Execute

```cmd
python -m pytest tests -v
python -m tasks.task1_tokens
python -m tasks.task2_events
python -m uvicorn src.server:app --host 127.0.0.1 --port 8000
```

In a second activated terminal:

```cmd
python -m tasks.task3_sse
python -m tasks.task4_ttft
python -m tasks.task5_disconnect
python -m tasks.guardrail_evidence
python -m streamlit run dashboard/app.py
```

## Evidence

Save execution logs into evidence/ and retain traces/*.json and reports/task4_ttft.json. The real demos require credentials and network. Tests use controlled offline doubles for deterministic success/failure cases. Task 5 succeeds only if the actual client close produces a cancelled trace. If a very fast model completes before the disconnect arrives, report the completed trace honestly and repeat the demonstration.

## Assessment mapping

| Task | Main implementation | Evidence |
|---|---|---|
| 1 | stream_tokens / .stream() | Printed chunks, token trace |
| 2 | stream_async / astream_events v2 | Actual retriever/tool events and text |
| 3 | FastAPI SSE | HTTP headers and frames |
| 4 | benchmark | Ten per-run TTFT/total measurements |
| 5 | DisconnectAwareResponse | Actual HTTP disconnect status and upstream closure test |

## Verified results (29 December 2026)

- Windows, Python 3.13.9, pytest 9.2.0.
- Task 1: actual OpenAI stream completed, 188 estimated output tokens, TTFT 11,539.70 ms.
- Task 2: actual retriever and tool start/end events verified; the first standalone run hit the step limit. After raising the default to 4,096, the event-mode HTTP stream and dashboard completed. Retain the separate Task 2 rerun transcript.
- Task 3: real Uvicorn HTTP SSE completed with text/event-stream, no-cache and X-Accel-Buffering: no. TTFT 1,377.94 ms.
- Task 4: 10/10 live runs completed; average TTFT 887.61 ms; average total 3,119.89 ms.
- Task 5: client closed after first token; server trace records cancelled at 934.75 ms total (TTFT 931.98 ms).
- Final pytest: 16/16 passed in 1.61 seconds. All tests use controlled doubles; live demos are separate evidence.
- Guardrail evidence command was executed; review the saved log before submission.

### Ten-run benchmark

| Run | TTFT (ms) | Total (ms) |
|---:|---:|---:|
| 1 | 1929.06 | 4170.53 |
| 2 | 592.68 | 2880.52 |
| 3 | 647.11 | 2732.17 |
| 4 | 993.78 | 3046.09 |
| 5 | 1534.49 | 3598.07 |
| 6 | 581.79 | 2968.47 |
| 7 | 603.30 | 2917.46 |
| 8 | 654.88 | 2836.48 |
| 9 | 668.29 | 3202.83 |
| 10 | 670.71 | 2846.33 |

### Actual pytest output

```text
tests/test_streaming.py::TestStreaming::test_asgi_disconnect_cancels_upstream PASSED [  6%]
tests/test_streaming.py::TestStreaming::test_benchmark PASSED            [ 12%]
tests/test_streaming.py::TestStreaming::test_consumer_disconnect PASSED  [ 18%]
tests/test_streaming.py::TestStreaming::test_error_after_first_token_no_retry PASSED [ 25%]
tests/test_streaming.py::TestStreaming::test_event_output_failure PASSED [ 31%]
tests/test_streaming.py::TestStreaming::test_event_stream PASSED         [ 37%]
tests/test_streaming.py::TestStreaming::test_input_budget PASSED         [ 43%]
tests/test_streaming.py::TestStreaming::test_invalid_benchmark PASSED    [ 50%]
tests/test_streaming.py::TestStreaming::test_invalid_input PASSED        [ 56%]
tests/test_streaming.py::TestStreaming::test_output_budget PASSED        [ 62%]
tests/test_streaming.py::TestStreaming::test_quarantine PASSED           [ 68%]
tests/test_streaming.py::TestStreaming::test_retry PASSED                [ 75%]
tests/test_streaming.py::TestStreaming::test_sse_success_and_invalid_topic PASSED [ 81%]
tests/test_streaming.py::TestStreaming::test_step_limit PASSED           [ 87%]
tests/test_streaming.py::TestStreaming::test_timeout PASSED              [ 93%]
tests/test_streaming.py::TestStreaming::test_token_success PASSED        [100%]
============================= 16 passed in 1.61s ==============================
```

### Fixes and limitations

Tokenizer initialization is warmed outside the two-second cancellation test. The step cap was raised from 512 to 4,096 to accommodate internal LCEL event traffic; the explicit step-limit test and all other bounds remain in place. TTFT is measured at the first nonempty validated fragment, not at HTTP header arrival. The first Task 1 run was much slower than the later benchmark; network latency, initialization and provider scheduling vary. A cancelled server-side trace does not prove the provider stopped billing instantaneously.


## Reflection

The main challenge in streaming is balancing early output with safety and observability. A conventional synchronous response waits until its full content is available, while the streaming pipeline can immediately publish each nonempty fragment. I selected a LangChain prompt, chat model and string parser because their composition gives the implementation a small interface while allowing separate synchronous and asynchronous consumption. Event streaming extends this by revealing an actual retrieval step and a tool invocation rather than relying on arbitrary status messages.

The most important design decision was to validate output incrementally. Buffering the full response for validation would negate the user experience benefit of streaming. Therefore, each fragment is inspected for type and invalid control characters, and accumulated output is checked against a token budget before publication. This establishes structural safeguards but does not guarantee that every claim is correct. If a later fragment fails, previously sent content cannot be taken back; the client instead receives a terminal error.

Retries must also respect delivery state. Transient failures before the first visible event can be retried with exponentially increasing delays. After streaming starts, automatic retries would risk emitting duplicate or contradictory content. Explicit step limits and asynchronous deadlines bound the amount of work. The synchronous path also uses the provider request timeout and verifies the elapsed deadline between chunks.

Disconnect handling is particularly significant because a user might close the page while generation continues. A dedicated ASGI task watches for disconnect messages and cancels the streaming task; closing the upstream iterator helps release resources. The ten-run benchmark captures monotonic time-to-first-token and total latency separately, making clear that faster initial feedback does not necessarily imply faster overall completion. The tests exercise expected and exceptional behavior using controlled doubles, while real model executions provide separate operational evidence. Future improvements include broader retrieval sources, semantic validation, explicit provider usage accounting, and testing cancellation under reverse proxy buffering and variable network conditions.

## Submission checklist

- Commit source, tests, pinned requirements, README, architecture, evidence, traces, report, and non-sensitive generated outputs.
- Do not commit .env, .venv, credentials, private information or caches. Use .env.example with blank key placeholder only.
- Verify the public GitHub repository opens and record a VS Code walkthrough showing source, passing tests and actual generated results.
