import logging
from src.streaming import Trace, create_chain, stream_tokens

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    trace = Trace("task1_tokens")
    for token in stream_tokens(create_chain(), "LangChain LCEL and token streaming", trace):
        print(token, end="", flush=True)
    print(f"\nTTFT: {trace.first:.2f} ms | Trace: {trace.id}")
