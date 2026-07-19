# Taut Integration Fixes — Implementation Plan

Status: ready to implement
Source: pressure-test review of the Taut overhaul (`../taut` @ `56ae05a`) against this repo, 2026-07-18.

This plan is written so each task can be implemented independently by a smaller model. Every task states
exactly which files to touch, the precise edit, and an acceptance check. Do the tasks **in order** — later
tasks assume earlier ones are done. Do not make any change not listed here.

## Background (read once, don't act on this section)

Taut's proxy consumes exactly one custom header: `X-Taut-Namespace` (`../taut/taut/proxy/routes.py:82`).
The headers `X-Taut-Tier`, `X-Taut-System`, and `X-Taut-Context` that `newsagg/core/llm.py` sends are read
by nothing and do nothing. Tier selection actually works because newsagg sends an explicit model string
from `TIER_MODELS`, and Taut's routing layer back-maps that model to a tier using `TAUT_ROUTING_TIERS`
(`../taut/taut/layers/routing/middleware.py:24-32`).

Taut's proxy also runs a semantic cache that cannot be disabled by environment variable (memory backend,
similarity threshold 0.95, TTL 600s). All triage calls currently share `namespace="system"` and the same
system prompt, so two near-identical syndicated articles within 10 minutes can return each other's cached
triage output. The fix is a unique namespace per article, which makes each article its own cache scope.

---

## Task 1 — Per-article cache namespace in triage (correctness fix, do first)

**File:** `newsagg/ingestion/triage.py`

In `triage_article`, change the `complete(...)` call's `namespace` argument from the literal `"system"`
to the article's URL, which is unique per article:

```python
# before
        namespace="system",
# after
        namespace=article.link,
```

Leave every other argument of that call unchanged (Task 2 will remove `context=` separately).

**Why:** Taut's semantic cache scopes lookups by namespace. A unique namespace per article means an
article can never receive another article's cached triage result.

**Acceptance:**
- `grep -n 'namespace=article.link' newsagg/ingestion/triage.py` shows one match.
- `grep -n 'namespace="system"' newsagg/ingestion/triage.py` shows no match.
- `pytest tests/unit -q` passes.

---

## Task 2 — Remove dead headers and the dead `context` parameter

Taut ignores `X-Taut-Tier`, `X-Taut-System`, and `X-Taut-Context`. Remove them and the `context`
parameter that feeds one of them.

**File 1:** `newsagg/core/llm.py`

Edit the signature of `complete` — remove `context: str = ""`:

```python
# before
async def complete(*, tier: str, system: str, user: str,
                   response_model: type[BaseModel] | None = None,
                   namespace: str = "system", context: str = "",
                   stream: bool = False, max_retries: int = 3):
# after
async def complete(*, tier: str, system: str, user: str,
                   response_model: type[BaseModel] | None = None,
                   namespace: str = "system",
                   stream: bool = False, max_retries: int = 3):
```

Edit the headers dict — keep only the namespace header:

```python
# before
    headers = {"X-Taut-Namespace": namespace, "X-Taut-System": "NewsAggregator",
               "X-Taut-Context": context, "X-Taut-Tier": tier}
# after
    headers = {"X-Taut-Namespace": namespace}
```

**File 2 — call sites.** Remove the entire `context=...,` argument line from each of these calls
(the argument no longer exists; leaving any of them causes a `TypeError` at runtime):

| File | Call | Line to delete |
|---|---|---|
| `newsagg/ingestion/triage.py` | `triage_article` | `context="Triage",` |
| `newsagg/processor/brief_engine.py` | `build_topic_module` | `context="TopicModule",` |
| `newsagg/api/observer.py` | extraction call | `context="extract",` |
| `newsagg/api/query_engine.py` | translate call | `context="translate",` |
| `newsagg/api/query_engine.py` | router call | `context="router",` |
| `newsagg/api/query_engine.py` | evaluator call | `context="evaluator",` |
| `newsagg/api/query_engine.py` | `generate_node` | `context="generate",` |

**Acceptance:**
- `grep -rn 'context=' newsagg/ --include='*.py' | grep -v context_text` shows no `complete(` call sites.
- `grep -rn 'X-Taut' newsagg/` shows only the single `X-Taut-Namespace` line in `core/llm.py`.
- `pytest tests/unit -q` passes.

---

## Task 3 — Drop streaming from the RAG generate path

`generate_node` in `newsagg/api/query_engine.py` requests `stream=True` but only accumulates the chunks
into one string — nothing is delivered incrementally. Streaming there is pure overhead and, worse,
mid-stream provider failures bypass `complete()`'s retry/fallback (which only guards the initial call).

**File:** `newsagg/api/query_engine.py`, function `generate_node`.

Replace the streaming call and the accumulation loop with a plain call. The current code is:

```python
    response = await complete(
        tier="complex",
        system="You are a factual, conversational AI news assistant.",
        user=prompt,
        namespace=str(state["chat_id"]),
        stream=True,
    )
    answer = ""
    async for chunk in response:
        content = chunk.choices[0].delta.content
        if content:
            answer += content
```

Replace it with:

```python
    answer = await complete(
        tier="complex",
        system="You are a factual, conversational AI news assistant.",
        user=prompt,
        namespace=str(state["chat_id"]),
    )
```

Keep all code after the loop that uses `answer` exactly as it is. (Note: if Task 2 was done first, the
`context="generate",` line is already gone; otherwise remove it as part of this edit.)

Then in `newsagg/core/llm.py`, remove streaming support entirely (no caller remains):

- In the signature, remove `stream: bool = False,`.
- Remove `stream=stream,` from the `client.chat.completions.create(...)` call.
- Remove the two lines:
  ```python
                if stream:
                    return resp
  ```
- In the docstring, delete the mention of the async chunk iterator, leaving:
  `"""Returns str or a parsed response_model instance."""`

**Acceptance:**
- `grep -rn 'stream' newsagg/ --include='*.py'` shows no matches related to LLM calls.
- `pytest tests/unit -q` passes.

---

## Task 4 — Reduce retry multiplication

Taut retries each provider call internally (`num_retries=2`, i.e. up to 3 tries with backoff) before
returning HTTP 500. newsagg then retries the whole route loop 3 times with its own backoff. Worst case
is ~12 provider attempts plus sleeps for one logical call. Cut the outer loop to 2.

**File:** `newsagg/core/llm.py`

In the signature of `complete`, change `max_retries: int = 3` to `max_retries: int = 2`.

Do not change any call site — none passes `max_retries` explicitly.

**Acceptance:**
- `grep -n 'max_retries: int = 2' newsagg/core/llm.py` shows one match.
- `pytest tests/unit -q` passes. If a test asserts three attempts (see
  `tests/unit/test_llm_gateway.py`, e.g. a `call_count` assertion), update that assertion to match
  two attempts — the test verifies the retry loop, not a contract with production traffic.

---

## Task 5 — Compose: build a pinned Taut image instead of pip-installing at container start

Today the `taut` service is a bare `python:3.11-slim` that runs `pip install` on **every** container
start (slow, network-dependent, and health-check flaps because `start_period: 30s` is shorter than the
install). It also runs whatever is currently checked out in `../taut`, unpinned.

**File:** `docker-compose.yml`, service `taut` only. Replace the service definition with:

```yaml
  taut:
    build:
      context: ../taut
      dockerfile_inline: |
        FROM python:3.11-slim
        WORKDIR /taut
        COPY . .
        RUN pip install --no-cache-dir '.[cache,proxy]'
        ENV HF_HOME=/hf-cache
        CMD ["taut", "serve", "--port", "8000"]
    container_name: taut
    ports:
      - "8000:8000"
    environment:
      - TAUT_PROXY_HOST=0.0.0.0
      - GEMINI_API_KEY=${GEMINI_API_KEY:-}
      - OLLAMA_API_BASE=http://host.docker.internal:11434
      # Defaults match newsagg/core/llm.py TIER_MODELS exactly (ADR-3):
      # simple -> ollama/llama3.1, standard & complex -> gemini/gemini-2.5-flash.
      - TAUT_ROUTING_TIERS={"simple":["ollama/${OLLAMA_MODEL:-llama3.1}"],"standard":["gemini/${GEMINI_MODEL:-gemini-2.5-flash}"],"complex":["gemini/${GEMINI_MODEL:-gemini-2.5-flash}"]}
    volumes:
      - hf_cache:/hf-cache
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/v1/taut/metrics', timeout=3)"]
      interval: 10s
      timeout: 5s
      retries: 5
      start_period: 60s
```

And add `hf_cache:` under the top-level `volumes:` key (next to `postgres_data:`).

Notes for the implementer:
- The `../taut` source mount is intentionally **removed** — the image now bakes the code in at build
  time. Rebuilding (`docker compose build taut`) is the explicit step that picks up Taut changes; the
  compose file no longer tracks the sibling working tree live.
- `HF_HOME=/hf-cache` plus the named volume persists the downloaded ONNX embedding model
  (`Xenova/all-MiniLM-L6-v2`) across container recreations, so only the very first request ever
  downloads it.
- Do not touch the other services.

**Acceptance:**
- `docker compose config` parses without error.
- `docker compose up -d --build taut` reaches `healthy` (`docker inspect -f '{{.State.Health.Status}}' taut`).
- `curl -s localhost:8000/v1/taut/metrics` returns JSON with `total_requests`.

---

## Task 6 — Documentation corrections

**File 1:** `docs/ARCHITECTURE.md` — the sentence around lines 84-85 currently says tier routing happens
via the Taut proxy and implies the `X-Taut-Tier` header does it. Rewrite that passage to:

> Tier selection happens client-side: `core/llm.py` maps the tier to an explicit model string
> (`TIER_MODELS`) and sends it to Taut, which back-maps the model to a tier via `TAUT_ROUTING_TIERS`
> (used only for its per-tier behaviors, e.g. skipping compression on the `simple` tier). Retries and
> the Taut-to-direct-Gemini fallback all live in `core/llm.py` and nowhere else.

**File 2:** `docs/OPERATIONS.md` — in the Taut row of the services table (line ~18), replace
"Mounts sibling `../taut` checkout." with "Image built from sibling `../taut` checkout; rebuild with
`docker compose build taut` to pick up Taut changes." Then append a new paragraph to the
troubleshooting section:

> Taut's semantic cache (10-minute TTL, similarity 0.95) is always on in the proxy and has no
> disable switch. newsagg isolates triage calls from it by using the article URL as the cache
> namespace; chat calls are scoped per `chat_id`. If a stale answer is suspected, restart the taut
> container (memory backend — restart clears it).

**File 3:** `docs/DEVELOPMENT.md` — lines ~25-26 describe the sibling mount. Replace with:

> Note: the Taut compose service builds its image from a sibling checkout at `../taut` — keep that
> repo cloned next to this one. After pulling Taut changes, run `docker compose build taut`.

**File 4:** `README.md` — check the Taut row (line ~63) still matches reality after Task 5; if it
mentions mounting, apply the same wording as OPERATIONS.md.

**Acceptance:** `grep -rn 'X-Taut-Tier' docs/ README.md` shows no matches;
`grep -rn 'mounts' docs/ README.md -i | grep -i taut` shows no matches.

---

## Task 7 (optional, separate repo) — Taut env-var gaps

These changes go in `../taut`, not this repo. Skip unless explicitly asked to do them.

1. **`TAUT_CACHE_ENABLED`** — in `taut/core/config.py::TautConfig.from_env`, before building
   `cache_config`, read `os.getenv("TAUT_CACHE_ENABLED")`; if it is set to `"false"`/`"0"` (case-
   insensitive), set `kwargs["cache"] = None` and skip the rest of the cache block.
2. **`TAUT_NUM_RETRIES`** — in the same function, if `os.getenv("TAUT_NUM_RETRIES")` is set, pass
   `kwargs["num_retries"] = int(...)`.
3. Document both in `docs/configuration.md` (environment-variables table) and
   `docs/integration.md` (same table).
4. Add a unit test per variable next to the existing `from_env` tests.

**Acceptance:** taut's own test suite passes; `TAUT_CACHE_ENABLED=false taut serve` starts a pipeline
whose `pipeline.middlewares` contains no cache layer.

---

## Final verification (after Tasks 1-6)

```bash
pytest tests/unit -q
grep -rn "X-Taut-Tier\|X-Taut-System\|X-Taut-Context" newsagg/ docs/ README.md   # expect: nothing
grep -rn "stream" newsagg/core/llm.py                                            # expect: nothing
docker compose config -q
```

Then run the live smoke test from `docs/OPERATIONS.md` (Telegram flow) — still pending since the
overhaul merge; these changes touch the same gateway path.
