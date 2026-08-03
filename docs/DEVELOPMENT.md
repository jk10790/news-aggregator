# Development Guide

Setup, testing, and the conventions that keep the codebase in its
post-overhaul shape. Architecture background: [`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## 1. Setup

Requirements: Python ≥ 3.11, Docker (compose), and for the `simple` LLM tier
a local [Ollama](https://ollama.com) with `llama3.1` pulled (the Taut
container reaches it at `host.docker.internal:11434`).

```bash
cp .env.example .env    # set TELEGRAM_BOT_TOKEN + ANTHROPIC_API_KEY at minimum

python -m venv .venv && source .venv/bin/activate
pip install -e ".[test]"

docker compose up -d    # redpanda, redpanda-console, chroma, postgres, taut
alembic upgrade head
./scripts/dev.sh        # launches api, triage, storage, bot, scheduler
```

Note: the Taut compose service builds its image from a sibling checkout at
`../taut` — keep that repo cloned next to this one. After pulling Taut
changes, run `docker compose build taut`.

---

## 2. Testing

```bash
pytest tests/unit          # hermetic: no docker, no network, no real LLM
docker compose up -d
pytest tests/e2e -m e2e    # real Postgres/Redpanda/Chroma; LLM + Telegram mocked
```

`tests/unit/` covers: taxonomy invariants, the LLM gateway (respx-mocked
Taut→Anthropic fallback and retries), triage validation and DLQ routing, the
Chroma `topic_filter` where-clauses, interest decay, brief HTML assembly and
escaping, scheduler due-selection, query translation, the Observer, and bot
handlers (fake Telegram API + in-memory sqlite).

`tests/e2e/test_pipeline.py` is the load-bearing test: it seeds a real user
through the real handlers, publishes a real article through real Redpanda,
runs real triage + storage batches (LLM canned), then runs the real hourly
scheduler and asserts one Telegram `sendMessage` containing the article's
title and URL, a delivered `Brief` row, and that a re-run sends nothing.
When touching pipeline code, run it before declaring done.

---

## 3. Conventions and grep gates

These are hard rules from the overhaul (see `OVERHAUL_PLAN.md` §7); the
greps must stay clean:

```bash
# Only core/llm.py may construct an LLM client:
grep -rn "AsyncOpenAI\|import openai" newsagg/ | grep -v core/llm.py

# Banned remnants — must return nothing:
grep -rn "CACHE BUST\|example.com\|twilio\|import taut\|sys.path.append" newsagg/
grep -rn "parse_mode.*Markdown" newsagg/
```

- **All LLM calls** go through `newsagg.core.llm.complete(tier=..., ...)`.
  Retries, tier routing, and fallback live there — never at call sites.
- **All embeddings** come from `newsagg.core.embeddings.embed()`.
- **Topic strings** are taxonomy slugs, validated at boundaries. Never
  introduce free-form topic strings into metadata or interests.
- **Postgres schema changes** go through Alembic revisions with named
  constraints. No `create_all`.
- **Telegram output** is HTML parse mode with `html.escape()` on all dynamic
  text. Never Markdown mode.
- **No patch scripts.** Direct file edits only — string-replace patch
  scripts caused the pre-overhaul mess.
- Absolute imports (`from newsagg.core.llm import complete`) only.

---

## 4. Common changes

**Add an RSS feed** — add a URL to `RSS_FEEDS` in `newsagg/config.py`. If
its subject falls outside the taxonomy, articles will triage as irrelevant.

**Add a taxonomy topic** — append a `Topic` to `TAXONOMY` in
`newsagg/core/taxonomy.py`, add the slug to the triage prompt's enumerated
list (`newsagg/ingestion/prompts/triage_system_prompt.txt`), and re-ingest
(`scripts/backfill_reingest.py`) so existing Chroma entries gain the new
`topic_<slug>` boolean. Picker, Observer, and filters pick it up
automatically from `TAXONOMY`.

**Add a bot command** — add a handler in `newsagg/bot/handlers.py` and
register it in the command dispatcher there; both the poller and the webhook
route through the same `handle_update`, so no transport changes needed. Add
a case to `tests/unit/test_handlers.py`.

**Change the DB schema** — edit `newsagg/db/schema.py`, then
`alembic revision --autogenerate -m "..."`, name every constraint, and check
both `upgrade` and `downgrade` run.

**Prompt changes** — prompts live as versioned `.txt` files
(`ingestion/prompts/`, `processor/prompts/`, `api/prompts/`). Bump the
version header when changing behavior.

---

## 5. Future work

Planned features and their pre-designed hook points live in
[`ROADMAP.md`](ROADMAP.md). Proposals belong there — in the repo — not in
external notes folders.
