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
- **Topic strings** are taxonomy slugs, validated at boundaries. Unrecognized
  labels from the LLM are normalized and tracked via
  `taxonomy.record_sighting()` (discovery candidates), never written into
  metadata/interests as free-form strings directly.
- **Postgres schema changes** go through Alembic revisions with named
  constraints. No `create_all`.
- **Telegram output** is HTML parse mode with `html.escape()` on all dynamic
  text. Never Markdown mode.
- **No patch scripts.** Direct file edits only — string-replace patch
  scripts caused the pre-overhaul mess.
- Absolute imports (`from newsagg.core.llm import complete`) only.

---

## 4. Common changes

**Add an RSS feed** — add an entry to `RSS_FEEDS` in `newsagg/config.py`:
`{"url": ..., "region": "india" | "india_telangana_ap" | "us" | "global", "max_items": <optional override>}`.
If its subject falls entirely outside what the triage prompt enumerates,
articles will either triage as irrelevant or seed new discovery candidates
(see below) rather than an existing category — that's expected, not a bug.

**Add/change a taxonomy category** — the taxonomy is dynamic
(`newsagg/db/schema.Topic`, `newsagg/core/taxonomy.py`), not a hardcoded
list: a topic label the triage LLM emits that isn't already an active slug
is auto-registered as a `candidate` row and promotes to `active` once seen
`config.TOPIC_PROMOTE_THRESHOLD` times — no code change needed for organic
growth. To seed a category active immediately (bypass discovery) or retire
one, write an Alembic migration against the `topics` table (see
`alembic/versions/f1a2b3c4d5e6_consolidate_topic_categories.py` for the
pattern) and, if consolidating existing categories, update the triage
prompt's alias map (`newsagg/ingestion/triage.py::_TOPIC_ALIASES`) so old
LLM output routes to the new slug. Re-ingest
(`scripts/backfill_reingest.py`) so existing Chroma entries gain the new
`topic_<slug>` boolean — picker, Observer, and filters pick up active
topics automatically via `taxonomy.active_topics()` (TTL-cached, no restart
needed beyond the cache window).

**Add a region** — regions are static, derived from `RSS_FEEDS` at
`newsagg/core/regions.py` (`all_regions()`), so tagging a new feed with an
unseen region slug is enough for it to appear; add a friendly label/emoji
to `regions._LABELS` too, or it'll fall back to a title-cased slug.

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
