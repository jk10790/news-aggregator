# Architecture

How the system is put together and why. For the full historical rationale
behind each decision (the ADRs and the phase-by-phase build log), see
[`OVERHAUL_PLAN.md`](OVERHAUL_PLAN.md) — the decisions there are locked; do
not relitigate them.

---

## 1. System overview

A local-first, event-driven pipeline with two user-facing loops:

- **Push**: RSS → triage → vector store → scheduled per-user Telegram briefs.
- **Pull**: free-text questions to the bot, answered by a RAG pipeline over
  the same vector store.

```
                      ┌─────────────────────────────────────────────┐
                      │ docker-compose: redpanda, chroma, postgres, │
                      │                 taut, (redpanda-console)    │
                      └─────────────────────────────────────────────┘

 RSS feeds ──> ingestion/producer ──> [raw-articles] ──> ingestion/triage ──> [verified-articles]
   (cron/loop)      (Kafka)                (LLM via core/llm, tier=simple)        │
                                            failures -> [triage-dlq]              ▼
                                                                        storage/consumer
                                                                        (embed via core/embeddings,
                                                                         taxonomy bools, region,
                                                                         importance, semantic dedup, upsert)
                                                                                  │
                                                                                  ▼
                                                                              ChromaDB
                                                                                  │
 ┌────────────────────────── scheduler service (asyncio, 1-min tick) ────────────┤
 │  hourly: users due this hour -> union of their topics                         │
 │          -> topic modules (1 LLM call/topic, cached in Postgres)              │
 │          -> stitch per-user brief (0 LLM calls) -> deliver -> record          │
 │  daily 03:00 UTC: chroma retention cleanup                                    │
 └───────────────────────────────────────────────────────────────────────────────┘
                                                                                  │
 Telegram user <──> bot service (long-poll getUpdates)                            │
   /start  -> create user (telegram_chat_id), interest picker (inline keyboard)   │
   /topics -> picker    /schedule -> cadence+hour picker    /brief -> latest brief│
   free text -> RAG (LangGraph CRAG via core/llm) <───────────────────────────────┘
               └─> observer (implicit interests, taxonomy-constrained)

 FastAPI (api/) : /query (NDJSON stream), /brief/{chat_id}, /webhook/telegram (deploy mode), /health
```

---

## 2. Components

All application code lives in the `newsagg/` package (absolute imports, no
`sys.path` hacks — ADR-10). Each service below is a console entry point
defined in `pyproject.toml`; `scripts/dev.sh` launches the five long-running
ones.

| Package | Service / entry point | Responsibility |
| :--- | :--- | :--- |
| `newsagg/core/` | — (library) | Shared foundations: `taxonomy.py` (dynamic, DB-backed topic registry — see [`DATA_MODEL.md`](DATA_MODEL.md) §1), `regions.py` (static region registry derived from `config.RSS_FEEDS`), `llm.py` (the only LLM gateway), `embeddings.py` (the only SentenceTransformer), `models.py` (Kafka message contracts). |
| `newsagg/db/` | — (library) | SQLAlchemy schema + session factory. Postgres, Alembic-managed only (ADR-7). |
| `newsagg/ingestion/` | `newsagg-producer` (manual/cron), `newsagg-triage` | Producer pulls RSS feeds (each tagged with a region, per-feed item-count override supported), scrubs boilerplate, publishes `ArticleRaw` to `raw-articles`. Triage consumer classifies each article with an LLM (tier `simple`) into taxonomy slugs (unrecognized labels become discovery candidates, not dropped) + importance score, publishes `ArticleVerified` to `verified-articles`; failures go to `triage-dlq`. |
| `newsagg/storage/` | `newsagg-storage` | Consumes `verified-articles`; embeds explicitly, writes parent/child chunks to ChromaDB with per-topic boolean metadata, region, and real importance scores; semantic dedup; failures go to `storage-dlq`. Also owns retention cleanup. |
| `newsagg/processor/` | — (library, driven by scheduler) | `brief_engine.py`: builds one cached `TopicModule` per active (topic, region) pair per day (one LLM call each, tier `standard`), then stitches per-user briefs from cached modules with zero further LLM calls. Each module renders as an HTML `<blockquote>` card; the assembled brief is chunked into multiple Telegram messages if it would exceed the 4096-char `sendMessage` cap (`BRIEF_MESSAGE_CHAR_LIMIT`) — never splitting a module's card across two messages. |
| `newsagg/scheduler/` | `newsagg-scheduler` | Asyncio loop, 1-minute tick. On the hour: deliver briefs to users due that hour. Daily 03:00 UTC: ChromaDB retention pruning. |
| `newsagg/bot/` | `newsagg-bot` | Telegram long-poll loop (`poller.py`), thin Bot API wrapper (`telegram_api.py`), and transport-agnostic handlers (`handlers.py`) for commands, inline-keyboard callbacks, and free text. |
| `newsagg/api/` | `newsagg-api` | FastAPI: `/query` (NDJSON RAG stream), `/brief/{chat_id}`, `/webhook/telegram` (deploy-time alternative to long-polling — calls the same `handlers.py`), `/health`. `query_engine.py` is a LangGraph CRAG graph; `observer.py` extracts implicit interests from free text. |

---

## 3. Key design decisions

Condensed from the ADRs in [`OVERHAUL_PLAN.md`](OVERHAUL_PLAN.md) §2:

- **Telegram is the only channel; one product bot** (ADR-1/2). Long-polling
  by default so it runs on a laptop with no public URL; the webhook endpoint
  is a deploy-time alternative over the same handlers. Users are keyed
  solely on `telegram_chat_id`.
- **One LLM gateway** (ADR-3). Every LLM call goes through
  `newsagg.core.llm.complete()`. It is the only module allowed to construct
  an `openai.AsyncOpenAI` client. Tier selection happens client-side:
  `core/llm.py` maps the tier to an
  explicit model string (`TIER_MODELS`) and sends it to Taut, which back-maps
  the model to a tier via `TAUT_ROUTING_TIERS` (used only for its per-tier
  behaviors, e.g. skipping compression on the `simple` tier). Retries and the
  Taut-to-direct-Gemini fallback all live in `core/llm.py` and nowhere else.
- **Dynamic, DB-backed topic taxonomy** (ADR-4, revised — see
  [`DATA_MODEL.md`](DATA_MODEL.md) §1). `newsagg/core/taxonomy.py` reads
  active topics from the `topics` table rather than a hardcoded list.
  Triage seeds a `candidate` row for any label it emits that isn't already
  active, promoting to `active` at `config.TOPIC_PROMOTE_THRESHOLD`
  sightings; only active topics get a Chroma boolean, appear in the
  interest picker, or are usable by the Observer. Seeded active: `ai`,
  `engineering`, `security`, `business`, `science`, `sports`, plus the
  pseudo-topic `top` (importance ≥ 8, any category, still a hardcoded
  constant since it isn't a discovered subject).
- **Region axis, orthogonal to topic** (`newsagg/core/regions.py`). Regions
  are tagged at the RSS feed level (`config.RSS_FEEDS`), not LLM-inferred —
  `india`, `india_telangana_ap` (Telangana + Andhra Pradesh, combined —
  the only states with dedicated English-language regional press), `us`,
  `global`. A user's brief draws on the cross-product of their active
  category × region picks; no region picks defaults to unscoped (`global`)
  for every category.
- **Topic-centric briefs, O(topics × regions) not O(users)** (ADR-5). One
  LLM call per active (topic, region) pair per day, cached as a
  `TopicModule` row; per-user briefs are template-stitched HTML with zero
  additional LLM calls.
- **Interest decay** (ADR-13). Explicit interests (user tapped a button)
  never decay. Implicit interests (Observer-inferred) decay
  `0.5 ** (days_since / 14)` and drop out below 0.2.
- **No interest filter on conversational RAG** (ADR-12). Users can ask about
  anything; interests drive briefs only.
- **Reliability choices**: manual Kafka offset commits with DLQ topics
  (ADR-11), Alembic-only schema management (ADR-7), explicit embeddings for
  parents and children (ADR-8), Telegram HTML parse mode with escaping
  everywhere (ADR-9).

---

## 4. LLM call inventory

Every call site, its tier, and its cost profile:

| Call site | Tier | Frequency |
| :--- | :--- | :--- |
| Triage classification (`ingestion/triage.py`) | `simple` (local Ollama) | Per ingested article |
| Topic module generation (`processor/brief_engine.py`) | `standard` (Gemini) | Once per active topic per day (Postgres-cached) |
| RAG router / query translation / evaluator (`api/query_engine.py`) | `simple` | Per free-text question |
| RAG answer generation (`api/query_engine.py`) | `complex` (Gemini, streamed) | Per free-text question |
| Observer implicit-interest extraction (`api/observer.py`) | `simple` | Per free-text question (fire-and-forget) |

Brief assembly and delivery make **zero** LLM calls.

---

## 5. Related docs

- [`DATA_MODEL.md`](DATA_MODEL.md) — tables, Kafka message shapes, Chroma metadata, callback protocol.
- [`OPERATIONS.md`](OPERATIONS.md) — running, ingesting, backfills, troubleshooting.
- [`DEVELOPMENT.md`](DEVELOPMENT.md) — setup, tests, conventions and grep gates.
- [`ROADMAP.md`](ROADMAP.md) — future features and their pre-designed hook points.
