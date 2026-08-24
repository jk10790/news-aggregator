# Operations

Running the system day to day: services, ingestion, backfills, and
troubleshooting.

---

## 1. Services and ports

Infra (docker compose):

| Service | Port | Purpose |
| :--- | :--- | :--- |
| Redpanda | `9092` (host) / `29092` (docker net) | Kafka-compatible broker: `raw-articles`, `verified-articles`, `triage-dlq`, `storage-dlq` |
| Redpanda Console | `8080` | Web UI for topics/offsets/DLQs — [http://localhost:8080](http://localhost:8080) |
| ChromaDB | `8002` (container `8000`) | Vector store, collection `news_archive` |
| Postgres | `5432` | `users`, `interests`, `topic_modules`, `briefs` |
| Taut proxy | `8000` | OpenAI-compatible LLM gateway; routes tier `simple` → local Ollama, `standard` → Claude Haiku, `complex` → Claude Sonnet. Healthcheck hits `/v1/taut/metrics`. Image built from sibling `../taut` checkout; rebuild with `docker compose build taut` to pick up Taut changes. |

App services (host processes, launched by `./scripts/dev.sh`):

| Entry point | Role |
| :--- | :--- |
| `newsagg-api` | FastAPI on `8050`: `/query`, `/brief/{chat_id}`, `/webhook/telegram`, `/health` |
| `newsagg-triage` | Kafka consumer: `raw-articles` → LLM triage → `verified-articles` |
| `newsagg-storage` | Kafka consumer: `verified-articles` → embed + upsert into ChromaDB |
| `newsagg-bot` | Telegram long-poll loop |
| `newsagg-scheduler` | 1-min tick: hourly brief delivery, daily 03:00 UTC Chroma retention pruning |

`dev.sh` also runs `docker compose up -d` and `alembic upgrade head` first,
and kills all five services on Ctrl-C.

---

## 2. Ingesting news

The producer is **not** a daemon — run it manually or on a cron:

```bash
newsagg-producer        # or: python -m newsagg.ingestion.producer
```

The running triage and storage consumers drain the new articles into
ChromaDB automatically. Feeds are configured in `RSS_FEEDS`
(`newsagg/config.py`).

Briefs only include articles from the last `BRIEF_LOOKBACK_HOURS` (default
24), so ingest at least daily if you want non-empty briefs.

---

## 3. Backfill after a metadata-shape change

If Chroma entries predate the current metadata shape (per-topic booleans,
real importance scores, explicit embeddings), they silently fail every
topic filter. Re-ingest from a clean slate:

```bash
python scripts/backfill_reingest.py   # deletes the news_archive collection
newsagg-producer                      # re-pull feeds once
# let the running triage/storage consumers drain the articles
```

Also required after adding a taxonomy topic.

---

## 4. Dead-letter queues

Triage or storage failures (after retries) land the original message plus
`{"error": ..., "stage": ...}` on `triage-dlq` / `storage-dlq`, and the
consumer commits and moves on — a poison message never blocks the partition.

Inspect DLQs in Redpanda Console ([http://localhost:8080](http://localhost:8080))
or via `rpk`:

```bash
docker exec redpanda rpk topic consume triage-dlq --num 10
```

Replay: fix the cause, then re-publish the embedded original payload to the
source topic (no automated replay tooling in v1).

---

## 5. Environment variables

From `.env` (see `.env.example`; parsing in `newsagg/config.py`):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `TELEGRAM_BOT_TOKEN` | — (required) | The one product bot, from @BotFather |
| `ANTHROPIC_API_KEY` | — (required) | Used by Taut routing and the gateway's direct-Anthropic fallback |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5432/news_aggregator` | |
| `REDPANDA_BROKER` | `localhost:9092` | |
| `CHROMA_SERVER_HOST` / `CHROMA_SERVER_PORT` | `localhost` / `8002` | |
| `CHROMA_RETENTION_DAYS` | `7` | Articles pruned after this age |
| `TAUT_URL` | `http://localhost:8000/v1` | LLM gateway target |
| `TELEGRAM_POLL_TIMEOUT` | `50` | Long-poll timeout seconds |
| `BRIEF_LOOKBACK_HOURS` | `24` | Article window per topic module |
| `TOPIC_MODULE_MAX_ARTICLES` | `5` | Articles per topic module |
| `RSS_MAX_ITEMS_PER_FEED` | `15` | Default per-feed item cap; overridable per-feed via `max_items` in `RSS_FEEDS` |
| `TOPIC_PROMOTE_THRESHOLD` | `5` | Sightings before a discovered topic candidate goes active |
| `TOPIC_CACHE_TTL_SECONDS` | `60` | In-process cache TTL for the active-topic set (`newsagg.core.taxonomy`) |

---

## 6. Troubleshooting

**User gets no brief at their hour** — check in order: user row has the
right `delivery_hour_utc` and `delivery_cadence` (`/schedule` sets UTC
hours); user has ≥ 1 interest; a `briefs` row for today already exists
(delivery is idempotent per user per date — an earlier attempt, even a
"quiet day" notice, blocks re-send); articles exist in Chroma for their
topics within the lookback window (run the producer); scheduler logs.

**Empty or "quiet day" briefs** — no articles matched the user's topic
booleans in the window. Usually: producer not run recently, or entries
predate the metadata shape (→ §3 backfill).

**LLM failures** — the gateway retries each tier route then falls back to
direct Anthropic before raising. Taut down entirely: check
`docker logs taut` (healthcheck: `curl localhost:8000/v1/taut/metrics`).
Tier `simple` failing: local Ollama not running or `llama3.1` not pulled.

Taut's semantic cache (10-minute TTL, similarity 0.95) is always on in the proxy and has no disable switch. newsagg isolates triage calls from it by using the article URL as the cache namespace; chat calls are scoped per `chat_id`. If a stale answer is suspected, clear the affected namespace with `curl -X DELETE localhost:8000/v1/taut/cache/<namespace>` (article URL for triage entries, `chat_id` for chat entries), or restart the taut container to drop everything (memory backend).

**Bot unresponsive** — long-poll loop logs per-update exceptions but never
dies; check `newsagg-bot` output. Only one `getUpdates` consumer may run
per token — a second instance (or a set webhook) steals updates.

**Articles vanish from triage** — they didn't: check `triage-dlq` (§4) and
triage logs. Irrelevant-classified articles are dropped by design.

**Live smoke test** (the definition-of-done check): fresh Telegram chat →
`/start` → pick topics → `/schedule` → pick the next hour → run
`newsagg-producer` → at the hour, an HTML brief with real articles arrives.
No operator edits to `.env` or the DB at any point.
