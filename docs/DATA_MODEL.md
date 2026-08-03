# Data Model

Every persisted or wire-level data shape in the system: Postgres tables,
Kafka topics and message contracts, ChromaDB metadata, the topic taxonomy,
and the Telegram callback protocol.

---

## 1. Topic taxonomy (`newsagg/core/taxonomy.py`)

The single source of truth (ADR-4). Ten classifiable topics plus one
pseudo-topic:

| Slug | Label | Notes |
| :--- | :--- | :--- |
| `ai` | AI & ML | |
| `cloud` | Cloud & Infra | |
| `security` | Security | |
| `startups` | Startups & VC | |
| `programming` | Programming | |
| `distsys` | Distributed Systems | |
| `databases` | Databases | |
| `business` | Business & Markets | |
| `science` | Science | |
| `sports` | Sports | |
| `top` | Top News | Pseudo-topic: any article with `importance_score >= 8`. Never assigned by triage; resolved at brief-build time. |

Slugs appear verbatim in: triage LLM output, `interests.topic`,
`topic_modules.topic`, Chroma metadata keys (`topic_<slug>`), and Telegram
callback data (`t:<slug>`). `chroma_key(slug)` builds the metadata key.

---

## 2. Kafka topics and message contracts

Broker: Redpanda (`localhost:9092`). Contracts in `newsagg/core/models.py`.

| Topic | Producer | Consumer | Payload |
| :--- | :--- | :--- | :--- |
| `raw-articles` | `ingestion/producer.py` | `ingestion/triage.py` | `ArticleRaw` |
| `verified-articles` | `ingestion/triage.py` | `storage/consumer.py` | `ArticleVerified` |
| `triage-dlq` | triage consumer | (manual inspection) | original raw JSON + `{"error": ..., "stage": "triage"}` |
| `storage-dlq` | storage consumer | (manual inspection) | original JSON + error info |

```python
class ArticleRaw(BaseModel):
    source: str            # feed name, e.g. "tech_meme"
    title: str
    link: str              # absolute URL — also the identity for dedup (md5(url) Chroma id)
    summary: str
    published: str
    author: Optional[str]  # "Unknown" if absent

class ArticleVerified(ArticleRaw):
    triage_reason: str
    topics: list[str]          # taxonomy slugs only (validator drops unknowns)
    entities: list[str]
    importance_score: int      # 1-10, from triage LLM
    key_insights: list[str]
```

Both consumers use `enable_auto_commit=False` and commit offsets only after
a whole batch resolves — success or DLQ (ADR-11). Poison messages therefore
never block the partition and are never silently dropped.

---

## 3. Postgres schema (`newsagg/db/schema.py`)

Alembic-managed only — there is no `create_all` anywhere (ADR-7).

### `users`

| Column | Type | Notes |
| :--- | :--- | :--- |
| `id` | int PK | |
| `telegram_chat_id` | str, unique, not null | **Sole user identity in v1** |
| `first_name` | str, nullable | From Telegram, used in the brief greeting |
| `timezone` | str, default `UTC` | IANA name; stored but not yet used for conversion |
| `delivery_cadence` | str, default `daily` | `daily` \| `weekly` \| `paused` |
| `delivery_hour_utc` | int, default 7 | 0–23 |
| `created_at` | tz timestamp | |

### `interests`

| Column | Type | Notes |
| :--- | :--- | :--- |
| `user_id` | FK users | |
| `topic` | str | Taxonomy slug (enforced in code) |
| `source` | str, default `explicit` | `explicit` (user tapped) \| `implicit` (Observer-inferred) |
| `engagement_score` | float, default 1.0 | Implicit only: decays `0.5 ** (days_since / 14)`, dropped below 0.2. Explicit never decays (ADR-13). |
| `last_interacted_at` | tz timestamp | |

Unique on (`user_id`, `topic`).

### `topic_modules`

Daily per-topic brief content cache — the heart of O(topics) brief cost
(ADR-5). Unique on (`topic`, `module_date`); `content` is a
`TopicModuleContent` JSON:

```python
class ModuleItem(BaseModel):
    title: str; url: str; summary_line: str   # summary_line <= 25 words, plain text
class TopicModuleContent(BaseModel):
    topic: str; headline: str                  # headline <= 12 words
    items: list[ModuleItem]                    # 1-5 items
```

### `briefs`

One row per user per delivery date (unique on `user_id`, `brief_date`) —
this uniqueness is what makes scheduler re-runs idempotent. `content` holds
the assembled brief JSON; `delivered_at` is set only after Telegram
`sendMessage` succeeds.

---

## 4. ChromaDB metadata (`newsagg/storage/vector_store.py`)

Collection `news_archive`, ids `md5(url)` with `upsert`. Parent documents
and child chunks are both embedded explicitly with
`newsagg.core.embeddings.embed()` (`all-MiniLM-L6-v2`, 384-dim, normalized)
— never Chroma's default embedder (ADR-8).

Parent metadata shape:

```python
{
    "type": "parent",                    # children use "child"
    "title": ..., "url": ..., "source": ...,
    "published": ..., "published_int": ...,   # e.g. 20260718 — enables range filters
    "importance_score": ...,             # real triage value (1-10)
    "key_insights": "a | b | c",
    "topics": "ai,databases",            # display only — never filtered on
    "topic_ai": True, "topic_cloud": False, ...   # one boolean per classifiable slug (ADR-4)
}
```

Children inherit `published_int` and the topic booleans. Filtering is always
via the booleans — `topic_filter(slugs)` builds the `$and`/`$or` where-clause;
the string `topics` field is never queried. Semantic dedup at store time
queries by embedding with threshold 0.15.

Retention: entries older than `CHROMA_RETENTION_DAYS` (default 7) are pruned
daily at 03:00 UTC by the scheduler.

---

## 5. Telegram callback-data protocol (`newsagg/bot/handlers.py`)

Inline-keyboard callback data (Telegram caps it at 64 bytes — slugs keep it
tiny):

| callback_data | Meaning |
| :--- | :--- |
| `t:<slug>` | Toggle interest `<slug>` (explicit, score 1.0) |
| `t:done` | Close the picker; requires ≥ 1 interest |
| `c:daily` / `c:weekly` / `c:paused` | Set delivery cadence |
| `h:<0-23>` | Set delivery hour (UTC) |

All outgoing messages use `parse_mode="HTML"` with `html.escape()` on every
dynamic string; allowed tags are `<b>`, `<i>`, `<a href>` (ADR-9).
