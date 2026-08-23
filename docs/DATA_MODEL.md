# Data Model

Every persisted or wire-level data shape in the system: Postgres tables,
Kafka topics and message contracts, ChromaDB metadata, the topic taxonomy,
and the Telegram callback protocol.

---

## 1. Topic taxonomy (`newsagg/core/taxonomy.py`) — dynamic, DB-backed

ADR-4 (revised): the taxonomy is **not** a hardcoded list. `newsagg.db.schema.Topic`
is the source of truth — triage seeds a `candidate` row for any topic label
it emits that isn't already an active slug, bumping `article_count` on
repeat sightings. A candidate flips to `active` once `article_count` crosses
`config.TOPIC_PROMOTE_THRESHOLD` (default 5, pure cumulative count — no time
window). Only `active` topics are classifiable-eligible, get a Chroma
boolean, and show up in the `/topics` picker; candidates are tracked but
otherwise invisible.

Seeded active on top of discovery, after consolidating the original 10 into
6 (cloud/distsys/databases/programming merged into `engineering`, `startups`
merged into `business` — see PR #3):

| Slug | Label | Notes |
| :--- | :--- | :--- |
| `ai` | AI & ML | |
| `engineering` | Engineering & Infra | Cloud/infra, distributed systems, databases, programming/dev tools |
| `security` | Security | |
| `business` | Business & Markets | Includes startups/VC/funding |
| `science` | Science | |
| `sports` | Sports | |
| `top` | Top News | Pseudo-topic: any article with `importance_score >= 8`. Never assigned by triage; resolved at brief-build time. Still hardcoded (`taxonomy.TOP`) — not a DB row, since it's an importance threshold, not a discovered subject. |

Accessors (`newsagg.core.taxonomy`) — call sites must use these, never a
module-level constant, so the in-process cache (TTL
`config.TOPIC_CACHE_TTL_SECONDS`, default 60s) actually takes effect:

- `active_topics()` — everything the picker/briefs should offer, `top` included.
- `classifiable()` — active, discovered topics only (excludes `top`); what triage may assign and what gets a Chroma boolean.
- `slugs()` / `by_slug()` — lookup helpers over `active_topics()`.
- `record_sighting(label)` — called by triage for any label it can't map to a known slug; normalizes to a slug, upserts the registry row, promotes if threshold crossed.

Slugs appear verbatim in: triage LLM output, `interests.topic` (where
`interests.kind == "category"`), `topic_modules.topic`, Chroma metadata keys
(`topic_<slug>`), and Telegram callback data (`t:<slug>`). `chroma_key(slug)`
builds the metadata key.

### Region axis (`newsagg/core/regions.py`) — orthogonal, feed-level

A second, independent axis alongside category: WHERE a feed's news is
about, vs. category's WHAT. Unlike topics, regions are **not**
LLM-discovered — set at the RSS feed level (`config.RSS_FEEDS[...]["region"]`)
since the publisher already tells you the region for free, more reliably
than per-article text inference would. No DB registry, no promotion, no
cache — `all_regions()` just reads the distinct region values off
`config.RSS_FEEDS` (an in-memory constant) on every call.

| Slug | Label | Notes |
| :--- | :--- | :--- |
| `india` | India | General/national India feeds, plus every Indian state except Telangana/AP |
| `india_telangana_ap` | India - TG/AP | Telangana + Andhra Pradesh, combined — the only states with dedicated English-language regional press (Telangana Today, Hans India, Deccan Chronicle, The Hindu state editions) |
| `us` | US | |
| `global` | Global | Default for feeds with no strong regional identity (tech, AI, business, science, etc.) |

`Interest.kind == "region"` rows use these slugs. A user's brief draws on
the cross-product of their active category picks × active region picks
(`brief_engine.active_interests`); no region picks defaults to `["global"]`
(unscoped) for every category, matching pre-region-axis behavior.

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
    region: str             # default "global" — set from config.RSS_FEEDS[source]["region"] by the producer

class ArticleVerified(ArticleRaw):
    triage_reason: str
    topics: list[str]          # taxonomy slugs — unrecognized labels are registered
                                # as discovery candidates (taxonomy.record_sighting),
                                # not dropped; see §1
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

### `topics`

The dynamic taxonomy registry (ADR-4 revised — see §1). No FK from
anywhere; `interests.topic` / `topic_modules.topic` reference `slug` by
convention, enforced in code, not a DB constraint.

| Column | Type | Notes |
| :--- | :--- | :--- |
| `slug` | str PK | |
| `label` | str | Display label |
| `emoji` | str | |
| `status` | str, default `candidate` | `candidate` \| `active` |
| `article_count` | int, default 0 | Cumulative sightings; promotes to `active` at `config.TOPIC_PROMOTE_THRESHOLD` |
| `first_seen_at` / `last_seen_at` | tz timestamp | |

### `interests`

| Column | Type | Notes |
| :--- | :--- | :--- |
| `user_id` | FK users | |
| `kind` | str, default `category` | `category` (taxonomy slug) \| `region` (region slug) — the two orthogonal axes, §1 |
| `topic` | str | Taxonomy or region slug depending on `kind` (enforced in code) |
| `source` | str, default `explicit` | `explicit` (user tapped) \| `implicit` (Observer-inferred; only ever `kind == "category"` in practice — the Observer doesn't infer regions) |
| `engagement_score` | float, default 1.0 | Implicit only: decays `0.5 ** (days_since / 14)`, dropped below 0.2. Explicit never decays (ADR-13). |
| `last_interacted_at` | tz timestamp | |

Unique on (`user_id`, `kind`, `topic`).

### `topic_modules`

Daily per-(topic, region) brief content cache — the heart of O(topics ×
regions) brief cost (ADR-5). Unique on (`topic`, `region`, `module_date`);
`region` defaults to `"global"` (unscoped). `content` is a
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
this uniqueness is what makes scheduler re-runs idempotent. `content` is
`{"messages": [html_str, ...]}` — one or more pre-chunked HTML strings (see
§5), since a single assembled brief can exceed Telegram's 4096-char
`sendMessage` cap; `brief_engine.BRIEF_MESSAGE_CHAR_LIMIT` controls the
chunking. `content.get("html")` (a single string) is read as a fallback for
Brief rows persisted before chunking existed. `delivered_at` is set only
after **every** chunk's Telegram `sendMessage` succeeds — a partial send
(some chunks landed, one failed) is still treated as a delivery failure.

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
    "topics": "ai,engineering",          # display only — never filtered on
    "region": "india_telangana_ap",      # from ArticleVerified.region — filtered via region_filter()
    "topic_ai": True, "topic_engineering": False, ...   # one boolean per CURRENTLY ACTIVE classifiable slug (ADR-4 revised, §1) — set dynamically at store time, not a fixed set
}
```

Children inherit `published_int`, `region`, and the topic booleans.
Filtering is always via the booleans/`region` field —
`topic_filter(slugs)` builds the `$and`/`$or` topic where-clause,
`region_filter(region)` builds the region clause (`None` for
`"global"`/unscoped); the string `topics` field is never queried. Semantic
dedup at store time queries by embedding with threshold 0.15.

Retention: entries older than `CHROMA_RETENTION_DAYS` (default 7) are pruned
daily at 03:00 UTC by the scheduler.

---

## 5. Telegram callback-data protocol (`newsagg/bot/handlers.py`)

Inline-keyboard callback data (Telegram caps it at 64 bytes — slugs keep it
tiny):

| callback_data | Meaning |
| :--- | :--- |
| `t:<slug>` | Toggle a category interest `<slug>` (explicit, score 1.0) — `newsagg.core.taxonomy` |
| `r:<slug>` | Toggle a region interest `<slug>` (explicit, score 1.0) — `newsagg.core.regions` |
| `t:done` | Close the picker; requires ≥ 1 **category** interest (regions are optional — no region picks means "global"/unscoped for every category) |
| `c:daily` / `c:weekly` / `c:paused` | Set delivery cadence |
| `h:<0-23>` | Set delivery hour, in the user's own timezone (`newsagg.core.timeutil` derives `delivery_hour_utc`) |
| `z:<index>` | Set timezone (index into `handlers.TIMEZONES`) |

The `/topics` picker (`interest_keyboard`) renders two sections — Categories
then Regions — each independently toggleable, plus a trailing Done row.

All outgoing messages use `parse_mode="HTML"` with `html.escape()` on every
dynamic string; allowed tags are `<b>`, `<i>`, `<a href>` (ADR-9).
