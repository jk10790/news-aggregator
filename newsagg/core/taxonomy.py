"""Dynamic topic registry (ADR-4 revised).

Topics are no longer a hardcoded list. `newsagg.db.schema.Topic` is the
source of truth: triage seeds a 'candidate' row for whatever label it sees,
bumping article_count on repeat sightings; a candidate flips to 'active'
once article_count crosses config.TOPIC_PROMOTE_THRESHOLD (pure cumulative
count, no time window). Only 'active' topics are classifiable-eligible, get
a Chroma boolean, and show up in the /topics picker — candidates are
tracked but otherwise invisible.

"top" is the one exception: a pseudo-topic (importance_score >= 8, any
category) that was never a discovered subject, so it stays a hardcoded
constant rather than a DB row.

This module caches the active-topic set in-process (config.TOPIC_CACHE_TTL_
SECONDS) since triage/bot/scheduler are long-running processes and hitting
Postgres per-article or per-callback would be wasteful. Call sites must use
the accessor functions below (active_topics(), slugs(), by_slug(), ...) —
never a module-level constant — so the cache actually takes effect.
"""
import datetime
import logging
import re
import time
from dataclasses import dataclass

from newsagg import config

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Topic:
    slug: str      # stable id: used in DB, Chroma metadata key suffix, callback data
    label: str     # shown to users
    emoji: str


TOP = Topic("top", "Top News", "\U0001f30d")  # importance >= 8, any category — not a DB row

# Telegram callback_data is capped at 64 bytes ("t:<slug>" + surrounding
# protocol bytes) — keep generated slugs well under that.
MAX_SLUG_LEN = 24

_cache: list[Topic] | None = None
_cache_at: float = 0.0


def _slugify(label: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", label.strip().lower()).strip("_")
    return slug[:MAX_SLUG_LEN].strip("_")


def _load_active() -> list[Topic]:
    from newsagg.db.database import SessionLocal
    from newsagg.db.schema import Topic as TopicRow

    db = SessionLocal()
    try:
        rows = (
            db.query(TopicRow)
            .filter(TopicRow.status == "active")
            .order_by(TopicRow.slug)
            .all()
        )
        return [Topic(r.slug, r.label, r.emoji) for r in rows]
    finally:
        db.close()


def _get_active(force: bool = False) -> list[Topic]:
    global _cache, _cache_at
    now = time.monotonic()
    if force or _cache is None or (now - _cache_at) > config.TOPIC_CACHE_TTL_SECONDS:
        _cache = _load_active()
        _cache_at = now
    return _cache


def refresh() -> None:
    """Forces an immediate reload of the active-topic cache."""
    _get_active(force=True)


def classifiable() -> list[Topic]:
    """Active, discovered topics — excludes the "top" pseudo-topic. This is
    what triage may classify into and what gets a Chroma boolean."""
    return list(_get_active())


def active_topics() -> list[Topic]:
    """Everything the /topics picker and briefs should offer, "top" included."""
    return classifiable() + [TOP]


def slugs() -> set[str]:
    return {t.slug for t in active_topics()}


def by_slug() -> dict[str, Topic]:
    return {t.slug: t for t in active_topics()}


def chroma_key(slug: str) -> str:
    return f"topic_{slug}"


def record_sighting(raw_label: str) -> str | None:
    """Called once per (article, topic-label) triage emits. Upserts the
    registry row for the normalized slug, bumping article_count and
    last_seen_at, and promotes candidate -> active once the count crosses
    config.TOPIC_PROMOTE_THRESHOLD. Returns the slug, or None if the label
    doesn't normalize to anything usable.
    """
    slug = _slugify(str(raw_label))
    if not slug or slug == TOP.slug:
        return None

    from newsagg.db.database import SessionLocal
    from newsagg.db.schema import Topic as TopicRow

    db = SessionLocal()
    try:
        row = db.query(TopicRow).filter(TopicRow.slug == slug).first()
        now = datetime.datetime.now(datetime.timezone.utc)
        promoted = False
        if row is None:
            row = TopicRow(
                slug=slug,
                label=str(raw_label).strip()[:80] or slug,
                status="candidate",
                article_count=1,
                first_seen_at=now,
                last_seen_at=now,
            )
            db.add(row)
        else:
            row.article_count += 1
            row.last_seen_at = now
            if row.status == "candidate" and row.article_count >= config.TOPIC_PROMOTE_THRESHOLD:
                row.status = "active"
                promoted = True
        db.commit()
        if promoted:
            logger.info("Topic '%s' promoted to active (%d sightings).", slug, row.article_count)
            refresh()
        return slug
    finally:
        db.close()
