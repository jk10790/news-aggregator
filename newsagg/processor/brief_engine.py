"""Topic-centric brief engine (ADR-5 — replaces processor/daily_brief.py).

One "topic module" per active topic per day, cached in Postgres
(TopicModule); per-user briefs are template-stitched from modules with
zero per-user LLM calls (ADR-7 — Brief rows, not JSON files).
"""
import datetime
import html
import json
import logging
import os

from pydantic import BaseModel, Field

from newsagg import config
from newsagg.core import regions as regions_module
from newsagg.core import taxonomy
from newsagg.core.llm import complete
from newsagg.db.database import SessionLocal
from newsagg.db.schema import Brief, TopicModule, User

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Contracts
# ---------------------------------------------------------------------------


class ModuleItem(BaseModel):
    title: str
    url: str
    summary_line: str


class TopicModuleContent(BaseModel):
    topic: str
    headline: str
    items: list[ModuleItem] = Field(min_length=1, max_length=5)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

IMPLICIT_HALF_LIFE_DAYS = 14.0
IMPLICIT_MIN_SCORE = 0.2
QUIET_DAY_MESSAGE = (
    "It's a quiet day across your topics — nothing cleared the bar for "
    "today's brief. We'll be back next time something worth reading shows up."
)

# Telegram hard-caps sendMessage at 4096 UTF-16 code units. Sections are
# packed into as few messages as possible without splitting a section across
# two messages (that would break its <blockquote>), so this needs headroom
# below the real cap for the closing tags/greeting/join overhead — not the
# exact limit.
BRIEF_MESSAGE_CHAR_LIMIT = 3500

_PROMPT_PATH = os.path.join(os.path.dirname(__file__), "prompts", "topic_module_prompt.txt")
try:
    with open(_PROMPT_PATH, "r") as _f:
        TOPIC_MODULE_SYSTEM_PROMPT = _f.read()
except FileNotFoundError:
    logger.error("topic_module_prompt.txt not found at %s", _PROMPT_PATH)
    TOPIC_MODULE_SYSTEM_PROMPT = ""


# ---------------------------------------------------------------------------
# Interest decay (ADR-13)
# ---------------------------------------------------------------------------


def _as_utc(value: datetime.datetime) -> datetime.datetime:
    """Normalizes a datetime to tz-aware UTC. Sqlite/in-memory test fixtures
    frequently hand back naive datetimes even though the Postgres schema
    declares DateTime(timezone=True), so both sides of any comparison in
    this module get normalized through here rather than assuming either
    shape.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc)


def _decayed_implicit_score(engagement_score: float, days_since: float) -> float:
    """Exponential decay with a 14-day half-life: at exactly one half-life
    (14 days) the score is halved; at two half-lives (28 days) it's a
    quarter, etc.
    """
    return engagement_score * (0.5 ** (days_since / IMPLICIT_HALF_LIFE_DAYS))


def _active_slugs(user, now: datetime.datetime, kind: str) -> list[str]:
    """Slugs of the given kind ('category' | 'region') this user's brief
    should draw on right now.

    Explicit interests (source == "explicit") are ALWAYS included, no
    matter how stale (ADR-13) — the user opted in directly.

    Implicit interests (source == "implicit", inferred by the Observer)
    decay per `_decayed_implicit_score` and are only included while the
    decayed score is >= 0.2. Only category interests are ever implicit in
    practice (Observer doesn't infer regions), but the decay rule applies
    uniformly regardless.
    """
    now_utc = _as_utc(now)
    slugs: list[str] = []
    seen: set[str] = set()

    for interest in user.interests:
        if interest.kind != kind:
            continue
        if interest.source == "explicit":
            include = True
        else:
            last = _as_utc(interest.last_interacted_at)
            days_since = (now_utc - last).total_seconds() / 86400.0
            decayed = _decayed_implicit_score(interest.engagement_score, days_since)
            include = decayed >= IMPLICIT_MIN_SCORE

        if include and interest.topic not in seen:
            seen.add(interest.topic)
            slugs.append(interest.topic)

    return slugs


def active_interests(user, now: datetime.datetime) -> list[tuple[str, str]]:
    """(category, region) pairs this user's brief should build modules for
    — the cross product of their active category and region picks. A user
    with no region picks gets "global" (unscoped) for every category,
    matching pre-region-axis behavior."""
    categories = _active_slugs(user, now, "category")
    region_slugs = _active_slugs(user, now, "region") or ["global"]
    return [(category, region) for category in categories for region in region_slugs]


# ---------------------------------------------------------------------------
# Chroma boundary — storage.vector_store owns the collection accessor and
# the taxonomy-boolean where-clause builder (ADR-4/ADR-8); this module only
# composes them with the brief-window date filter. Unit tests mock
# `_get_collection` directly, so the real vector_store is never touched.
# ---------------------------------------------------------------------------


def _get_collection():
    from newsagg.storage import vector_store

    return vector_store.get_or_create_collection()


def _topic_where(slug: str, region: str, cutoff_int: int) -> dict:
    from newsagg.storage import vector_store

    date_clause = {"published_int": {"$gte": cutoff_int}}
    clauses = [date_clause]
    region_clause = vector_store.region_filter(region)
    if region_clause:
        clauses.append(region_clause)

    if slug == "top":
        return {"$and": [{"type": {"$eq": "parent"}}, {"importance_score": {"$gte": 8}}, *clauses]}

    # topic_filter([slug]) already returns {"$and": [{"type": ...}, <topic
    # clause>]} — splice the extra clauses into that same $and list rather
    # than nesting another $and inside it.
    topic_clause = vector_store.topic_filter([slug])
    return {"$and": topic_clause["$and"] + clauses}


def fetch_topic_articles(slug: str, region: str, now: datetime.datetime) -> list[dict]:
    """Fetches candidate articles for one (topic, region) module via Chroma
    get() (metadata filter, not a similarity query) restricted to the last
    BRIEF_LOOKBACK_HOURS, sorted by importance_score descending and capped
    at TOPIC_MODULE_MAX_ARTICLES. region="global" is unscoped (draws from
    every region).
    """
    now_utc = _as_utc(now)
    cutoff = now_utc - datetime.timedelta(hours=config.BRIEF_LOOKBACK_HOURS)
    cutoff_int = int(cutoff.strftime("%Y%m%d"))

    where = _topic_where(slug, region, cutoff_int)
    collection = _get_collection()
    result = collection.get(where=where, include=["metadatas", "documents"])

    metadatas = result.get("metadatas") or []
    documents = result.get("documents") or []

    articles: list[dict] = []
    for i, meta in enumerate(metadatas):
        if not meta:
            continue
        doc_text = documents[i] if i < len(documents) else ""
        articles.append({
            "title": meta.get("title", ""),
            "url": meta.get("url", ""),
            "summary": meta.get("summary", doc_text),
            "importance_score": meta.get("importance_score", 0),
        })

    articles.sort(key=lambda a: a["importance_score"], reverse=True)
    return articles[: config.TOPIC_MODULE_MAX_ARTICLES]


# ---------------------------------------------------------------------------
# Topic module build (one LLM call per topic per day, cached)
# ---------------------------------------------------------------------------


def _build_user_prompt(topic_label: str, articles: list[dict]) -> str:
    lines = [
        f"Topic: {topic_label}",
        "",
        "Articles (use ONLY these; copy title and url verbatim):",
    ]
    for a in articles:
        lines.append(json.dumps({
            "title": a["title"],
            "url": a["url"],
            "summary": a.get("summary", ""),
        }))
    return "\n".join(lines)


async def build_topic_module(slug: str, region: str, date) -> TopicModuleContent | None:
    """Idempotent: a TopicModule row already existing for (slug, region,
    date) is returned as-is with zero LLM calls. Otherwise fetches
    candidate articles; if none, returns None (and nothing is persisted, so
    a later call can retry once articles show up). Otherwise makes exactly
    ONE core.llm.complete() call and persists the result.
    """
    db = SessionLocal()
    try:
        existing = (
            db.query(TopicModule)
            .filter(TopicModule.topic == slug, TopicModule.region == region, TopicModule.module_date == date)
            .first()
        )
        if existing is not None:
            return TopicModuleContent.model_validate(existing.content)

        # `date` is a calendar date; anchor the lookback window at the end
        # of that day so fetch_topic_articles' rolling BRIEF_LOOKBACK_HOURS
        # window covers the module's full day.
        now = datetime.datetime.combine(date, datetime.time.max, tzinfo=datetime.timezone.utc)
        articles = fetch_topic_articles(slug, region, now)
        if not articles:
            return None

        topic_meta = taxonomy.by_slug().get(slug)
        topic_label = topic_meta.label if topic_meta else slug
        if region != "global":
            region_meta = regions_module.by_slug().get(region)
            topic_label = f"{topic_label} — {region_meta.label if region_meta else region}"
        user_prompt = _build_user_prompt(topic_label, articles)

        content: TopicModuleContent = await complete(
            tier="standard",
            system=TOPIC_MODULE_SYSTEM_PROMPT,
            user=user_prompt,
            response_model=TopicModuleContent,
        )

        db.add(TopicModule(topic=slug, region=region, module_date=date, content=content.model_dump()))
        db.commit()
        return content
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Per-user assembly (zero LLM calls)
# ---------------------------------------------------------------------------


def _render_module_html(slug: str, region: str, content: TopicModuleContent) -> str:
    topic_meta = taxonomy.by_slug().get(slug)
    label = topic_meta.label if topic_meta else slug
    emoji = f"{topic_meta.emoji} " if topic_meta else ""

    if region != "global":
        region_meta = regions_module.by_slug().get(region)
        region_label = region_meta.label if region_meta else region
        region_emoji = f"{region_meta.emoji} " if region_meta else ""
        label = f"{label} — {region_emoji}{region_label}"

    items_html = []
    for item in content.items:
        items_html.append(
            f'• <a href="{html.escape(item.url)}">{html.escape(item.title)}</a> '
            f"— {html.escape(item.summary_line)}"
        )
    # <blockquote> gives each module a distinct visual card (Telegram renders
    # it with a quote bar + tinted background) instead of everything bleeding
    # together as one wall of text.
    body = "\n".join([html.escape(content.headline), "", *items_html])
    return f"{emoji}<b>{html.escape(label)}</b>\n<blockquote>{body}</blockquote>"


def _chunk_messages(greeting: str, sections: list[str]) -> list[str]:
    """Greedily packs section blocks into as few messages as possible,
    never splitting a single section across two messages (that would break
    its <blockquote>), respecting BRIEF_MESSAGE_CHAR_LIMIT per message.

    The greeting only prefixes the first message. A single section that
    alone exceeds the limit is sent as its own (oversized) message rather
    than dropped or mangled — rare given TOPIC_MODULE_MAX_ARTICLES caps
    each module at 5 items, but safer than failing outright.
    """
    messages: list[str] = []
    current = greeting

    for section in sections:
        candidate = f"{current}\n\n{section}" if current else section
        if len(candidate) <= BRIEF_MESSAGE_CHAR_LIMIT or not current:
            current = candidate
        else:
            messages.append(current)
            current = section

    if current:
        messages.append(current)

    return messages


def assemble_brief(user, modules: dict, now: datetime.datetime | None = None) -> list[str]:
    """Stitches cached TopicModuleContent objects into one or more HTML
    messages (Telegram caps sendMessage at 4096 chars — see
    BRIEF_MESSAGE_CHAR_LIMIT), chunked at section boundaries so a
    <blockquote> is never split across messages. ZERO LLM calls — pure
    template assembly, html.escape()'d throughout. Always records a Brief
    row for today (idempotent), even on a quiet day where every module is
    None, so the scheduler's "already briefed today" check works whether or
    not the brief actually had content.

    `now` is optional and defaults to wall-clock UTC now; run_hour passes
    its own `now` through explicitly so the persisted brief_date always
    matches the hour being processed rather than wall-clock time (this
    matters for tests driving run_hour with a fixed `now`).

    `modules` keys are (topic_slug, region_slug) tuples — see
    active_interests / run_hour.
    """
    sections = []
    for (slug, region), content in modules.items():
        if content is None:
            continue
        sections.append(_render_module_html(slug, region, content))

    if sections:
        first_name = getattr(user, "first_name", None)
        greeting = f"Good morning, {html.escape(first_name)}!" if first_name else "Good morning!"
        messages = _chunk_messages(greeting, sections)
    else:
        messages = [QUIET_DAY_MESSAGE]

    _persist_brief(user, messages, now)
    return messages


def _persist_brief(user, messages: list[str], now: datetime.datetime | None = None) -> None:
    today = _as_utc(now).date() if now is not None else datetime.datetime.now(datetime.timezone.utc).date()
    db = SessionLocal()
    try:
        existing = (
            db.query(Brief)
            .filter(Brief.user_id == user.id, Brief.brief_date == today)
            .first()
        )
        if existing is None:
            db.add(Brief(user_id=user.id, brief_date=today, content={"messages": messages}))
            db.commit()
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Delivery
# ---------------------------------------------------------------------------


async def deliver(user, messages: list[str], now: datetime.datetime | None = None) -> bool:
    """Sends the assembled brief over Telegram (ADR-2/ADR-9 — the one
    product bot) as one or more sequential messages (see
    BRIEF_MESSAGE_CHAR_LIMIT/_chunk_messages — Telegram caps a single
    sendMessage at 4096 chars). Imports TelegramAPI lazily so this module
    stays importable before/without the bot package's real network
    dependencies. Only marks today's Brief row delivered_at if every
    message sends successfully — a partial send (first N messages landed,
    Nth+1 failed) is still reported as a failure so the gap is visible in
    logs, even though the user did receive something.

    `now` is optional (see assemble_brief) so run_hour can pin the
    delivered-brief lookup to the hour being processed instead of
    wall-clock time.
    """
    from newsagg.bot.telegram_api import TelegramAPI

    api = TelegramAPI(config.TELEGRAM_BOT_TOKEN)
    for i, message in enumerate(messages):
        try:
            await api.send_message(user.telegram_chat_id, message)
        except Exception as e:  # noqa: BLE001 — delivery boundary, must never raise
            logger.error(
                "Failed to deliver brief message %d/%d to user %s: %s",
                i + 1, len(messages), user.id, e,
            )
            return False

    _mark_delivered(user, now)
    return True


def _mark_delivered(user, now: datetime.datetime | None = None) -> None:
    today = _as_utc(now).date() if now is not None else datetime.datetime.now(datetime.timezone.utc).date()
    db = SessionLocal()
    try:
        brief = (
            db.query(Brief)
            .filter(Brief.user_id == user.id, Brief.brief_date == today)
            .first()
        )
        if brief is not None:
            brief.delivered_at = datetime.datetime.now(datetime.timezone.utc)
            db.commit()
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Scheduler entry point
# ---------------------------------------------------------------------------


def _is_due(user, now: datetime.datetime) -> bool:
    if user.delivery_cadence == "paused":
        return False
    if user.delivery_hour_utc != now.hour:
        return False
    if user.delivery_cadence == "weekly":
        return now.weekday() == 0  # Monday
    return user.delivery_cadence == "daily"


async def run_hour(now: datetime.datetime) -> None:
    """Runs once per scheduler tick where now.minute == 0. Finds users due
    this hour (daily every day, weekly only Monday), skips paused users and
    anyone already holding a Brief row for today (idempotent against
    scheduler restarts/re-ticks), unions their active-interest topic slugs,
    builds each topic module at most once, then assembles + delivers per
    user.
    """
    db = SessionLocal()
    try:
        today = now.date()
        all_users = db.query(User).filter(User.delivery_hour_utc == now.hour).all()

        due_users = []
        for user in all_users:
            if not _is_due(user, now):
                continue
            already = (
                db.query(Brief)
                .filter(Brief.user_id == user.id, Brief.brief_date == today)
                .first()
            )
            if already is not None:
                continue
            due_users.append(user)

        if not due_users:
            logger.info("run_hour(%02d:00 UTC): no users due.", now.hour)
            return

        logger.info("run_hour(%02d:00 UTC): %d user(s) due.", now.hour, len(due_users))

        user_pairs: dict[int, list[tuple[str, str]]] = {}
        all_pairs: set[tuple[str, str]] = set()
        for user in due_users:
            pairs = active_interests(user, now)
            user_pairs[user.id] = pairs
            all_pairs.update(pairs)

        modules: dict[tuple[str, str], TopicModuleContent | None] = {}
        for slug, region in all_pairs:
            try:
                modules[(slug, region)] = await build_topic_module(slug, region, today)
            except Exception as e:  # noqa: BLE001 — one bad module must not sink the run
                logger.error("build_topic_module failed for (%s, %s): %s", slug, region, e)
                modules[(slug, region)] = None

        for user in due_users:
            user_modules = {pair: modules.get(pair) for pair in user_pairs[user.id]}
            messages = assemble_brief(user, user_modules, now=now)
            await deliver(user, messages, now=now)
    finally:
        db.close()
