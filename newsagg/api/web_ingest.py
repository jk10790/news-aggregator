"""Best-effort ingestion of web-search fallback results into ChromaDB.

Fired as a background task from query_engine.web_search_node — never
blocks the user-facing answer. Tavily already fetches+cleans the full
page server-side (include_raw_content=True), so this just classifies that
text through the same triage LLM call used for RSS articles and stores it
via the existing storage/vector_store pipeline, so it becomes retrievable
on the next similar query. Same 7-day published_int TTL as everything
else in news_archive (storage/cleanup.py prunes it identically — no
separate expiry mechanism needed).
"""
import asyncio
import datetime
import logging
from urllib.parse import urlparse

from newsagg.core.models import ArticleRaw, ArticleVerified
from newsagg.ingestion.triage import triage_article
from newsagg.storage.vector_store import store_article

logger = logging.getLogger(__name__)

MAX_BODY_CHARS = 6000
MIN_BODY_CHARS = 200


async def ingest_web_result(title: str, url: str, raw_content: str) -> None:
    """Triages `raw_content` (Tavily's full-page text for `url`) and stores
    it. Any failure (triage, store) is swallowed — this is a best-effort
    cache warm, never allowed to affect the request that triggered it."""
    body = (raw_content or "").strip()[:MAX_BODY_CHARS]
    if len(body) < MIN_BODY_CHARS:
        logger.info("Web ingest skipped (too little raw_content): %s", url)
        return

    try:
        raw = ArticleRaw(
            title=title or url,
            summary=body,
            link=url,
            source=urlparse(url).netloc or "web",
            published=datetime.date.today().isoformat(),
        )
        result = await triage_article(raw)
        if not result.relevant:
            logger.info("Web ingest: triage rejected '%s'", raw.title)
            return

        verified = ArticleVerified(
            **raw.model_dump(),
            triage_reason=result.reasoning,
            topics=result.topics,
            entities=result.entities,
            importance_score=result.importance_score,
            key_insights=result.key_insights,
        )
        # store_article does blocking I/O (embeddings + Chroma HTTP calls).
        await asyncio.to_thread(store_article, verified)
        logger.info("Web ingest: stored '%s' (%s)", raw.title, url)
    except Exception as e:
        logger.warning("Web ingest failed for %s: %s", url, e)


async def ingest_web_results(results: list[dict]) -> None:
    """Sequentially ingests each Tavily search result. Called via
    asyncio.create_task — errors in one result never affect another
    (each is independently caught in ingest_web_result), and this whole
    coroutine's failures never surface to the caller since it's fired
    without being awaited."""
    for r in results:
        url = r.get("url", "")
        if not url:
            continue
        await ingest_web_result(r.get("title", ""), url, r.get("raw_content", ""))
