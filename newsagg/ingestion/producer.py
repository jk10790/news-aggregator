import asyncio
import json
import logging
import html
import re
import feedparser
from bs4 import BeautifulSoup

from aiokafka import AIOKafkaProducer
from newsagg.config import RSS_FEEDS, RSS_MAX_ITEMS_PER_FEED, REDPANDA_BROKER, TOPIC_RAW_ARTICLES
from newsagg.core.models import ArticleRaw

# Setup logging to print nicely in the console
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Boilerplate scrubber (Phase 4): drop sentences that are newsletter/marketing
# noise rather than actual article content.
BOILERPLATE_PATTERN = re.compile(
    r"(?i)(subscribe|sign up|newsletter|click here|read more|share (this|on)|follow us)"
)

# feedparser's default request carries no/generic User-Agent, which a chunk
# of publishers (seen: Deccan Chronicle, Hans India, BleepingComputer) bot-
# block with a 403 — that comes back as a normal 200-ish parse with 0
# entries, not an exception, so it silently looked like "no content" rather
# than "blocked". A real browser UA clears all of them.
FEED_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    )
}

async def fetch_and_parse_feed(
    feed_name: str, feed_url: str, region: str = "global", max_items: int | None = None
) -> list:
    """
    Asynchronously fetches and parses a single RSS feed.
    Uses asyncio.to_thread because feedparser is a synchronous blocking library.
    max_items overrides config.RSS_MAX_ITEMS_PER_FEED for this one feed —
    low-frequency/high-value regional sources (e.g. Telangana & AP) need a
    higher per-feed cap than the global default to get enough volume per
    category, without raising the cap for every high-volume feed too.
    """
    max_items = max_items if max_items is not None else RSS_MAX_ITEMS_PER_FEED
    logger.info(f"Fetching feed '{feed_name}' from {feed_url}...")
    try:
        # feedparser.parse performs blocking HTTP request; we run it in a separate thread
        # to prevent blocking the main asyncio event loop.
        parsed = await asyncio.to_thread(
            feedparser.parse, feed_url, request_headers=FEED_REQUEST_HEADERS
        )

        if not parsed.entries:
            status = parsed.get("status")
            logger.warning(
                f"Feed '{feed_name}' returned 0 entries (HTTP status={status}, "
                f"bozo={parsed.bozo}) — likely blocked or genuinely empty, not silent success."
            )

        articles = []
        for entry in parsed.entries[:max_items]:  # Most recent N per feed (config.RSS_MAX_ITEMS_PER_FEED, or a per-feed override)
            # Clean up the summary field (RSS summaries often contain HTML tags or raw entities)
            summary_raw = entry.get("summary", entry.get("description", ""))
            clean_summary = html.unescape(summary_raw)
            # Simple regex/replace to strip basic HTML tags if any exist
            clean_summary = BeautifulSoup(clean_summary, "html.parser").get_text(separator=" ").strip()

            # Split by basic sentence delimiters and drop boilerplate/marketing sentences
            sentences = [s.strip() for s in re.split(r'(?<=[.!?]) +', clean_summary) if s.strip()]
            clean_summary = " ".join(s for s in sentences if not BOILERPLATE_PATTERN.search(s))
            
            article = ArticleRaw(
                source=feed_name,
                title=entry.get("title", "No Title"),
                link=entry.get("link", ""),
                summary=clean_summary,
                published=entry.get("published", entry.get("updated", "Unknown Date")),
                author=entry.get("author", "Unknown Author"),
                region=region,
            )
            articles.append(article)
            
        logger.info(f"Successfully parsed {len(articles)} articles from '{feed_name}'.")
        return articles
    except Exception as e:
        logger.error(f"Error parsing feed '{feed_name}': {str(e)}")
        return []

async def _main():
    logger.info("Initializing Ingestion Producer...")
    
    # 1. Fetch all configured feeds concurrently
    tasks = [
        fetch_and_parse_feed(name, feed["url"], feed["region"], feed.get("max_items"))
        for name, feed in RSS_FEEDS.items()
    ]
    results = await asyncio.gather(*tasks)
    
    # Flatten the list of lists of articles
    all_articles = [article for sublist in results for article in sublist]
    logger.info(f"Total parsed articles across all feeds: {len(all_articles)}")
    
    if not all_articles:
        logger.warning("No articles fetched. Exiting.")
        return
    
    # 2. Connect to Redpanda
    logger.info(f"Connecting to Redpanda broker at {REDPANDA_BROKER}...")
    producer = AIOKafkaProducer(bootstrap_servers=REDPANDA_BROKER)
    await producer.start()
    
    try:
        # 3. Publish each article to the 'raw-articles' topic
        published_count = 0
        for article in all_articles:
            # Serialize the Pydantic model directly to JSON and encode to bytes
            serialized_article = article.model_dump_json().encode("utf-8")
            
            # Send message to Redpanda and wait for acknowledgment
            await producer.send_and_wait(TOPIC_RAW_ARTICLES, value=serialized_article)
            published_count += 1
            
        logger.info(f"Successfully published {published_count} raw articles to Redpanda topic '{TOPIC_RAW_ARTICLES}'.")
    except Exception as e:
        logger.error(f"Failed to publish events to Redpanda: {str(e)}")
    finally:
        # 4. Clean up connections
        await producer.stop()
        logger.info("Redpanda Producer connection closed cleanly.")

def main():
    """Entry point for the `newsagg-producer` console script."""
    asyncio.run(_main())


if __name__ == "__main__":
    # Run the async main loop
    main()
