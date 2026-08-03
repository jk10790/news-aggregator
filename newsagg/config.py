import os
from dotenv import load_dotenv

# Load environment variables from the root .env file
load_dotenv()

# =========================================================================
# 1. RSS Feeds Configuration
# =========================================================================
RSS_FEEDS = {
    # Tech News Aggregators & Publications
    "tech_meme": "https://www.techmeme.com/feed.xml",

    # Artificial Intelligence & Data Science
    "arxiv_feed": "https://rss.arxiv.org/rss/cs.AI",

    #Sports
    "espn_feed": "https://www.espn.com/espn/rss/news",

    # Startups & Venture Capital
    "yc_blog": "https://blog.ycombinator.com/feed/",

    # India
    "ndtv": "https://feeds.feedburner.com/ndtvnews-top-stories",
    "google_news_india": "https://news.google.com/rss?hl=en-IN&gl=IN&ceid=IN:en",
}

# =========================================================================
# 2. LLM gateway settings (ADR-3 — the actual client construction and all
#    retry/backoff/fallback logic live only in newsagg/core/llm.py)
# =========================================================================
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
TAUT_URL = os.getenv("TAUT_URL", "http://localhost:8000/v1")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.1")

# Web-search fallback (query_engine.web_search_node) — Tavily, not a DDG
# scrape: a real API with a free tier, built for LLM/RAG use (already-clean
# results, optional full-page raw_content so we don't have to fetch+parse
# pages ourselves).
TAVILY_API_KEY = os.getenv("TAVILY_API_KEY", "")

# =========================================================================
# 3. Infrastructure endpoints
# =========================================================================
REDPANDA_BROKER = os.getenv("REDPANDA_BROKER", "localhost:9092")
CHROMA_SERVER_HOST = os.getenv("CHROMA_SERVER_HOST", "localhost")
CHROMA_SERVER_PORT = os.getenv("CHROMA_SERVER_PORT", "8002")
CHROMA_RETENTION_DAYS = int(os.getenv("CHROMA_RETENTION_DAYS", "7"))
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/news_aggregator")
EMBEDDING_MODEL = "all-MiniLM-L6-v2"

# Kafka/Redpanda Topics we will use
TOPIC_RAW_ARTICLES = "raw-articles"
TOPIC_VERIFIED_ARTICLES = "verified-articles"

# =========================================================================
# 4. Telegram (ADR-1/ADR-2 — the ONE product bot; no per-user bot tokens,
#    Telegram is the only delivery channel in v1)
# =========================================================================
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_POLL_TIMEOUT = int(os.getenv("TELEGRAM_POLL_TIMEOUT", "50"))

# =========================================================================
# 5. Brief generation tuning (ADR-5 — topic-centric brief engine)
# =========================================================================
BRIEF_LOOKBACK_HOURS = int(os.getenv("BRIEF_LOOKBACK_HOURS", "24"))
TOPIC_MODULE_MAX_ARTICLES = int(os.getenv("TOPIC_MODULE_MAX_ARTICLES", "5"))
