import os
from dotenv import load_dotenv

# Load environment variables from the root .env file
load_dotenv()

# =========================================================================
# 1. RSS Feeds Configuration
# =========================================================================
# Each feed carries a "region" tag (india | us | global) — set at the source
# level, not inferred per-article by the LLM, since the publisher already
# tells you the region for free and more reliably than text-based geo
# guessing would. This is a distinct axis from triage's per-article topic
# classification (newsagg.core.taxonomy): a region groups WHERE a feed's
# news is about, a topic groups WHAT it's about. See newsagg.core.regions.
RSS_FEEDS = {
    # -- Global / general tech --------------------------------------------
    "tech_meme": {"url": "https://www.techmeme.com/feed.xml", "region": "global"},
    "arxiv_feed": {"url": "https://rss.arxiv.org/rss/cs.AI", "region": "global"},
    "yc_blog": {"url": "https://blog.ycombinator.com/feed/", "region": "global"},

    # -- AI / ML ------------------------------------------------------------
    "openai_news": {"url": "https://openai.com/news/rss.xml", "region": "global"},
    "marktechpost": {"url": "https://www.marktechpost.com/feed/", "region": "global"},
    "huggingface_blog": {"url": "https://huggingface.co/blog/feed.xml", "region": "global"},

    # -- Cloud & Infra --------------------------------------------------
    "aws_blog": {"url": "https://aws.amazon.com/blogs/aws/feed/", "region": "global"},
    "cloudonaut": {"url": "https://cloudonaut.io/feed/rss.xml", "region": "global"},
    "the_new_stack": {"url": "https://thenewstack.io/feed/", "region": "global"},

    # -- Security -----------------------------------------------------------
    "krebs_security": {"url": "https://krebsonsecurity.com/feed/", "region": "global"},
    "the_hacker_news": {"url": "https://feeds.feedburner.com/TheHackersNews", "region": "global"},
    "bleeping_computer": {"url": "https://www.bleepingcomputer.com/feed/", "region": "global"},

    # -- Startups & VC --------------------------------------------------
    "techcrunch": {"url": "https://techcrunch.com/feed/", "region": "global"},
    "techcrunch_venture": {"url": "https://techcrunch.com/category/venture/feed/", "region": "global"},

    # -- Programming ------------------------------------------------------
    "dev_to": {"url": "https://dev.to/feed", "region": "global"},
    "stackoverflow_blog": {"url": "https://stackoverflow.blog/feed/", "region": "global"},
    "hn_frontpage": {"url": "https://hnrss.org/frontpage", "region": "global"},

    # -- Distributed systems ----------------------------------------------
    "all_things_distributed": {"url": "https://www.allthingsdistributed.com/atom.xml", "region": "global"},
    "high_scalability": {"url": "https://highscalability.com/rss/", "region": "global"},

    # -- Business & Markets -------------------------------------------------
    "cnbc_top_news": {"url": "https://www.cnbc.com/id/10001147/device/rss/rss.html", "region": "global"},
    "bloomberg_markets": {"url": "https://feeds.bloomberg.com/markets/news.rss", "region": "global"},
    "financial_times": {"url": "https://www.ft.com/rss/home", "region": "global"},

    # -- Science ------------------------------------------------------------
    "science_daily": {"url": "https://www.sciencedaily.com/rss/all.xml", "region": "global"},
    "live_science": {"url": "https://www.livescience.com/feeds.xml", "region": "global"},

    # -- Sports ---------------------------------------------------------
    "espn_feed": {"url": "https://www.espn.com/espn/rss/news", "region": "us"},
    "cbs_sports": {"url": "https://www.cbssports.com/rss/headlines/", "region": "us"},
    "yahoo_sports": {"url": "https://sports.yahoo.com/rss/", "region": "us"},

    # -- India — national -----------------------------------------------
    "ndtv": {"url": "https://feeds.feedburner.com/ndtvnews-top-stories", "region": "india"},
    "google_news_india": {"url": "https://news.google.com/rss?hl=en-IN&gl=IN&ceid=IN:en", "region": "india"},
    "times_of_india": {"url": "https://timesofindia.indiatimes.com/rssfeedstopstories.cms", "region": "india"},
    "hindustan_times": {"url": "https://www.hindustantimes.com/feeds/rss/latest/rssfeed.xml", "region": "india"},
    "indian_express": {"url": "https://indianexpress.com/section/india/feed/", "region": "india"},
    "the_hindu_national": {"url": "https://www.thehindu.com/news/national/feeder/default.rss", "region": "india"},

    # -- India — Telangana + Andhra Pradesh, one combined region (the only
    #    states with genuinely dedicated English-language regional press;
    #    everything else stays pooled under the general "india" region
    #    rather than a full per-state split — see conversation history).
    #    max_items bumped above the global default: these are low-frequency,
    #    high-value sources for a stated goal, so 15/run under-samples them.
    "telangana_today": {"url": "https://telanganatoday.com/feed", "region": "india_telangana_ap", "max_items": 40},
    "hans_india_telangana": {"url": "https://www.thehansindia.com/rss/telangana", "region": "india_telangana_ap", "max_items": 40},
    "deccan_chronicle": {"url": "https://www.deccanchronicle.com/rss_feed/716", "region": "india_telangana_ap", "max_items": 40},
    "the_hindu_telangana": {"url": "https://www.thehindu.com/news/national/telangana/feeder/default.rss", "region": "india_telangana_ap", "max_items": 40},
    "hans_india_andhra_pradesh": {"url": "https://www.thehansindia.com/rss/andhra-pradesh", "region": "india_telangana_ap", "max_items": 40},
    "the_hindu_andhra_pradesh": {"url": "https://www.thehindu.com/news/national/andhra-pradesh/feeder/default.rss", "region": "india_telangana_ap", "max_items": 40},

    # -- India — other states (pooled under the general "india" region) --
    "the_hindu_tamil_nadu": {"url": "https://www.thehindu.com/news/national/tamil-nadu/feeder/default.rss", "region": "india"},
    "the_hindu_karnataka": {"url": "https://www.thehindu.com/news/national/karnataka/feeder/default.rss", "region": "india"},
    "the_hindu_kerala": {"url": "https://www.thehindu.com/news/national/kerala/feeder/default.rss", "region": "india"},
    "the_hindu_maharashtra": {"url": "https://www.thehindu.com/news/national/maharashtra/feeder/default.rss", "region": "india"},
    "the_hindu_west_bengal": {"url": "https://www.thehindu.com/news/national/west-bengal/feeder/default.rss", "region": "india"},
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

RSS_MAX_ITEMS_PER_FEED = int(os.getenv("RSS_MAX_ITEMS_PER_FEED", "15"))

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

# =========================================================================
# 6. Dynamic topic discovery (ADR-4 revised — taxonomy is a DB-backed
#    registry seeded from triage output, not a hardcoded list)
# =========================================================================
# Cumulative sightings (no time window) before a candidate topic goes active.
TOPIC_PROMOTE_THRESHOLD = int(os.getenv("TOPIC_PROMOTE_THRESHOLD", "5"))
# In-process cache TTL for the topic registry (triage/bot/scheduler are
# long-running processes; this bounds staleness without hitting Postgres
# on every article/callback).
TOPIC_CACHE_TTL_SECONDS = int(os.getenv("TOPIC_CACHE_TTL_SECONDS", "60"))
