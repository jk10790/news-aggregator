"""Region taxonomy — the second, orthogonal axis alongside core.taxonomy's
topic categories. Unlike topics, regions are NOT LLM-discovered: they're
set at the RSS feed level (config.RSS_FEEDS) since the publisher already
tells you the region for free, more reliably than per-article text-based
geo inference would. The region set is therefore just "whatever's
configured on feeds right now" — no DB registry, no promotion, no cache
needed (config.RSS_FEEDS is already an in-memory constant).
"""
from dataclasses import dataclass

from newsagg import config


@dataclass(frozen=True)
class Region:
    slug: str
    label: str
    emoji: str


_LABELS: dict[str, tuple[str, str]] = {
    "india": ("India", "\U0001f1ee\U0001f1f3"),
    "india_telangana_ap": ("India - TG/AP", "\U0001f1ee\U0001f1f3"),
    "us": ("US", "\U0001f1fa\U0001f1f8"),
    "global": ("Global", "\U0001f310"),
}


def all_regions() -> list[Region]:
    slugs = sorted({feed["region"] for feed in config.RSS_FEEDS.values()})
    regions = []
    for slug in slugs:
        label, emoji = _LABELS.get(slug, (slug.replace("_", " ").title(), "\U0001f4cd"))
        regions.append(Region(slug, label, emoji))
    return regions


def slugs() -> set[str]:
    return {r.slug for r in all_regions()}


def by_slug() -> dict[str, Region]:
    return {r.slug: r for r in all_regions()}
