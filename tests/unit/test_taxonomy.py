"""Unit tests for newsagg.core.taxonomy (ADR-4 revised — DB-backed dynamic
registry) and the interest keyboard builder in newsagg.bot.handlers.

Relies on tests/unit/conftest.py's db_session_factory fixture, which seeds
the original 10 topics as 'active' and points newsagg.db.database.SessionLocal
(and therefore taxonomy's lazy imports) at the per-test sqlite engine.
"""
import pytest

from newsagg.bot.handlers import interest_keyboard
from newsagg.core import regions as regions_module
from newsagg.core import taxonomy
from newsagg.core.taxonomy import chroma_key
from newsagg.db.schema import Topic as TopicRow
from newsagg import config


def test_slugs_are_unique(db_session_factory):
    slugs = [t.slug for t in taxonomy.active_topics()]
    assert len(slugs) == len(set(slugs))


def test_chroma_key_prefixes_slug():
    assert chroma_key("ai") == "topic_ai"


def test_keyboard_has_category_and_region_sections_plus_done(db_session_factory):
    # 6 seeded topics + "top" = 7 categories; regions come from
    # config.RSS_FEEDS (not test-seeded — a real, static module constant).
    categories = taxonomy.active_topics()
    regions = regions_module.all_regions()
    assert len(categories) == 7
    assert len(regions) > 0

    keyboard = interest_keyboard(set(), set())
    rows = keyboard["inline_keyboard"]

    assert rows[0] == [{"text": "— Categories —", "callback_data": "noop"}]
    done_row = rows[-1]
    assert done_row == [{"text": "Done ✔️", "callback_data": "t:done"}]

    # Locate the "— Regions —" header to split the two sections.
    region_header_idx = next(
        i for i, row in enumerate(rows) if row == [{"text": "— Regions —", "callback_data": "noop"}]
    )
    category_rows = rows[1:region_header_idx]
    region_rows = rows[region_header_idx + 1 : -1]

    category_buttons = [btn for row in category_rows for btn in row]
    region_buttons = [btn for row in region_rows for btn in row]
    assert len(category_buttons) == len(categories)
    assert len(region_buttons) == len(regions)
    assert {b["callback_data"] for b in category_buttons} == {f"t:{c.slug}" for c in categories}
    assert {b["callback_data"] for b in region_buttons} == {f"r:{r.slug}" for r in regions}


def test_checkmark_prefix_only_on_selected_category(db_session_factory):
    keyboard = interest_keyboard({"ai"}, set())
    buttons = [btn for row in keyboard["inline_keyboard"] for btn in row]

    ai_button = next(b for b in buttons if b["callback_data"] == "t:ai")
    other_buttons = [b for b in buttons if b["callback_data"] != "t:ai"]

    assert ai_button["text"].startswith("✅ ")
    assert all(not b["text"].startswith("✅ ") for b in other_buttons)


def test_checkmark_prefix_only_on_selected_region(db_session_factory):
    region_slug = next(iter(regions_module.slugs()))
    keyboard = interest_keyboard(set(), {region_slug})
    buttons = [btn for row in keyboard["inline_keyboard"] for btn in row]

    region_button = next(b for b in buttons if b["callback_data"] == f"r:{region_slug}")
    other_buttons = [b for b in buttons if b["callback_data"] != f"r:{region_slug}"]

    assert region_button["text"].startswith("✅ ")
    assert all(not b["text"].startswith("✅ ") for b in other_buttons)


def test_no_selection_has_no_checkmarks(db_session_factory):
    keyboard = interest_keyboard(set(), set())
    buttons = [btn for row in keyboard["inline_keyboard"] for btn in row]
    assert all("✅" not in b["text"] for b in buttons)


# ---------------------------------------------------------------------------
# Dynamic discovery (ADR-4 revised)
# ---------------------------------------------------------------------------


def test_record_sighting_creates_candidate_not_active(db_session_factory):
    slug = taxonomy.record_sighting("India Politics")
    assert slug == "india_politics"
    assert slug not in taxonomy.slugs()  # candidates aren't classifiable/pickable yet

    db = db_session_factory()
    try:
        row = db.query(TopicRow).filter(TopicRow.slug == slug).first()
        assert row.status == "candidate"
        assert row.article_count == 1
    finally:
        db.close()


def test_record_sighting_promotes_after_threshold(db_session_factory):
    slug = None
    for _ in range(config.TOPIC_PROMOTE_THRESHOLD):
        slug = taxonomy.record_sighting("India Politics")

    assert slug in taxonomy.slugs()
    db = db_session_factory()
    try:
        row = db.query(TopicRow).filter(TopicRow.slug == slug).first()
        assert row.status == "active"
        assert row.article_count == config.TOPIC_PROMOTE_THRESHOLD
    finally:
        db.close()


def test_record_sighting_rejects_empty_label(db_session_factory):
    assert taxonomy.record_sighting("   ") is None


def test_top_pseudo_topic_never_recorded(db_session_factory):
    assert taxonomy.record_sighting("Top") is None
