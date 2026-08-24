"""Unit tests for newsagg.storage.vector_store.topic_filter (Phase 5, ADR-4).

topic_filter itself is pure, but it calls taxonomy.slugs() to decide which
slugs are real (newsagg.core.taxonomy is DB-backed with a shared in-process
cache — see conversation history), so this file is NOT hermetic without a
seeded DB like every other taxonomy-touching test: it needs the shared
db_session_factory fixture (tests/unit/conftest.py) rather than assuming a
static import, or it silently rides whatever another test left in the cache.
"""
from newsagg.storage.vector_store import topic_filter


def test_multiple_slugs_use_or_clause(db_session_factory):
    assert topic_filter(["ai", "engineering"]) == {
        "$and": [
            {"type": {"$eq": "parent"}},
            {"$or": [
                {"topic_ai": {"$eq": True}},
                {"topic_engineering": {"$eq": True}},
            ]},
        ]
    }


def test_single_slug_has_no_or_clause(db_session_factory):
    assert topic_filter(["ai"]) == {
        "$and": [
            {"type": {"$eq": "parent"}},
            {"topic_ai": {"$eq": True}},
        ]
    }


def test_top_pseudo_topic_excluded_from_or_clause(db_session_factory):
    assert topic_filter(["top"]) == {"type": {"$eq": "parent"}}


def test_empty_slugs_returns_bare_parent_filter(db_session_factory):
    assert topic_filter([]) == {"type": {"$eq": "parent"}}


def test_unknown_slugs_are_dropped(db_session_factory):
    assert topic_filter(["not-a-real-slug"]) == {"type": {"$eq": "parent"}}
    assert topic_filter(["ai", "not-a-real-slug"]) == {
        "$and": [
            {"type": {"$eq": "parent"}},
            {"topic_ai": {"$eq": True}},
        ]
    }


def test_top_mixed_with_real_slug_excludes_top_from_or(db_session_factory):
    assert topic_filter(["top", "security"]) == {
        "$and": [
            {"type": {"$eq": "parent"}},
            {"topic_security": {"$eq": True}},
        ]
    }
