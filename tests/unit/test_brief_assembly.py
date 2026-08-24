"""Unit tests for newsagg.processor.brief_engine.assemble_brief (Phase 6).

Hermetic: in-memory sqlite (Base.metadata.create_all) for the Brief-row
persistence side effect. assemble_brief makes ZERO LLM/Chroma/Telegram
calls, so those boundaries need no mocking here. No conftest.py
dependency; this file owns its own fixtures per the Phase 6 task split
(bot agent owns tests/unit/conftest.py).
"""
import datetime

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import newsagg.db.database as database_module
import newsagg.processor.brief_engine as brief_engine
from newsagg.processor.brief_engine import (
    ModuleItem,
    TopicModuleContent,
    QUIET_DAY_MESSAGE,
    assemble_brief,
)
from newsagg.core import taxonomy
from newsagg.db.schema import Base, Topic as TopicRow, User, Brief

# Original fixed taxonomy, seeded as 'active' — taxonomy.by_slug() (used by
# _render_module_html for topic labels) reads topics from the DB now.
_DEFAULT_TOPICS = [
    ("ai", "AI & ML", "\U0001f916"),
    ("security", "Security", "\U0001f510"),
]


def _seed_default_topics(session_local) -> None:
    db = session_local()
    try:
        for slug, label, emoji in _DEFAULT_TOPICS:
            db.add(TopicRow(slug=slug, label=label, emoji=emoji, status="active", article_count=0))
        db.commit()
    finally:
        db.close()


@pytest.fixture
def session_factory(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    testing_session_local = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    monkeypatch.setattr(brief_engine, "SessionLocal", testing_session_local)
    # taxonomy.by_slug() (used by _render_module_html for topic labels)
    # imports SessionLocal fresh from db.database on every call.
    monkeypatch.setattr(database_module, "SessionLocal", testing_session_local)
    _seed_default_topics(testing_session_local)
    taxonomy.refresh()
    yield testing_session_local
    engine.dispose()


@pytest.fixture
def make_user(session_factory):
    def _make(chat_id="chat-1", first_name="Ada"):
        db = session_factory()
        try:
            user = User(telegram_chat_id=chat_id, first_name=first_name)
            db.add(user)
            db.commit()
            db.refresh(user)
            return user
        finally:
            db.close()
    return _make


def _today():
    return datetime.datetime.now(datetime.timezone.utc).date()


def test_two_module_brief_has_both_topic_headers_and_escapes_titles(session_factory, make_user):
    user = make_user()
    modules = {
        ("ai", "global"): TopicModuleContent(
            topic="ai",
            headline="AI headline",
            items=[
                ModuleItem(
                    title="<script>alert(1)</script>",
                    url="https://example.com/a",
                    summary_line="Why it matters.",
                )
            ],
        ),
        ("security", "global"): TopicModuleContent(
            topic="security",
            headline="Security headline",
            items=[
                ModuleItem(
                    title="Patch released",
                    url="https://example.com/b",
                    summary_line="Fixes a bug.",
                )
            ],
        ),
    }

    messages = assemble_brief(user, modules)
    assert isinstance(messages, list)
    combined = "\n\n".join(messages)

    # <b> topic headers for both topics (taxonomy labels).
    assert "<b>AI &amp; ML</b>" in combined
    assert "<b>Security</b>" in combined
    # Each module is wrapped in a <blockquote> card.
    assert combined.count("<blockquote>") == 2
    assert combined.count("</blockquote>") == 2
    # Title is HTML-escaped, not passed through raw.
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in combined
    assert "<script>" not in combined
    # Both link targets present.
    assert 'href="https://example.com/a"' in combined
    assert 'href="https://example.com/b"' in combined

    db = session_factory()
    try:
        brief = db.query(Brief).filter(Brief.user_id == user.id, Brief.brief_date == _today()).first()
        assert brief is not None
        assert brief.content["messages"] == messages
    finally:
        db.close()


def test_quiet_day_all_modules_none_produces_quiet_message_and_brief_row(session_factory, make_user):
    user = make_user(chat_id="chat-2")
    modules = {("ai", "global"): None, ("security", "global"): None}

    messages = assemble_brief(user, modules)

    assert messages == [QUIET_DAY_MESSAGE]

    db = session_factory()
    try:
        brief = db.query(Brief).filter(Brief.user_id == user.id, Brief.brief_date == _today()).first()
        assert brief is not None
        assert brief.content["messages"] == [QUIET_DAY_MESSAGE]
    finally:
        db.close()


def test_assemble_brief_does_not_duplicate_brief_row_same_day(session_factory, make_user):
    user = make_user(chat_id="chat-3")
    modules = {("ai", "global"): None}

    assemble_brief(user, modules)
    assemble_brief(user, modules)  # simulate a second assembly call the same day

    db = session_factory()
    try:
        briefs = db.query(Brief).filter(Brief.user_id == user.id, Brief.brief_date == _today()).all()
        assert len(briefs) == 1
    finally:
        db.close()


def test_empty_modules_dict_is_quiet_day(session_factory, make_user):
    user = make_user(chat_id="chat-4")

    messages = assemble_brief(user, {})

    assert messages == [QUIET_DAY_MESSAGE]


def test_long_brief_splits_into_multiple_messages_without_breaking_a_section(session_factory, make_user):
    user = make_user(chat_id="chat-5")
    # Build enough sections that the combined HTML blows past
    # BRIEF_MESSAGE_CHAR_LIMIT, forcing a split across >1 Telegram message.
    modules = {}
    for i in range(20):
        modules[(f"topic{i}", "global")] = TopicModuleContent(
            topic=f"topic{i}",
            headline=f"Headline number {i} with some extra padding text to bulk it up",
            items=[
                ModuleItem(
                    title=f"Article title {i}-{j} with enough words to matter",
                    url=f"https://example.com/{i}/{j}",
                    summary_line=f"Summary line {i}-{j} explaining why this article matters to the reader.",
                )
                for j in range(5)
            ],
        )

    messages = assemble_brief(user, modules)

    assert len(messages) > 1
    for message in messages:
        assert len(message) <= brief_engine.BRIEF_MESSAGE_CHAR_LIMIT
        # No section's <blockquote> was torn in half by the split.
        assert message.count("<blockquote>") == message.count("</blockquote>")

    # Every topic's headline shows up exactly once, in exactly one message —
    # nothing dropped, nothing duplicated across the split.
    combined = "\n\n".join(messages)
    for i in range(20):
        assert combined.count(f"Headline number {i} with") == 1
