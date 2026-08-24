"""Shared fixtures for newsagg unit tests (hermetic — no infra).

DB: an in-memory SQLite engine, schema created via
newsagg.db.schema.Base.metadata.create_all() (a bare create_all() is
fine in tests — the plan's "Postgres via Alembic only" rule targets the
real app/migrations, not test fixtures). newsagg.bot.handlers opens
sessions via a module-level `SessionLocal` name (imported from
newsagg.db.database); we monkeypatch that name directly on the handlers
module so every handler call goes through the sqlite session factory.

A StaticPool is required: plain sqlite:///:memory: hands each new
connection a *fresh*, empty database, and handlers.py opens a new
SessionLocal() per call — without StaticPool, the second call would see
none of the first call's writes.
"""
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import newsagg.bot.handlers as handlers_module
import newsagg.db.database as database_module
from newsagg.core import taxonomy
from newsagg.db.schema import Base

# The consolidated taxonomy (ai/engineering/security/business/science/sports
# — cloud+distsys+databases+programming merged into "engineering", startups
# merged into "business"), seeded as 'active' rows — newsagg.core.taxonomy
# reads topics from the DB now, so tests need these present rather than
# relying on a hardcoded TAXONOMY constant.
DEFAULT_TOPICS = [
    ("ai",          "AI & ML",             "\U0001f916"),
    ("engineering", "Engineering & Infra", "\U0001f6e0️"),
    ("security",    "Security",            "\U0001f510"),
    ("business",    "Business & Markets",  "\U0001f4c8"),
    ("science",     "Science",             "\U0001f52c"),
    ("sports",      "Sports",              "\U0001f3df️"),
]


def seed_default_topics(session_local) -> None:
    from newsagg.db.schema import Topic as TopicRow

    db = session_local()
    try:
        for slug, label, emoji in DEFAULT_TOPICS:
            db.add(TopicRow(slug=slug, label=label, emoji=emoji, status="active", article_count=0))
        db.commit()
    finally:
        db.close()


@pytest.fixture
def db_session_factory(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    testing_session_local = sessionmaker(autocommit=False, autoflush=False, bind=engine)

    monkeypatch.setattr(handlers_module, "SessionLocal", testing_session_local)
    # newsagg.core.taxonomy imports SessionLocal fresh from db.database inside
    # each function call (not a module-level binding), so patching the
    # canonical source here is what actually redirects it in tests.
    monkeypatch.setattr(database_module, "SessionLocal", testing_session_local)
    seed_default_topics(testing_session_local)
    taxonomy.refresh()  # reload the in-process cache under the new (per-test) engine

    yield testing_session_local

    engine.dispose()


class FakeTelegramAPI:
    """Records calls instead of hitting the real Telegram Bot API."""

    def __init__(self):
        self.sent_messages: list[dict] = []
        self.edited_markups: list[dict] = []
        self.answered_callbacks: list[dict] = []
        self._next_message_id = 1

    async def send_message(self, chat_id, text, reply_markup=None):
        record = {"chat_id": chat_id, "text": text, "reply_markup": reply_markup}
        self.sent_messages.append(record)
        message_id = self._next_message_id
        self._next_message_id += 1
        return {"ok": True, "result": {"message_id": message_id, "chat": {"id": chat_id}}}

    async def edit_reply_markup(self, chat_id, message_id, reply_markup):
        record = {"chat_id": chat_id, "message_id": message_id, "reply_markup": reply_markup}
        self.edited_markups.append(record)
        return {"ok": True}

    async def answer_callback(self, callback_query_id, text=""):
        record = {"callback_query_id": callback_query_id, "text": text}
        self.answered_callbacks.append(record)
        return {"ok": True}

    async def get_updates(self, offset):
        return []


@pytest.fixture
def fake_api():
    return FakeTelegramAPI()
