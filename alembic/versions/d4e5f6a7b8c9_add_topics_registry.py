"""Add dynamic topic registry

Replaces the hardcoded taxonomy list (core.taxonomy.TAXONOMY) with a DB-backed
registry (newsagg.db.schema.Topic). Triage seeds 'candidate' rows from
whatever it actually sees in the wild; a candidate flips to 'active' once
article_count crosses config.TOPIC_PROMOTE_THRESHOLD. Seeds this migration
with the original fixed taxonomy as already-active rows so nothing regresses
for existing users/briefs. The "top" pseudo-topic stays a hardcoded constant
in core.taxonomy — it's an importance threshold, not a discovered subject.

Revision ID: d4e5f6a7b8c9
Revises: b3f9a1c7d2e4
Create Date: 2026-08-04 00:00:00.000000

"""
import datetime
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'd4e5f6a7b8c9'
down_revision: Union[str, None] = 'b3f9a1c7d2e4'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_SEED_TOPICS = [
    ("ai",          "AI & ML",             "\U0001f916"),
    ("cloud",       "Cloud & Infra",       "☁️"),
    ("security",    "Security",            "\U0001f510"),
    ("startups",    "Startups & VC",       "\U0001f680"),
    ("programming", "Programming",         "\U0001f4bb"),
    ("distsys",     "Distributed Systems", "\U0001f578️"),
    ("databases",   "Databases",           "\U0001f5c4️"),
    ("business",    "Business & Markets",  "\U0001f4c8"),
    ("science",     "Science",             "\U0001f52c"),
    ("sports",      "Sports",              "\U0001f3df️"),
]


def upgrade() -> None:
    op.create_table(
        'topics',
        sa.Column('slug', sa.String(), primary_key=True),
        sa.Column('label', sa.String(), nullable=False),
        sa.Column('emoji', sa.String(), nullable=False, server_default='\U0001f7e2'),
        sa.Column('status', sa.String(), nullable=False, server_default='candidate'),
        sa.Column('article_count', sa.Integer(), nullable=False, server_default='0'),
        sa.Column('first_seen_at', sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column('last_seen_at', sa.DateTime(timezone=True), server_default=sa.func.now()),
    )

    topics_table = sa.table(
        'topics',
        sa.column('slug', sa.String()),
        sa.column('label', sa.String()),
        sa.column('emoji', sa.String()),
        sa.column('status', sa.String()),
        sa.column('article_count', sa.Integer()),
    )
    now = datetime.datetime.now(datetime.timezone.utc)
    op.bulk_insert(
        topics_table,
        [
            {
                "slug": slug,
                "label": label,
                "emoji": emoji,
                "status": "active",
                "article_count": 0,
            }
            for slug, label, emoji in _SEED_TOPICS
        ],
    )


def downgrade() -> None:
    op.drop_table('topics')
