"""Consolidate topic categories

Merges cloud, distsys, databases, programming into a single "engineering"
category, and startups into "business" — these were too narrow/overlapping
to be genuinely distinct reader interests (see conversation: user felt
cloud/distsys/databases/programming/security/startups all sounded
mergeable). Retires the 5 old slugs and their downstream rows (Interest
picks, cached TopicModules) — the classification switches over at the
triage prompt/alias level (newsagg/ingestion/triage.py, prompts/
triage_system_prompt.txt), so old rows just go stale rather than needing a
data rewrite. New "engineering" row seeded active immediately.

Revision ID: f1a2b3c4d5e6
Revises: e5f6a7b8c9d0
Create Date: 2026-08-04 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'f1a2b3c4d5e6'
down_revision: Union[str, None] = 'e5f6a7b8c9d0'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_RETIRED_SLUGS = ('cloud', 'distsys', 'databases', 'programming', 'startups')


def upgrade() -> None:
    retired = "'" + "', '".join(_RETIRED_SLUGS) + "'"
    op.execute(f"DELETE FROM interests WHERE kind = 'category' AND topic IN ({retired})")
    op.execute(f"DELETE FROM topic_modules WHERE topic IN ({retired})")
    op.execute(f"DELETE FROM topics WHERE slug IN ({retired})")
    op.execute(
        "INSERT INTO topics (slug, label, emoji, status, article_count) "
        "VALUES ('engineering', 'Engineering & Infra', '\U0001f6e0️', 'active', 0) "
        "ON CONFLICT (slug) DO NOTHING"
    )


def downgrade() -> None:
    op.execute("DELETE FROM topics WHERE slug = 'engineering'")
    op.execute(
        "INSERT INTO topics (slug, label, emoji, status, article_count) VALUES "
        "('cloud', 'Cloud & Infra', '☁️', 'active', 0), "
        "('distsys', 'Distributed Systems', '\U0001f578️', 'active', 0), "
        "('databases', 'Databases', '\U0001f5c4️', 'active', 0), "
        "('programming', 'Programming', '\U0001f4bb', 'active', 0), "
        "('startups', 'Startups & VC', '\U0001f680', 'active', 0) "
        "ON CONFLICT (slug) DO NOTHING"
    )
