"""Add region axis (interests.kind, topic_modules.region)

Adds the second, orthogonal axis alongside topic categories: region
(india | us | global, see newsagg.core.regions). interests.kind
distinguishes a category pick ("ai") from a region pick ("india") in the
same table — existing rows are category picks, backfilled accordingly.
topic_modules gains a region column so a module is cached per
(topic, region, date) instead of per (topic, date); existing rows are
"global" (unscoped), matching their pre-region-axis behavior.

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9
Create Date: 2026-08-04 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'e5f6a7b8c9d0'
down_revision: Union[str, None] = 'd4e5f6a7b8c9'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        'interests',
        sa.Column('kind', sa.String(), nullable=False, server_default='category'),
    )
    op.drop_constraint('uq_interest_user_topic', 'interests', type_='unique')
    op.create_unique_constraint('uq_interest_user_kind_topic', 'interests', ['user_id', 'kind', 'topic'])

    op.add_column(
        'topic_modules',
        sa.Column('region', sa.String(), nullable=False, server_default='global'),
    )
    op.drop_constraint('uq_module_topic_date', 'topic_modules', type_='unique')
    op.create_unique_constraint('uq_module_topic_region_date', 'topic_modules', ['topic', 'region', 'module_date'])


def downgrade() -> None:
    op.drop_constraint('uq_module_topic_region_date', 'topic_modules', type_='unique')
    op.create_unique_constraint('uq_module_topic_date', 'topic_modules', ['topic', 'module_date'])
    op.drop_column('topic_modules', 'region')

    op.drop_constraint('uq_interest_user_kind_topic', 'interests', type_='unique')
    op.create_unique_constraint('uq_interest_user_topic', 'interests', ['user_id', 'topic'])
    op.drop_column('interests', 'kind')
