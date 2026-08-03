"""Add delivery_hour_local

Adds users.delivery_hour_local (0-23, the hour the user actually picked in
their own timezone). users.delivery_hour_utc remains the column the
scheduler reads — it's now computed from (delivery_hour_local, timezone)
via newsagg.core.timeutil whenever either changes, instead of being the
user's only input.

Revision ID: b3f9a1c7d2e4
Revises: 95b87fa96c25
Create Date: 2026-08-02 00:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'b3f9a1c7d2e4'
down_revision: Union[str, None] = '95b87fa96c25'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        'users',
        sa.Column('delivery_hour_local', sa.Integer(), nullable=True, server_default='7'),
    )


def downgrade() -> None:
    op.drop_column('users', 'delivery_hour_local')
