"""user gateway access

Per-user gateway allow-list for gateway-level isolation. Opt-in: a user with no rows here
keeps their existing site-level scope (see src/rbac/service.get_user_gateways).

Revision ID: d1e2f3a4b5c6
Revises: a1c2e3f4b5d6
Create Date: 2026-12-03 18:15:00.000000
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = 'd1e2f3a4b5c6'
down_revision: Union[str, None] = 'a1c2e3f4b5d6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'user_gateway_access',
        sa.Column('user_id', sa.UUID(), nullable=False),
        sa.Column('gateway_id', sa.UUID(), nullable=False),
        sa.ForeignKeyConstraint(['gateway_id'], ['gateways.id'], ondelete='CASCADE'),
        sa.ForeignKeyConstraint(['user_id'], ['users.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('user_id', 'gateway_id'),
    )


def downgrade() -> None:
    op.drop_table('user_gateway_access')
