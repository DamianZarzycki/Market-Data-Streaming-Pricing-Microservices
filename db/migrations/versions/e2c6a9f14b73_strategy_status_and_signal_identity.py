"""strategy status and signal identity

Revision ID: e2c6a9f14b73
Revises: d9a5c2e83f16
Create Date: 2026-11-25 22:12:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "e2c6a9f14b73"
down_revision: Union[str, Sequence[str], None] = "d9a5c2e83f16"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "strategy_configurations",
        sa.Column("status", sa.Text(), server_default="ACTIVE", nullable=False),
    )
    op.execute(
        "UPDATE strategy_configurations "
        "SET status = CASE WHEN active THEN 'ACTIVE' ELSE 'PAUSED' END"
    )
    op.drop_column("strategy_configurations", "active")

    op.drop_constraint(
        "uq_strategy_signals_strategy_bar",
        "strategy_signals",
        type_="unique",
    )
    op.execute(
        "DELETE FROM strategy_signals a USING strategy_signals b "
        "WHERE a.strategy_id = b.strategy_id AND a.bar_time = b.bar_time "
        "AND (a.created_at, a.signal_id) > (b.created_at, b.signal_id)"
    )
    op.drop_index(
        "ix_strategy_signals_strategy_time",
        table_name="strategy_signals",
    )
    op.create_unique_constraint(
        "uq_strategy_signals_strategy_bar_time",
        "strategy_signals",
        ["strategy_id", "bar_time"],
    )
    op.create_index(
        "ix_strategy_signals_symbol_time",
        "strategy_signals",
        ["symbol", "bar_time"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_strategy_signals_symbol_time",
        table_name="strategy_signals",
    )
    op.drop_constraint(
        "uq_strategy_signals_strategy_bar_time",
        "strategy_signals",
        type_="unique",
    )
    op.create_index(
        "ix_strategy_signals_strategy_time",
        "strategy_signals",
        ["strategy_id", "bar_time"],
        unique=False,
    )
    op.create_unique_constraint(
        "uq_strategy_signals_strategy_bar",
        "strategy_signals",
        ["strategy_id", "bar_index"],
    )
    op.add_column(
        "strategy_configurations",
        sa.Column("active", sa.Boolean(), server_default=sa.true(), nullable=False),
    )
    op.execute(
        "UPDATE strategy_configurations SET active = (status = 'ACTIVE')"
    )
    op.drop_column("strategy_configurations", "status")
