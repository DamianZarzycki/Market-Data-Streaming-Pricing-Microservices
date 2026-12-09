"""add strategy bars and signal idempotency

Revision ID: c8e4f1b72d95
Revises: b7f3d9a21c84
Create Date: 2026-11-25 20:13:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "c8e4f1b72d95"
down_revision: Union[str, Sequence[str], None] = "b7f3d9a21c84"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "strategy_bars",
        sa.Column("bar_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("symbol", sa.Text(), nullable=False),
        sa.Column("interval_seconds", sa.Integer(), nullable=False),
        sa.Column("bucket_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("open", sa.Numeric(), nullable=False),
        sa.Column("high", sa.Numeric(), nullable=False),
        sa.Column("low", sa.Numeric(), nullable=False),
        sa.Column("close", sa.Numeric(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("bar_id"),
        sa.UniqueConstraint(
            "provider",
            "symbol",
            "interval_seconds",
            "bucket_start",
            name="uq_strategy_bars_candle",
        ),
    )
    op.create_unique_constraint(
        "uq_strategy_signals_strategy_bar",
        "strategy_signals",
        ["strategy_id", "bar_index"],
    )


def downgrade() -> None:
    op.drop_constraint(
        "uq_strategy_signals_strategy_bar",
        "strategy_signals",
        type_="unique",
    )
    op.drop_table("strategy_bars")
