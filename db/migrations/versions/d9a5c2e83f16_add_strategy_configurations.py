"""add strategy configurations

Revision ID: d9a5c2e83f16
Revises: c8e4f1b72d95
Create Date: 2026-11-25 20:35:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "d9a5c2e83f16"
down_revision: Union[str, Sequence[str], None] = "c8e4f1b72d95"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "strategy_configurations",
        sa.Column("strategy_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("strategy_type", sa.Text(), nullable=False),
        sa.Column("symbol", sa.Text(), nullable=False),
        sa.Column("asset_class", sa.Text(), nullable=False),
        sa.Column("market_data_provider", sa.Text(), nullable=False),
        sa.Column("currency", sa.Text(), nullable=False),
        sa.Column("params", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("bar_interval_seconds", sa.Integer(), nullable=False),
        sa.Column("book_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("quantity", sa.Numeric(), nullable=True),
        sa.Column("execution_mode", sa.Text(), nullable=False),
        sa.Column("active", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["book_id"], ["books.book_id"]),
        sa.PrimaryKeyConstraint("strategy_id"),
    )
    op.create_index(
        "ix_strategy_configurations_market_series",
        "strategy_configurations",
        ["market_data_provider", "symbol", "bar_interval_seconds"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_strategy_configurations_market_series",
        table_name="strategy_configurations",
    )
    op.drop_table("strategy_configurations")
