"""index audit_logs by entity and correlation_id

Revision ID: d5c8a1e64b17
Revises: f2a8c6d14e90
Create Date: 2026-11-15 21:40:00.000000

"""
from typing import Sequence, Union

from alembic import op


revision: str = "d5c8a1e64b17"
down_revision: Union[str, Sequence[str], None] = "f2a8c6d14e90"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "ix_audit_logs_entity",
        "audit_logs",
        ["entity_type", "entity_id"],
        unique=False,
    )
    op.create_index(
        "ix_audit_logs_correlation_id",
        "audit_logs",
        ["correlation_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_audit_logs_correlation_id", table_name="audit_logs")
    op.drop_index("ix_audit_logs_entity", table_name="audit_logs")
