"""Create core_banking OLTP tables and CDC indexes.

Revision ID: 0001_core_banking
Revises:
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0001_core_banking"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create customers, accounts, transactions tables and CDC indexes."""
    op.create_table(
        "customers",
        sa.Column("customer_id", sa.BigInteger(), primary_key=True, autoincrement=False),
        sa.Column("first_name", sa.String(length=50), nullable=False),
        sa.Column("last_name", sa.String(length=50), nullable=False),
        sa.Column("date_of_birth", sa.Date(), nullable=False),
        sa.Column("email", sa.String(length=100), nullable=False),
        sa.Column("phone", sa.String(length=15), nullable=False),
        sa.Column("kyc_status", sa.String(length=20), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.CheckConstraint(
            "kyc_status IN ('PENDING', 'VERIFIED', 'REJECTED')",
            name="ck_customers_kyc_status",
        ),
    )

    op.create_table(
        "accounts",
        sa.Column("account_id", sa.BigInteger(), primary_key=True, autoincrement=False),
        sa.Column(
            "customer_id",
            sa.BigInteger(),
            sa.ForeignKey("customers.customer_id", name="fk_accounts_customer_id"),
            nullable=False,
        ),
        sa.Column("account_type", sa.String(length=20), nullable=False),
        sa.Column("balance", sa.Numeric(precision=15, scale=2), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("opened_date", sa.Date(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.CheckConstraint(
            "account_type IN ('SAVINGS', 'CURRENT', 'CREDIT')",
            name="ck_accounts_account_type",
        ),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'CLOSED', 'FROZEN')",
            name="ck_accounts_status",
        ),
    )

    op.create_table(
        "transactions",
        sa.Column("transaction_id", sa.BigInteger(), primary_key=True, autoincrement=False),
        sa.Column(
            "account_id",
            sa.BigInteger(),
            sa.ForeignKey("accounts.account_id", name="fk_transactions_account_id"),
            nullable=False,
        ),
        sa.Column("transaction_type", sa.String(length=20), nullable=False),
        sa.Column("amount", sa.Numeric(precision=15, scale=2), nullable=False),
        sa.Column("transaction_ts", sa.DateTime(), nullable=False),
        sa.Column("channel", sa.String(length=20), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.CheckConstraint(
            "transaction_type IN ('DEBIT', 'CREDIT')",
            name="ck_transactions_type",
        ),
        sa.CheckConstraint(
            "amount > 0",
            name="ck_transactions_amount_positive",
        ),
        sa.CheckConstraint(
            "channel IN ('ATM', 'UPI', 'ONLINE', 'BRANCH')",
            name="ck_transactions_channel",
        ),
        sa.CheckConstraint(
            "status IN ('SUCCESS', 'FAILED', 'REVERSED')",
            name="ck_transactions_status",
        ),
    )

    op.create_index("idx_customers_updated_at", "customers", ["updated_at"])
    op.create_index("idx_accounts_updated_at", "accounts", ["updated_at"])
    op.create_index("idx_accounts_customer_id", "accounts", ["customer_id"])
    op.create_index("idx_transactions_updated_at", "transactions", ["updated_at"])
    op.create_index("idx_transactions_account_id", "transactions", ["account_id"])


def downgrade() -> None:
    """Drop CDC indexes and core_banking tables."""
    op.drop_index("idx_transactions_account_id", table_name="transactions")
    op.drop_index("idx_transactions_updated_at", table_name="transactions")
    op.drop_index("idx_accounts_customer_id", table_name="accounts")
    op.drop_index("idx_accounts_updated_at", table_name="accounts")
    op.drop_index("idx_customers_updated_at", table_name="customers")

    op.drop_table("transactions")
    op.drop_table("accounts")
    op.drop_table("customers")
