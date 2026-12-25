"""Database connection. One place for the DSN rule: argument, then PGYIELD_DSN, then the usual libpq PG* variables."""
from __future__ import annotations

import os
from importlib import resources

import psycopg
from psycopg.rows import dict_row

ENV_DSN = "PGYIELD_DSN"


def dsn_of(dsn: str | None = None) -> str:
    return dsn if dsn is not None else os.environ.get(ENV_DSN, "")


def connect(dsn: str | None = None) -> psycopg.Connection:
    """Autocommit connection with dict rows. Every statement of the queue itself is one short transaction."""
    return psycopg.connect(dsn_of(dsn), autocommit=True, row_factory=dict_row)


def schema_sql() -> str:
    return resources.files("pgyield").joinpath("schema.sql").read_text(encoding="utf-8")


def init(conn: psycopg.Connection) -> None:
    """Create or upgrade the pgyield schema. Safe to run again."""
    conn.execute(schema_sql())
