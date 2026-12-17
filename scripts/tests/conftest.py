import sys
import uuid
from pathlib import Path

import psycopg
import psycopg.sql
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import load_raw  # noqa: E402


@pytest.fixture
def conn():
    c = load_raw.connect()
    yield c
    c.close()


@pytest.fixture
def schema(conn):
    name = f"raw_test_{uuid.uuid4().hex[:8]}"
    yield name
    conn.rollback()
    conn.execute(psycopg.sql.SQL("drop schema if exists {} cascade").format(psycopg.sql.Identifier(name)))
    conn.commit()


@pytest.fixture
def csv(tmp_path):
    def make(name: str, text: str) -> Path:
        p = tmp_path / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, newline="")
        return p

    return make
