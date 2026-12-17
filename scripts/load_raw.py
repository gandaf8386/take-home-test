"""Append-only loader: loads the CSV files dropped in the landing folder into the `raw` schema,
then moves each loaded file to <landing>/processed/<run_ts>/, run_ts = UTC time of the run."""
import argparse
import csv
import hashlib
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

import psycopg
from psycopg import sql

BASE_SCHEMAS = ["raw", "seeds", "staging", "core", "pii", "snapshots", "marts", "test_audit"]
ALL_SCHEMAS = BASE_SCHEMAS + [f"{s}_shadow" for s in BASE_SCHEMAS]

CDC_META = {"_source_file": "text", "_loaded_at": "timestamptz default now()"}
CUSTOMER_META = {"_export_file": "text", "_loaded_at": "timestamptz default now()"}

# Landing file name prefix -> raw table. Files are processed in name order, so with several
# customer exports in one drop the last one wins.
LANDING_TABLES = {"cdc_orders": "cdc_orders", "cdc_payments": "cdc_payments", "customers": "customers"}


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["DBT_HOST"],
        port=os.environ["DBT_PORT"],
        user=os.environ["DBT_USER"],
        password=os.environ["DBT_PASSWORD"],
        dbname=os.environ["DBT_DBNAME"],
    )


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _csv_header(path: Path) -> list[str]:
    with open(path, newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def ensure_table(conn, schema: str, table: str, csv_columns: list[str],
                 meta_columns: dict[str, str]) -> list[str]:
    """Create schema/table if missing; add missing CSV columns. Never drops."""
    conn.execute(sql.SQL("create schema if not exists {}").format(sql.Identifier(schema)))
    cols = [sql.SQL("{} text").format(sql.Identifier(c)) for c in csv_columns]
    cols += [sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(ddl)) for c, ddl in meta_columns.items()]
    conn.execute(sql.SQL("create table if not exists {}.{} ({})").format(
        sql.Identifier(schema), sql.Identifier(table), sql.SQL(", ").join(cols)))
    existing = {r[0] for r in conn.execute(
        "select column_name from information_schema.columns where table_schema = %s and table_name = %s",
        (schema, table))}
    added = [c for c in csv_columns if c not in existing]
    for c in added:
        conn.execute(sql.SQL("alter table {}.{} add column {} text").format(
            sql.Identifier(schema), sql.Identifier(table), sql.Identifier(c)))
    return added


def _ensure_log(conn, schema: str) -> None:
    conn.execute(sql.SQL("create schema if not exists {}").format(sql.Identifier(schema)))
    conn.execute(sql.SQL(
        "create table if not exists {}._load_log ("
        "file_name text primary key, sha256 text not null unique, row_count int not null, "
        "loaded_at timestamptz not null default now())").format(sql.Identifier(schema)))


def _default_name(path: Path) -> str:
    return f"{path.parent.name}/{path.name}"


def _load(conn, path: Path, table: str, schema: str, name: str | None,
          meta: dict[str, str], name_col: str, replace: bool) -> int:
    name = name or _default_name(path)
    digest = file_sha256(path)
    header = _csv_header(path)
    with conn.transaction():
        _ensure_log(conn, schema)
        log = sql.Identifier(schema)
        if conn.execute(sql.SQL("select 1 from {}._load_log where sha256 = %s").format(log), (digest,)).fetchone():
            return 0  # same content already loaded, under this or another name
        if conn.execute(sql.SQL("select 1 from {}._load_log where file_name = %s").format(log), (name,)).fetchone():
            raise RuntimeError(f"{name} changed since it was loaded (sha256 differs); refusing to reload")
        ensure_table(conn, schema, table, header, meta)
        target = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(table))
        if replace:
            conn.execute(sql.SQL("truncate {}").format(target))
        cols = sql.SQL(", ").join(sql.Identifier(c) for c in header)
        conn.execute(sql.SQL("create temp table _stage ({}) on commit drop").format(
            sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in header)))
        with conn.cursor() as cur:
            with cur.copy(sql.SQL("copy _stage ({}) from stdin with (format csv, header true)").format(cols)) as copy:
                with open(path, "rb") as f:
                    while chunk := f.read(1 << 20):
                        copy.write(chunk)
        cur = conn.execute(
            sql.SQL("insert into {} ({}, {}) select {}, %s from _stage").format(
                target, cols, sql.Identifier(name_col), cols), (name,))
        count = cur.rowcount
        conn.execute(
            sql.SQL("insert into {}._load_log (file_name, sha256, row_count) values (%s, %s, %s)").format(
                sql.Identifier(schema)), (name, digest, count))
    return count


def load_cdc_file(conn, path: Path, table: str, schema: str = "raw", name: str | None = None) -> int:
    return _load(conn, path, table, schema, name, CDC_META, "_source_file", replace=False)


def load_customers(conn, path: Path, schema: str = "raw", name: str | None = None) -> int:
    return _load(conn, path, "customers", schema, name, CUSTOMER_META, "_export_file", replace=True)


def _table_for(path: Path) -> str | None:
    for prefix, table in LANDING_TABLES.items():
        if path.stem == prefix or path.stem.startswith(prefix + "_"):
            return table
    return None


def load_landing(conn, landing: Path, run_ts: str, schema: str = "raw") -> dict[str, int]:
    """Load every CSV in `landing` (not recursive) and move each one, once committed, to
    landing/processed/<run_ts>/. Files that fail, or whose name maps to no table, stay in landing
    and are reported in one RuntimeError after the others are done."""
    archive = landing / "processed" / run_ts
    loaded: dict[str, int] = {}
    problems: list[str] = []
    for path in sorted(landing.glob("*.csv")):
        table = _table_for(path)
        if table is None:
            problems.append(f"{path.name}: unknown file, expected a name starting with one of {sorted(LANDING_TABLES)}")
            continue
        name = f"{run_ts}/{path.name}"
        try:
            if table == "customers":
                n = load_customers(conn, path, schema, name)
            else:
                n = load_cdc_file(conn, path, table, schema, name)
        except Exception as e:  # keep going: one bad file must not block the others
            conn.rollback()
            problems.append(f"{path.name}: {' '.join(str(e).split())}")
            continue
        archive.mkdir(parents=True, exist_ok=True)
        shutil.move(str(path), str(archive / path.name))
        loaded[path.name] = n
        print(f"{name} -> {schema}.{table}: {n} rows")
    if problems:
        raise RuntimeError("files left in landing: " + "; ".join(problems))
    return loaded


def reset(conn, schemas: Sequence[str] = ALL_SCHEMAS) -> None:
    for s in schemas:
        conn.execute(sql.SQL("drop schema if exists {} cascade").format(sql.Identifier(s)))
    conn.commit()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="drop all project schemas")
    ap.add_argument("--landing", action="store_true", help="load the CSV files in $LANDING_DIR")
    args = ap.parse_args()
    with connect() as conn:
        if args.reset:
            reset(conn)
            print("reset: dropped all schemas")
        if args.landing:
            run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            loaded = load_landing(conn, Path(os.environ["LANDING_DIR"]), run_ts)
            print(f"{len(loaded)} file(s) loaded")
            print(run_ts)  # last stdout line: Airflow pushes it to XCom to name the build log


if __name__ == "__main__":
    main()
