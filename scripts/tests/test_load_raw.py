import psycopg
import pytest

from load_raw import load_cdc_file, load_customers, load_landing, reset


def rows(conn, sql):
    return conn.execute(sql).fetchall()


def test_load_cdc_file_appends_rows_and_records_source(conn, schema, csv):
    p = csv("b1/o.csv", "event_id,op,id,status\nE1,c,1,placed\nE2,u,1,shipped\n")
    assert load_cdc_file(conn, p, "cdc_orders", schema) == 2
    assert rows(conn, f"select _source_file from {schema}.cdc_orders") == [("b1/o.csv",), ("b1/o.csv",)]


def test_reload_same_file_is_skipped(conn, schema, csv):
    p = csv("b1/o.csv", "event_id,op,id,status\nE1,c,1,placed\nE2,u,1,shipped\n")
    assert load_cdc_file(conn, p, "cdc_orders", schema) == 2
    assert load_cdc_file(conn, p, "cdc_orders", schema) == 0
    assert rows(conn, f"select count(*) from {schema}.cdc_orders") == [(2,)]


def test_changed_file_same_name_raises(conn, schema, csv):
    p = csv("b1/o.csv", "event_id,op,id,status\nE1,c,1,placed\n")
    load_cdc_file(conn, p, "cdc_orders", schema)
    p = csv("b1/o.csv", "event_id,op,id,status\nE1,c,1,placed\nE2,u,1,shipped\n")
    with pytest.raises(RuntimeError, match="changed since"):
        load_cdc_file(conn, p, "cdc_orders", schema)


def test_new_csv_column_is_added(conn, schema, csv):
    p1 = csv("b1/p.csv", "id,amount\n1,10\n")
    p2 = csv("b2/p.csv", "id,amount,gateway\n2,20,stripe\n")
    load_cdc_file(conn, p1, "cdc_payments", schema)
    load_cdc_file(conn, p2, "cdc_payments", schema)
    cols = [r[0] for r in rows(conn, f"select column_name from information_schema.columns where table_schema='{schema}' and table_name='cdc_payments'")]
    assert "gateway" in cols
    assert rows(conn, f"select id, gateway from {schema}.cdc_payments order by id") == [("1", None), ("2", "stripe")]


def test_empty_csv_fields_load_as_null(conn, schema, csv):
    p = csv("b1/o.csv", "event_id,op,id,status\nE3,d,1,\n")
    load_cdc_file(conn, p, "cdc_orders", schema)
    assert rows(conn, f"select status is null from {schema}.cdc_orders") == [(True,)]


def test_customers_export_replaces_previous(conn, schema, csv):
    p1 = csv("b1/c.csv", "id,name\n1,a\n2,b\n3,c\n")
    p2 = csv("b2/c.csv", "id,name\n1,a\n2,b\n")
    assert load_customers(conn, p1, schema) == 3
    assert load_customers(conn, p2, schema) == 2
    assert rows(conn, f"select count(*) from {schema}.customers") == [(2,)]
    assert rows(conn, f"select distinct _export_file from {schema}.customers") == [("b2/c.csv",)]


def test_failed_load_leaves_no_trace(conn, schema, csv):
    p = csv("b1/o.csv", "event_id,op,id,status\nE1,c,1,placed,extra\n")
    with pytest.raises(psycopg.Error):
        load_cdc_file(conn, p, "cdc_orders", schema)
    conn.rollback()
    exists = rows(conn, f"select to_regclass('{schema}.cdc_orders')")[0][0]
    if exists:
        assert rows(conn, f"select count(*) from {schema}.cdc_orders") == [(0,)]
    if rows(conn, f"select to_regclass('{schema}._load_log')")[0][0]:
        assert rows(conn, f"select count(*) from {schema}._load_log where file_name = 'b1/o.csv'") == [(0,)]


def test_reset_drops_schemas(conn, schema):
    conn.execute(f"create schema {schema}")
    conn.commit()
    reset(conn, [schema])
    assert rows(conn, f"select count(*) from pg_namespace where nspname = '{schema}'") == [(0,)]


def test_same_content_under_new_name_is_skipped(conn, schema, csv):
    text = "event_id,op,id,status\nE1,c,1,placed\n"
    assert load_cdc_file(conn, csv("b1/o.csv", text), "cdc_orders", schema) == 1
    assert load_cdc_file(conn, csv("b2/o.csv", text), "cdc_orders", schema) == 0
    assert rows(conn, f"select count(*) from {schema}.cdc_orders") == [(1,)]


def test_load_landing_loads_and_moves_files(conn, schema, tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "cdc_orders.csv").write_text("event_id,op,id,status\nE1,c,1,placed\n", newline="")
    (landing / "cdc_payments.csv").write_text("event_id,op,id,amount\nP1,c,1,10\n", newline="")
    (landing / "customers.csv").write_text("id,name\n1,a\n", newline="")
    (landing / "notes.txt").write_text("not a csv")

    loaded = load_landing(conn, landing, "batch_1", schema)

    assert loaded == {"cdc_orders.csv": 1, "cdc_payments.csv": 1, "customers.csv": 1}
    assert sorted(p.name for p in landing.glob("*.csv")) == []
    assert sorted(p.name for p in (landing / "processed" / "batch_1").iterdir()) == [
        "cdc_orders.csv", "cdc_payments.csv", "customers.csv"]
    assert (landing / "notes.txt").exists()
    assert rows(conn, f"select _source_file from {schema}.cdc_orders") == [("batch_1/cdc_orders.csv",)]
    assert rows(conn, f"select _export_file from {schema}.customers") == [("batch_1/customers.csv",)]


def test_load_landing_leaves_failed_and_unknown_files(conn, schema, tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "cdc_orders.csv").write_text("event_id,op,id,status\nE1,c,1,placed\n", newline="")
    (landing / "cdc_payments.csv").write_text("event_id,op,id\nP1,c,1,extra\n", newline="")
    (landing / "refunds.csv").write_text("id\n1\n", newline="")

    with pytest.raises(RuntimeError, match="cdc_payments.csv.*refunds.csv"):
        load_landing(conn, landing, "batch_1", schema)

    assert sorted(p.name for p in landing.glob("*.csv")) == ["cdc_payments.csv", "refunds.csv"]
    assert (landing / "processed" / "batch_1" / "cdc_orders.csv").exists()
    assert rows(conn, f"select count(*) from {schema}.cdc_orders") == [(1,)]


def test_load_landing_moves_already_loaded_file_without_reloading(conn, schema, tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    text = "event_id,op,id,status\nE1,c,1,placed\n"
    (landing / "cdc_orders.csv").write_text(text, newline="")
    load_landing(conn, landing, "batch_1", schema)
    (landing / "cdc_orders.csv").write_text(text, newline="")

    assert load_landing(conn, landing, "batch_1_again", schema) == {"cdc_orders.csv": 0}
    assert (landing / "processed" / "batch_1_again" / "cdc_orders.csv").exists()
    assert rows(conn, f"select count(*) from {schema}.cdc_orders") == [(1,)]
