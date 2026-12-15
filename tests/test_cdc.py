"""CDC: batch validation and ordering (local Spark) and the Iceberg MERGE (needs the Iceberg runtime)."""

from __future__ import annotations

import csv
import datetime as dt
import glob
import itertools
from decimal import Decimal
from pathlib import Path

import pytest

from financial_lakehouse import cdc, jobs

pytestmark = pytest.mark.spark

COLUMNS = ["transaction_id", "investor_id", "amc_id", "scheme_id", "amount_inr", "transaction_date", "status"]
_table_ids = itertools.count(1)


def change(op, seq, transaction_id="TXN1", amount="100.00", status="SUCCESS", investor="INV00001"):
    return {
        "Op": op,
        "change_seq": seq,
        "transaction_id": transaction_id,
        "investor_id": investor,
        "amc_id": "BHARAT_GROWTH_AMC",
        "scheme_id": "SCH001",
        "amount_inr": amount,
        "transaction_date": "2026-01-15",
        "status": status,
    }


def frame(spark, rows):
    header = ["Op", "change_seq", *COLUMNS]
    return spark.createDataFrame(
        [tuple(r[c] for c in header) for r in rows], ", ".join(f"`{c}` string" for c in header)
    )


# --- validation and ordering (no Iceberg) -----------------------------------------------------------


def test_latest_change_per_key_wins_regardless_of_file_order(spark):
    rows = [
        change("U", "3", status="FAILED"),
        change("I", "1", status="PENDING"),
        change("U", "2", status="SUCCESS"),
        change("D", "5", "TXN2"),
        change("I", "4", "TXN2"),
    ]
    prepared = cdc.prepare_changes(frame(spark, rows), COLUMNS)
    latest = {r.transaction_id: (r._op, r._change_seq, r.status) for r in prepared.latest.collect()}
    assert latest == {"TXN1": ("U", Decimal(3), "FAILED"), "TXN2": ("D", Decimal(5), "SUCCESS")}
    assert (prepared.total, prepared.rejected_count) == (5, 0)


def test_sequence_compares_numerically_at_dms_length(spark):
    """AR_H_CHANGE_SEQ values are 35-digit strings; they must not overflow or compare as text."""
    low, high = "2026112809000000000000000000000000009", "2026112809000000000000000000000000010"
    prepared = cdc.prepare_changes(
        frame(spark, [change("U", high, status="NEW"), change("U", low, status="OLD")]), COLUMNS
    )
    row = prepared.latest.first()
    assert (row.status, row._change_seq) == ("NEW", Decimal(high))


def test_values_are_typed_with_the_silver_rules(spark):
    prepared = cdc.prepare_changes(frame(spark, [change(" u ", "7", " TXN1 ", amount="10.005")]), COLUMNS)
    row = prepared.latest.first()
    assert (row._op, row.transaction_id, row.amount_inr, row.transaction_date) == (
        "U",
        "TXN1",
        Decimal("10.01"),
        dt.date(2026, 1, 15),
    )


def test_invalid_changes_are_rejected_with_a_reason(spark):
    rows = [
        change("X", "1", "TXN1"),
        change(None, "2", "TXN2"),
        change("U", "", "TXN3"),
        change("U", "abc", "TXN4"),
        change("I", "5", ""),
        change("I", "6", "TXN6", investor=""),
        change("U", "7", "TXN7", amount="not-a-number"),
        change("D", "8", "TXN8", investor="", amount=""),  # a delete only needs its key
        change("I", "9", "TXN9"),
    ]
    prepared = cdc.prepare_changes(frame(spark, rows), COLUMNS)
    reasons = {r.transaction_id: r.reject_reason for r in prepared.rejected.collect()}
    assert reasons == {
        "TXN1": "unknown operation",
        "TXN2": "unknown operation",
        "TXN3": "missing or non-numeric change sequence",
        "TXN4": "missing or non-numeric change sequence",
        "": "missing transaction_id",
        "TXN6": "incomplete insert or update",
        "TXN7": "incomplete insert or update",
    }
    assert sorted(r.transaction_id for r in prepared.latest.collect()) == ["TXN8", "TXN9"]


def test_change_file_must_have_every_table_column(spark):
    df = frame(spark, [change("I", "1")]).drop("status")
    with pytest.raises(ValueError, match="status"):
        cdc.prepare_changes(df, COLUMNS)


def test_merge_statement_guards_against_older_changes():
    sql = cdc.merge_statement("cat.db.t", "_v", ["transaction_id", "status"])
    assert sql.count("s._change_seq > t.change_seq") == 2
    assert "t.is_deleted = true" in sql
    assert "t.`status` = s.`status`" in sql
    assert "t.`transaction_id` = s.`transaction_id`" in sql.splitlines()[2]  # the ON clause; keys are never updated
    assert "VALUES (s.`transaction_id`, s.`status`, s._op = 'D', s._op, s._change_seq, current_timestamp())" in sql


def test_generated_batch_has_the_documented_mix(tmp_path, monkeypatch):
    import generate_cdc_changes as generator

    columns, rows = COLUMNS + ["created_at"], []
    for i in range(1, 201):
        status = "PENDING" if i % 4 == 0 else "SUCCESS"
        rows.append(
            dict(zip(columns, [f"TXN{i:08d}", "INV1", "A", "S", "10.00", "2026-01-01", status, "x"], strict=True))
        )
    changes = generator.build_batch(columns, rows, seed=1, batch_time=dt.datetime(2026, 11, 28, 9))
    ops = [c["Op"] for c in changes]
    assert len(changes) == 94
    assert (ops.count("I"), ops.count("U"), ops.count("D"), ops.count("X")) == (26, 49, 18, 1)
    sequences = [c["change_seq"] for c in changes if c["change_seq"]]
    assert all(len(s) == 35 and s.isdigit() for s in sequences)
    assert len(set(sequences)) == len(sequences)
    out = tmp_path / "batch.csv"
    generator.write_batch(changes, columns, out, seed=1)
    with out.open(encoding="utf-8") as handle:
        written = list(csv.DictReader(handle))
    assert [c["change_seq"] for c in written] != [c["change_seq"] for c in changes]  # shuffled like DMS output
    assert sorted(map(str, written)) == sorted(map(str, changes))


# --- Iceberg MERGE ----------------------------------------------------------------------------------


def silver_frame(spark, ids, status="SUCCESS"):
    rows = [
        (t, "INV00001", "BHARAT_GROWTH_AMC", "SCH001", Decimal("100.00"), dt.date(2026, 1, 15), status) for t in ids
    ]
    return spark.createDataFrame(
        rows,
        "transaction_id string, investor_id string, amc_id string, scheme_id string, "
        "amount_inr decimal(18,2), transaction_date date, status string",
    )


@pytest.fixture
def table(iceberg):
    name = f"local.db.transactions_{next(_table_ids)}"
    cdc.create_table(iceberg, name, silver_frame(iceberg, ["TXN1", "TXN2", "TXN3"], status="PENDING"))
    return name


def state(spark, table):
    return {
        r.transaction_id: (r.status, r.is_deleted, r.last_op, int(r.change_seq)) for r in spark.table(table).collect()
    }


def apply(spark, table, rows):
    return cdc.apply_changes(spark, table, cdc.prepare_changes(frame(spark, rows), COLUMNS))


@pytest.mark.iceberg
def test_initial_load_creates_a_partitioned_v2_table(iceberg, table):
    assert state(iceberg, table) == {t: ("PENDING", False, "L", 0) for t in ("TXN1", "TXN2", "TXN3")}
    properties = {r.key: r.value for r in iceberg.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert properties.get("format-version") == "2"
    partition_fields = [r for r in iceberg.sql(f"DESCRIBE TABLE {table}").collect() if "months" in str(r)]
    assert partition_fields, "expected a months(transaction_date) partition"


@pytest.mark.iceberg
def test_inserts_updates_and_soft_deletes(iceberg, table):
    summary = apply(
        iceberg,
        table,
        [change("U", "10", "TXN1", status="SUCCESS"), change("D", "11", "TXN2"), change("I", "12", "TXN4")],
    )
    assert state(iceberg, table) == {
        "TXN1": ("SUCCESS", False, "U", 10),
        "TXN2": ("PENDING", True, "D", 11),
        "TXN3": ("PENDING", False, "L", 0),
        "TXN4": ("SUCCESS", False, "I", 12),
    }
    assert summary == {
        "changes_read": 3,
        "changes_rejected": 0,
        "keys_in_batch": 3,
        "inserts": 1,
        "updates": 1,
        "deletes": 1,
        "ignored_as_older": 0,
        "active_rows": 3,
        "deleted_rows": 1,
    }


@pytest.mark.iceberg
def test_replaying_a_batch_changes_nothing(iceberg, table):
    batch = [change("U", "10", "TXN1", status="SUCCESS"), change("D", "11", "TXN2")]
    apply(iceberg, table, batch)
    before = state(iceberg, table)
    summary = apply(iceberg, table, batch)
    assert state(iceberg, table) == before
    assert summary["ignored_as_older"] == 2


@pytest.mark.iceberg
def test_an_older_batch_arriving_late_cannot_roll_back(iceberg, table):
    apply(iceberg, table, [change("U", "20", "TXN1", status="FAILED"), change("D", "21", "TXN2")])
    summary = apply(iceberg, table, [change("U", "15", "TXN1", status="SUCCESS"), change("U", "16", "TXN2")])
    assert state(iceberg, table)["TXN1"] == ("FAILED", False, "U", 20)
    assert state(iceberg, table)["TXN2"][1:] == (True, "D", 21)  # still deleted
    assert summary["ignored_as_older"] == 2


@pytest.mark.iceberg
def test_delete_before_insert_leaves_a_tombstone(iceberg, table):
    apply(iceberg, table, [change("D", "30", "TXN9")])
    apply(iceberg, table, [change("I", "29", "TXN9")])  # the insert was older than the delete
    assert state(iceberg, table)["TXN9"][1:] == (True, "D", 30)


@pytest.mark.iceberg
def test_update_after_delete_with_a_newer_sequence_restores_the_row(iceberg, table):
    apply(iceberg, table, [change("D", "40", "TXN3")])
    apply(iceberg, table, [change("U", "41", "TXN3", status="SUCCESS")])
    assert state(iceberg, table)["TXN3"] == ("SUCCESS", False, "U", 41)


def _write_changes(path: Path, rows) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["Op", "change_seq", *COLUMNS])
        writer.writeheader()
        writer.writerows(rows)
    return path


@pytest.mark.iceberg
def test_job_quarantines_invalid_rows_and_stops_without_merging(iceberg, tmp_path):
    name = f"local.db.job_{next(_table_ids)}"
    silver = tmp_path / "silver"
    silver_frame(iceberg, ["TXN1", "TXN2"], status="PENDING").write.parquet(str(silver))
    base = ["--JOB_NAME", "cdc", "--table", name]
    assert jobs.run_cdc_merge([*base, "--mode", "initial_load", "--silver_path", str(silver)])["rows"] == 2
    with pytest.raises(Exception, match="already exists"):
        jobs.run_cdc_merge([*base, "--mode", "initial_load", "--silver_path", str(silver)])

    changes = _write_changes(
        tmp_path / "changes" / "batch.csv", [change("U", "5", "TXN1", status="SUCCESS"), change("X", "6", "TXN2")]
    )
    quarantine = tmp_path / "quarantine"
    apply_args = [
        *base,
        "--mode",
        "apply_changes",
        "--changes_path",
        str(changes),
        "--quarantine_path",
        str(quarantine),
    ]
    snapshots = iceberg.sql(f"SELECT * FROM {name}.snapshots").count()
    with pytest.raises(jobs.RejectedChangesError, match="1 invalid change rows"):
        jobs.run_cdc_merge(apply_args)
    assert iceberg.sql(f"SELECT * FROM {name}.snapshots").count() == snapshots  # table untouched
    files = glob.glob(f"{quarantine}/run_timestamp=*/*.csv")
    with open(files[0], encoding="utf-8") as handle:
        assert [r["reject_reason"] for r in csv.DictReader(handle)] == ["unknown operation"]

    summary = jobs.run_cdc_merge([*apply_args, "--max_rejected", "1"])
    assert (summary["updates"], summary["changes_rejected"], summary["active_rows"]) == (1, 1, 2)
    assert state(iceberg, name)["TXN1"][:1] == ("SUCCESS",)


@pytest.mark.iceberg
@pytest.mark.e2e
def test_generated_batch_on_the_full_dataset(iceberg, full_dataset, tmp_path):
    """Bronze -> Silver -> Iceberg initial load -> the generated DMS-style batch (scripts/generate_cdc_changes.py)."""
    batch = full_dataset / "cdc" / "financial_transactions" / "batch_0001.csv"
    if not batch.exists():
        pytest.skip("run scripts/generate_cdc_changes.py first")
    silver = tmp_path / "silver"
    jobs.run_bronze_to_silver(
        "financial_transactions",
        [
            "--JOB_NAME",
            "e2e",
            "--source_path",
            str(full_dataset / "financial_transactions.csv"),
            "--target_path",
            str(silver),
        ],
    )
    name = f"local.db.e2e_{next(_table_ids)}"
    base = ["--JOB_NAME", "e2e", "--table", name]
    jobs.run_cdc_merge([*base, "--mode", "initial_load", "--silver_path", str(silver)])
    summary = jobs.run_cdc_merge(
        [
            *base,
            "--mode",
            "apply_changes",
            "--changes_path",
            str(batch),
            "--quarantine_path",
            str(tmp_path / "q"),
            "--max_rejected",
            "3",
        ]
    )
    assert summary == {
        "mode": "apply_changes",
        "table": name,
        "changes_read": 94,
        "changes_rejected": 3,
        "keys_in_batch": 83,
        "inserts": 20,
        "updates": 45,
        "deletes": 18,
        "ignored_as_older": 0,
        "active_rows": 10007,
        "deleted_rows": 18,
    }
