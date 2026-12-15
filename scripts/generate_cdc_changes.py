"""Generate a synthetic CDC batch for financial transactions, in AWS DMS S3-target CSV layout.

Reads data/source/financial_transactions.csv and writes
data/source/cdc/financial_transactions/<batch>.csv with the columns ``Op, change_seq, <transaction columns>``.

The batch exercises every path of the Iceberg merge (financial_lakehouse.cdc):
  * PENDING transactions settling as SUCCESS or FAILED (updates)
  * successful transactions reversed (deletes)
  * new transactions (inserts), some updated again in the same batch
  * an update followed by a delete of the same transaction in the same batch
  * a few deliberately invalid rows, which the merge job must quarantine

Rows are shuffled, because DMS does not keep transaction order in S3; change_seq gives the order. It
mimics AR_H_CHANGE_SEQ: a 14-digit timestamp followed by a 21-digit counter. All data is synthetic.

    python scripts/generate_cdc_changes.py [--batch-id 0001] [--seed 20261201]
"""

from __future__ import annotations

import argparse
import csv
import random
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

try:
    from .project_config import DATA_AS_OF_DATE, DATA_START_DATE
except ImportError:  # direct execution: python scripts/generate_cdc_changes.py
    from project_config import DATA_AS_OF_DATE, DATA_START_DATE

ROOT = Path(__file__).resolve().parents[1]
SOURCE_FILE = ROOT / "data" / "source" / "financial_transactions.csv"
OUTPUT_DIR = ROOT / "data" / "source" / "cdc" / "financial_transactions"

SETTLEMENTS = 40  # PENDING -> SUCCESS / FAILED
REVERSALS = 15  # SUCCESS -> deleted
NEW_TRANSACTIONS = 25  # inserts
INSERT_THEN_UPDATE = 5  # of the new transactions, updated again in the same batch
UPDATE_THEN_DELETE = 3  # existing PENDING transactions settled, then deleted, in the same batch


def load_transactions(path: Path = SOURCE_FILE) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def _sequence(batch_time: datetime, counter: int) -> str:
    return f"{batch_time:%Y%m%d%H%M%S}{counter:021d}"


def build_batch(
    columns: list[str], rows: list[dict[str, str]], seed: int, batch_time: datetime
) -> list[dict[str, str]]:
    """Return the change rows (in generation order, before shuffling)."""
    rng = random.Random(seed)
    pending = [r for r in rows if r["status"] == "PENDING"]
    success = [r for r in rows if r["status"] == "SUCCESS"]
    chosen_pending = rng.sample(pending, SETTLEMENTS + UPDATE_THEN_DELETE)
    settled, settle_then_delete = chosen_pending[:SETTLEMENTS], chosen_pending[SETTLEMENTS:]
    reversed_rows = rng.sample(success, REVERSALS)

    changes: list[tuple[str, dict[str, str]]] = []
    for row in settled:
        changes.append(("U", dict(row, status=rng.choice(["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"]))))
    for row in reversed_rows:
        changes.append(("D", dict(row)))

    next_number = max(int(r["transaction_id"][3:]) for r in rows) + 1
    window_days = (DATA_AS_OF_DATE - DATA_START_DATE).days
    for offset in range(NEW_TRANSACTIONS):
        template = rng.choice(success)
        new = dict(
            template,
            transaction_id=f"TXN{next_number + offset:08d}",
            amount_inr=str(Decimal(rng.randint(50000, 5000000)) / 100),
            transaction_date=(DATA_START_DATE + timedelta(days=rng.randint(0, window_days))).isoformat(),
            status="PENDING",
            created_at=batch_time.isoformat(timespec="seconds"),
        )
        changes.append(("I", new))
        if offset < INSERT_THEN_UPDATE:
            changes.append(("U", dict(new, status="SUCCESS")))
    for row in settle_then_delete:
        changes.append(("U", dict(row, status="SUCCESS")))
        changes.append(("D", dict(row, status="SUCCESS")))

    out = []
    for counter, (op, row) in enumerate(changes, start=1):
        out.append({"Op": op, "change_seq": _sequence(batch_time, counter), **{c: row[c] for c in columns}})

    # Invalid rows the merge must quarantine
    sample = dict(success[0])
    out.append({"Op": "X", "change_seq": _sequence(batch_time, len(out) + 1), **sample})
    out.append({"Op": "U", "change_seq": "", **sample})
    out.append(
        {
            "Op": "I",
            "change_seq": _sequence(batch_time, len(out) + 1),
            **dict(sample, transaction_id="TXN99999999", investor_id=""),
        }
    )
    return out


def write_batch(changes: list[dict[str, str]], columns: list[str], path: Path, seed: int) -> None:
    shuffled = list(changes)
    random.Random(seed + 1).shuffle(shuffled)  # DMS files are not in change order
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["Op", "change_seq", *columns])
        writer.writeheader()
        writer.writerows(shuffled)


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--batch-id", default="0001")
    parser.add_argument("--seed", type=int, default=20261201)
    args = parser.parse_args(argv)

    columns, rows = load_transactions()
    batch_time = datetime.combine(DATA_AS_OF_DATE + timedelta(days=1), datetime.min.time()).replace(hour=9)
    changes = build_batch(columns, rows, args.seed, batch_time)
    output = OUTPUT_DIR / f"batch_{args.batch_id}.csv"
    write_batch(changes, columns, output, args.seed)
    print("CDC change rows:", len(changes), dict(Counter(c["Op"] for c in changes)))
    print("Output file:", output)
    return output


if __name__ == "__main__":
    main()
