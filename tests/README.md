# Automated Tests

There are two suites, and CI runs both on every push and pull request:

- `test_generators.py` and `test_kyc_compliance.py` use Python's standard-library `unittest` and need no third-party packages;
- `test_silver.py`, `test_quality.py`, `test_jobs.py` and `test_cdc.py` use `pytest` with local Spark (PySpark 3.5.8, Java 17 or later). They cover the Glue job logic, the 52 data-quality rules, end-to-end runs on the full synthetic snapshot and the Iceberg CDC merge. The Iceberg tests need `ICEBERG_SPARK_PACKAGE`, which CI sets.

## Run tests

From the repository root:

```powershell
python -m unittest discover -s tests -v
pip install -e ".[dev]"
python -m pytest
```

The end-to-end tests use the generated files in `data/source/`; run the generators first, or they are skipped.

## Current coverage

- Investor onboarding generator creates 10,000 records with the expected schema and sequential investor IDs.
- Investor generator is reproducible with a fixed random seed.
- Investor validation rejects duplicate synthetic PAN-like identifiers.
- Investor CSV writer produces a header and all 10,000 records.
- Transaction distribution totals and expected category/status counts.
- Generated transaction dates stay within the shared NAV coverage window.
- Positive transaction amount generation and two-decimal precision.
- Transaction-to-folio relationship validation rejects an invalid folio reference.
- Folio record counts, unique IDs, investor coverage, and all AMC–scheme combinations.
- Folio generator reproducibility with a fixed random seed.
- Folio validation rejects duplicate folio IDs.
- NAV business dates are weekdays and match the configured 261-date range.
- NAV generation produces unique IDs, positive values, and INR currency.
- NAV validation rejects a non-positive NAV value.

## Scope

These are local Python generator tests. They do **not** execute AWS Glue jobs, Athena queries, or Power BI refreshes. AWS service validation evidence is documented separately in the root README.
