# Automated Tests

The current test suite uses Python's standard-library `unittest` framework. No third-party test runner is required.

## Run tests

From the repository root, using the project's Python 3.12 environment:

```powershell
python -m unittest discover -s tests -v
```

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
