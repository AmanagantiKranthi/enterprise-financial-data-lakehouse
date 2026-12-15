"""Reusable PySpark logic for the financial data lakehouse.

The AWS Glue job scripts in ``src/glue/`` are thin entrypoints: they read job
parameters and call the functions in this package, so the same transformation
and data-quality rules run in Glue, in local Spark and in the test suite.
"""

__version__ = "1.1.0"
