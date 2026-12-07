"""Idempotent workspace setup: schemas, landing volume and ops tables.

Run as a Databricks job task or locally against a workspace:
    python jobs/setup.py --catalog workspace --schema-prefix trm_colcap
"""

import sys

from lakehouse.cli import main

if __name__ == "__main__":
    sys.exit(main(["setup", *sys.argv[1:]]))
