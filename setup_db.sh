#!/bin/bash
set -e
cd "$(dirname "$0")"

pip install duckdb  # if not installed
python3 csv_to_parquet.py
echo "Done. Run: python3 filter.py --summary"
