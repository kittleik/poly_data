#!/usr/bin/env python3
"""Convert orderFilled.csv and markets.csv to Parquet via DuckDB.

Partitions orders by month (YYYY-MM). Supports incremental updates by tracking
the last converted timestamp in parquet/state.json.

IMPORTANT: orderFilled.csv is READ ONLY — parallel_sync.py may still be writing to it.
"""

import json
import os
import sys
import time

import duckdb

DATA_DIR = os.path.dirname(os.path.abspath(__file__))
ORDER_FILE = os.path.join(DATA_DIR, "goldsky", "orderFilled.csv")
MARKETS_FILE = os.path.join(DATA_DIR, "markets.csv")
PARQUET_DIR = os.path.join(DATA_DIR, "parquet")
ORDERS_DIR = os.path.join(PARQUET_DIR, "orders")
MARKETS_PARQUET = os.path.join(PARQUET_DIR, "markets.parquet")
STATE_FILE = os.path.join(PARQUET_DIR, "state.json")

COLUMNS = [
    "timestamp", "maker", "makerAssetId", "makerAmountFilled",
    "taker", "takerAssetId", "takerAmountFilled", "transactionHash"
]

COLUMN_TYPES = {
    "timestamp": "BIGINT",
    "maker": "VARCHAR",
    "makerAssetId": "VARCHAR",
    "makerAmountFilled": "BIGINT",
    "taker": "VARCHAR",
    "takerAssetId": "VARCHAR",
    "takerAmountFilled": "BIGINT",
    "transactionHash": "VARCHAR",
}


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {"last_timestamp": 0, "rows_converted": 0}


def save_state(state):
    os.makedirs(PARQUET_DIR, exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def convert_markets(con):
    """Convert markets.csv → markets.parquet."""
    print(f"Converting markets.csv → {MARKETS_PARQUET}")
    if not os.path.exists(MARKETS_FILE):
        print(f"  WARNING: {MARKETS_FILE} not found, skipping.")
        return
    con.execute(f"""
        COPY (SELECT * FROM read_csv_auto('{MARKETS_FILE}', all_varchar=true))
        TO '{MARKETS_PARQUET}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    cnt = con.execute(f"SELECT count(*) FROM '{MARKETS_PARQUET}'").fetchone()[0]
    print(f"  Done: {cnt:,} markets")


def convert_orders(con, state, until_ts=None):
    """Convert orderFilled.csv → partitioned parquet files by month."""
    if not os.path.exists(ORDER_FILE):
        print(f"ERROR: {ORDER_FILE} not found")
        sys.exit(1)

    last_ts = state.get("last_timestamp", 0)
    mode = "incremental" if last_ts > 0 else "full"
    print(f"Converting orders ({mode}, last_ts={last_ts})")

    os.makedirs(ORDERS_DIR, exist_ok=True)

    # Build column definitions for read_csv
    col_names = ", ".join(f"'{c}'" for c in COLUMNS)
    col_types = ", ".join(f"'{c}': '{t}'" for c, t in COLUMN_TYPES.items())

    # The CSV has a header row — skip it with header=true
    # For incremental: filter rows where timestamp > last_ts
    clauses = []
    if last_ts > 0:
        clauses.append(f"timestamp > {last_ts}")
    if until_ts:
        clauses.append(f"timestamp <= {until_ts}")
    where_clause = "WHERE " + " AND ".join(clauses) if clauses else ""

    # We process month by month via a COPY with PARTITION_BY
    # DuckDB handles this efficiently with streaming
    start = time.time()

    # First, let's count to show progress (quick scan)
    print("  Scanning row count (this may take a while for 78GB)...")
    try:
        count_result = con.execute(f"""
            SELECT count(*), max(timestamp), min(timestamp)
            FROM read_csv('{ORDER_FILE}',
                columns={{{col_types}}},
                header=true,
                auto_detect=false
            )
            {where_clause}
        """).fetchone()
        total_rows = count_result[0]
        max_ts = count_result[1]
        min_ts = count_result[2]
        print(f"  Rows to convert: {total_rows:,} (ts range: {min_ts} → {max_ts})")
    except Exception as e:
        print(f"  Count scan failed ({e}), proceeding without count...")
        total_rows = None
        max_ts = None

    # Convert using COPY with partitioning by month
    print("  Writing partitioned parquet files...")
    con.execute(f"""
        COPY (
            SELECT *,
                   strftime(to_timestamp(timestamp), '%Y-%m') AS month
            FROM read_csv('{ORDER_FILE}',
                columns={{{col_types}}},
                header=true,
                auto_detect=false
            )
            {where_clause}
        )
        TO '{ORDERS_DIR}' (
            FORMAT PARQUET,
            PARTITION_BY (month),
            COMPRESSION ZSTD,
            OVERWRITE_OR_IGNORE
        )
    """)

    elapsed = time.time() - start
    print(f"  Done in {elapsed:.1f}s")

    # Update state
    if max_ts is not None:
        state["last_timestamp"] = max_ts
    if total_rows is not None:
        state["rows_converted"] = state.get("rows_converted", 0) + total_rows
    save_state(state)

    # Show partition summary
    partitions = sorted(os.listdir(ORDERS_DIR)) if os.path.isdir(ORDERS_DIR) else []
    print(f"  Partitions: {len(partitions)}")
    for p in partitions[:5]:
        print(f"    {p}")
    if len(partitions) > 5:
        print(f"    ... and {len(partitions)-5} more")


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--until-ts", type=int, default=None, help="Only convert rows up to this timestamp")
    args = parser.parse_args()

    print("=== DuckDB Parquet Converter ===")
    print(f"DuckDB version: {duckdb.__version__}")
    if args.until_ts:
        print(f"  Limiting to timestamp <= {args.until_ts}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")
    con.execute("SET threads=4")

    state = load_state()

    convert_markets(con)
    convert_orders(con, state, until_ts=args.until_ts)

    con.close()
    print("\n✓ Conversion complete")
    print(f"  State saved to {STATE_FILE}")
    print(f"  Run: python3 filter.py --summary")


if __name__ == "__main__":
    main()
