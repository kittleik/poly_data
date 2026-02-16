#!/usr/bin/env python3
"""Polymarket orderFilled data filter — queries Parquet files via DuckDB.

Falls back to awk-based CSV scanning if parquet files don't exist yet.
"""

import argparse
import os
import sys
import time
from datetime import datetime, timezone

import duckdb

DATA_DIR = os.path.dirname(os.path.abspath(__file__))
PARQUET_DIR = os.path.join(DATA_DIR, "parquet")
ORDERS_DIR = os.path.join(PARQUET_DIR, "orders")
MARKETS_PARQUET = os.path.join(PARQUET_DIR, "markets.parquet")
FILTERED_DIR = os.path.join(DATA_DIR, "filtered")

# Legacy CSV paths (for fallback)
ORDER_FILE = os.path.join(DATA_DIR, "goldsky", "orderFilled.csv")
MARKETS_FILE = os.path.join(DATA_DIR, "markets.csv")


def parquet_available():
    """Check if parquet files exist."""
    return os.path.isdir(ORDERS_DIR) and len(os.listdir(ORDERS_DIR)) > 0


def run_filter(args):
    if not parquet_available():
        print("Parquet files not found. Run csv_to_parquet.py first.", file=sys.stderr)
        print("  python3 csv_to_parquet.py", file=sys.stderr)
        sys.exit(1)

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    start_time = time.time()

    # Build the query
    orders_glob = os.path.join(ORDERS_DIR, "**/*.parquet")
    conditions = []
    params = []

    if args.date_from:
        ts = int(datetime.strptime(args.date_from, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
        conditions.append("o.timestamp >= ?")
        params.append(ts)

    if args.date_to:
        ts = int(datetime.strptime(args.date_to, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
        conditions.append("o.timestamp < ?")
        params.append(ts)

    if args.min_usd:
        threshold = int(args.min_usd * 1e6)
        conditions.append(
            f"((o.makerAssetId = '0' AND o.makerAmountFilled >= {threshold}) OR "
            f"(o.takerAssetId = '0' AND o.takerAmountFilled >= {threshold}))"
        )

    if args.token:
        conditions.append("(o.makerAssetId = ? OR o.takerAssetId = ?)")
        params.extend([args.token, args.token])

    # For --search, join with markets
    join_clause = ""
    if args.search:
        if not os.path.exists(MARKETS_PARQUET):
            print(f"ERROR: {MARKETS_PARQUET} not found. Run csv_to_parquet.py first.", file=sys.stderr)
            sys.exit(1)
        # Create a view of matching token IDs
        search_pattern = f"%{args.search}%"
        con.execute(f"""
            CREATE TEMP TABLE search_tokens AS
            SELECT DISTINCT token FROM (
                SELECT token1 AS token FROM '{MARKETS_PARQUET}' WHERE question ILIKE ?
                UNION ALL
                SELECT token2 AS token FROM '{MARKETS_PARQUET}' WHERE question ILIKE ?
            ) WHERE token IS NOT NULL AND token != ''
        """, [search_pattern, search_pattern])

        token_count = con.execute("SELECT count(*) FROM search_tokens").fetchone()[0]
        market_count = con.execute(f"""
            SELECT count(DISTINCT question) FROM '{MARKETS_PARQUET}' WHERE question ILIKE ?
        """, [search_pattern]).fetchone()[0]
        print(f"Found {token_count} token IDs matching '{args.search}' ({market_count} markets)", file=sys.stderr)

        if token_count == 0:
            print("No markets match that search.", file=sys.stderr)
            return

        conditions.append(
            "(o.makerAssetId IN (SELECT token FROM search_tokens) OR "
            "o.takerAssetId IN (SELECT token FROM search_tokens))"
        )

    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""

    # USD amount expression
    usd_expr = """
        CASE
            WHEN o.makerAssetId = '0' THEN o.makerAmountFilled / 1e6
            WHEN o.takerAssetId = '0' THEN o.takerAmountFilled / 1e6
            ELSE 0
        END
    """

    # Token ID expression (non-USDC token)
    token_expr = """
        CASE
            WHEN o.makerAssetId != '0' THEN o.makerAssetId
            WHEN o.takerAssetId != '0' THEN o.takerAssetId
            ELSE ''
        END
    """

    if args.summary or args.top_markets:
        # Summary mode
        print(f"Querying parquet files...", file=sys.stderr)

        # Get basic stats
        stats_sql = f"""
            SELECT count(*),
                   sum({usd_expr}),
                   min(o.timestamp),
                   max(o.timestamp)
            FROM '{orders_glob}' o
            {where_clause}
        """
        row = con.execute(stats_sql, params).fetchone()
        count, total_usd, min_ts, max_ts = row

        # Get market volumes
        n = args.top_markets or 10
        if os.path.exists(MARKETS_PARQUET):
            market_sql = f"""
                WITH order_tokens AS (
                    SELECT {token_expr} AS token_id,
                           {usd_expr} AS usd_amount
                    FROM '{orders_glob}' o
                    {where_clause}
                ),
                market_lookup AS (
                    SELECT token1 AS token, question FROM '{MARKETS_PARQUET}'
                    UNION ALL
                    SELECT token2 AS token, question FROM '{MARKETS_PARQUET}'
                )
                SELECT COALESCE(m.question, ot.token_id) AS market,
                       sum(ot.usd_amount) AS volume
                FROM order_tokens ot
                LEFT JOIN market_lookup m ON ot.token_id = m.token
                GROUP BY market
                ORDER BY volume DESC
                LIMIT {n}
            """
            top_markets = con.execute(market_sql, params).fetchall()
        else:
            top_markets = []

        elapsed = time.time() - start_time

        print(f"\n{'='*60}", file=sys.stderr)
        print(f"Results:", file=sys.stderr)
        print(f"  Rows:       {count:,}", file=sys.stderr)
        print(f"  USD Volume: ${total_usd:,.2f}" if total_usd else "  USD Volume: $0.00", file=sys.stderr)
        if count and count > 0:
            print(f"  Date Range: {datetime.fromtimestamp(min_ts, tz=timezone.utc).strftime('%Y-%m-%d')} → {datetime.fromtimestamp(max_ts, tz=timezone.utc).strftime('%Y-%m-%d')}", file=sys.stderr)

        if top_markets:
            unique_markets = con.execute(f"""
                WITH order_tokens AS (
                    SELECT {token_expr} AS token_id
                    FROM '{orders_glob}' o
                    {where_clause}
                ),
                market_lookup AS (
                    SELECT token1 AS token, question FROM '{MARKETS_PARQUET}'
                    UNION ALL
                    SELECT token2 AS token, question FROM '{MARKETS_PARQUET}'
                )
                SELECT count(DISTINCT COALESCE(m.question, ot.token_id))
                FROM order_tokens ot
                LEFT JOIN market_lookup m ON ot.token_id = m.token
            """, params).fetchone()[0]
            print(f"  Unique Markets: {unique_markets:,}", file=sys.stderr)

            print(f"\n  Top {len(top_markets)} Markets by Volume:", file=sys.stderr)
            for i, (q, vol) in enumerate(top_markets, 1):
                label = q if len(q) < 70 else q[:67] + "..."
                print(f"    {i:>3}. ${vol:>14,.2f}  {label}", file=sys.stderr)

        print(f"\n  Time: {elapsed:.1f}s", file=sys.stderr)

        # Write top markets CSV if requested
        if args.top_markets and args.output:
            out_path = args.output
            if not os.path.isabs(out_path):
                out_path = os.path.join(FILTERED_DIR, out_path)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            with open(out_path, "w") as f:
                f.write("rank,volume_usd,market\n")
                for i, (q, vol) in enumerate(top_markets, 1):
                    q_escaped = q.replace('"', '""')
                    f.write(f'{i},{vol:.2f},"{q_escaped}"\n')
            print(f"  Written to {out_path}", file=sys.stderr)

    else:
        # Output mode — write filtered rows to CSV
        out_path = args.output
        if not os.path.isabs(out_path):
            out_path = os.path.join(FILTERED_DIR, out_path)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)

        select_sql = f"""
            SELECT o.timestamp, o.maker, o.makerAssetId, o.makerAmountFilled,
                   o.taker, o.takerAssetId, o.takerAmountFilled, o.transactionHash
            FROM '{orders_glob}' o
            {where_clause}
            ORDER BY o.timestamp
        """

        con.execute(f"""
            COPY ({select_sql}) TO '{out_path}' (HEADER, DELIMITER ',')
        """, params)

        # Get stats
        count_sql = f"SELECT count(*), sum({usd_expr}) FROM '{orders_glob}' o {where_clause}"
        row = con.execute(count_sql, params).fetchone()
        count, total_usd = row

        elapsed = time.time() - start_time
        size = os.path.getsize(out_path)
        unit = "KB" if size < 1e6 else "MB" if size < 1e9 else "GB"
        divisor = 1e3 if size < 1e6 else 1e6 if size < 1e9 else 1e9

        print(f"\nDone: {count:,} rows, ${total_usd:,.2f} USD volume, {elapsed:.1f}s", file=sys.stderr)
        print(f"  Output: {out_path} ({size/divisor:.1f} {unit})", file=sys.stderr)

    con.close()


def main():
    parser = argparse.ArgumentParser(description="Filter Polymarket orderFilled data (DuckDB/Parquet)")
    parser.add_argument("--search", "-s", help="Filter by market keyword (searches question text)")
    parser.add_argument("--from", dest="date_from", help="Start date (YYYY-MM-DD, inclusive)")
    parser.add_argument("--to", dest="date_to", help="End date (YYYY-MM-DD, exclusive)")
    parser.add_argument("--min-usd", type=float, help="Minimum USD value per order")
    parser.add_argument("--token", help="Filter by specific token/asset ID")
    parser.add_argument("--output", "-o", help="Output CSV filename (saved to filtered/ dir)")
    parser.add_argument("--summary", action="store_true", help="Show stats only, don't output rows")
    parser.add_argument("--top-markets", type=int, metavar="N", help="Show top N markets by volume")
    args = parser.parse_args()

    if not args.summary and not args.top_markets and not args.output:
        parser.error("Specify -o OUTPUT, --summary, or --top-markets")

    run_filter(args)


if __name__ == "__main__":
    main()
