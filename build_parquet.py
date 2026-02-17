#!/usr/bin/env python3
"""Convert raw CSVs to partitioned Parquet using DuckDB."""

import duckdb
import os
import json
import time

DATA_DIR = '/home/node/.openclaw/workspace/poly_data'
PARQUET_DIR = f'{DATA_DIR}/parquet'

def build_orders_parquet():
    """Convert orderFilled.csv → partitioned Parquet by month."""
    print("📦 Converting orderFilled.csv → Parquet (partitioned by month)...")
    print("   This is 111GB — will take a few minutes with 32GB RAM...")
    
    os.makedirs(f'{PARQUET_DIR}/orders', exist_ok=True)
    
    con = duckdb.connect()
    con.sql("SET memory_limit='24GB'")
    con.sql("SET threads=6")
    
    t0 = time.time()
    
    # Clean old output
    import shutil
    if os.path.exists(f'{PARQUET_DIR}/orders'):
        shutil.rmtree(f'{PARQUET_DIR}/orders')
    os.makedirs(f'{PARQUET_DIR}/orders', exist_ok=True)
    
    # Read CSV as all varchar, filter bad rows, then cast
    con.sql(f"""
        COPY (
            SELECT 
                CAST(timestamp AS BIGINT) as timestamp,
                maker,
                makerAssetId,
                CAST(makerAmountFilled AS BIGINT) as makerAmountFilled,
                taker,
                takerAssetId,
                CAST(takerAmountFilled AS BIGINT) as takerAmountFilled,
                transactionHash,
                strftime(to_timestamp(CAST(timestamp AS BIGINT)), '%Y-%m') as month
            FROM read_csv('{DATA_DIR}/goldsky/orderFilled.csv', 
                all_varchar=true, header=true, ignore_errors=true, 
                strict_mode=false, null_padding=true, quote='', escape='')
            WHERE TRY_CAST(timestamp AS BIGINT) IS NOT NULL
              AND TRY_CAST(makerAmountFilled AS BIGINT) IS NOT NULL
              AND TRY_CAST(takerAmountFilled AS BIGINT) IS NOT NULL
              AND length(transactionHash) > 10
        ) TO '{PARQUET_DIR}/orders' 
        (FORMAT PARQUET, PARTITION_BY (month), COMPRESSION zstd, ROW_GROUP_SIZE 1000000)
    """)
    
    elapsed = time.time() - t0
    
    # Count total rows
    row_count = con.sql(f"SELECT count(*) FROM read_parquet('{PARQUET_DIR}/orders/**/*.parquet')").fetchone()[0]
    
    # Check size
    total_size = 0
    for root, dirs, files in os.walk(f'{PARQUET_DIR}/orders'):
        for f in files:
            total_size += os.path.getsize(os.path.join(root, f))
    
    print(f"✅ Orders: {row_count:,} rows → {total_size/(1024**3):.1f} GB Parquet in {elapsed:.0f}s")
    
    # Save state
    last_ts = con.sql(f"SELECT max(timestamp) FROM read_parquet('{PARQUET_DIR}/orders/**/*.parquet')").fetchone()[0]
    state = {'last_converted_timestamp': last_ts, 'total_rows': row_count, 'converted_at': time.strftime('%Y-%m-%dT%H:%M:%SZ')}
    with open(f'{PARQUET_DIR}/state.json', 'w') as f:
        json.dump(state, f, indent=2)
    
    con.close()
    return row_count


def build_markets_parquet():
    """Convert markets.csv → single Parquet file."""
    print("📦 Converting markets.csv → Parquet...")
    
    os.makedirs(PARQUET_DIR, exist_ok=True)
    
    con = duckdb.connect()
    
    con.sql(f"""
        COPY (
            SELECT * FROM read_csv('{DATA_DIR}/markets.csv', auto_detect=true,
                columns={{
                    'createdAt': 'VARCHAR',
                    'id': 'VARCHAR',
                    'question': 'VARCHAR',
                    'answer1': 'VARCHAR',
                    'answer2': 'VARCHAR',
                    'neg_risk': 'VARCHAR',
                    'market_slug': 'VARCHAR',
                    'token1': 'VARCHAR',
                    'token2': 'VARCHAR',
                    'condition_id': 'VARCHAR',
                    'volume': 'DOUBLE',
                    'ticker': 'VARCHAR',
                    'closedTime': 'VARCHAR'
                }})
        ) TO '{PARQUET_DIR}/markets.parquet' 
        (FORMAT PARQUET, COMPRESSION zstd)
    """)
    
    row_count = con.sql(f"SELECT count(*) FROM read_parquet('{PARQUET_DIR}/markets.parquet')").fetchone()[0]
    size = os.path.getsize(f'{PARQUET_DIR}/markets.parquet')
    print(f"✅ Markets: {row_count:,} rows → {size/(1024**2):.1f} MB Parquet")
    
    con.close()
    return row_count


if __name__ == '__main__':
    print("🚀 Building Parquet files...\n")
    build_markets_parquet()
    print()
    build_orders_parquet()
    print("\n🎉 All done!")
