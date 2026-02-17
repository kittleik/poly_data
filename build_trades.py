#!/usr/bin/env python3
"""
Build pre-joined trades.parquet from orders + markets.
This materializes the order→market join so all queries are sub-second.

Output: parquet/trades/ partitioned by month
Columns: timestamp, ts, market_id, question, maker, taker, side, direction, 
         price, usd_amount, token_amount, transactionHash, month
"""

import duckdb
import os
import json
import time
import shutil

DATA_DIR = '/home/node/.openclaw/workspace/poly_data'
PARQUET_DIR = f'{DATA_DIR}/parquet'
ORDERS_PATH = f'{PARQUET_DIR}/orders/**/*.parquet'
MARKETS_PATH = f'{PARQUET_DIR}/markets.parquet'
TRADES_DIR = f'{PARQUET_DIR}/trades'

def build_trades():
    print("🔄 Building pre-joined trades parquet...")
    print("   This joins 456M orders with 459k markets — may take 10-20 min\n")
    
    if os.path.exists(TRADES_DIR):
        shutil.rmtree(TRADES_DIR)
    os.makedirs(TRADES_DIR, exist_ok=True)
    
    con = duckdb.connect()
    con.sql("SET memory_limit='24GB'")
    con.sql("SET threads=6")
    
    t0 = time.time()
    
    # Create token→market mapping from markets
    con.sql(f"""
        CREATE OR REPLACE VIEW markets AS 
        SELECT * FROM read_parquet('{MARKETS_PATH}')
    """)
    
    con.sql("""
        CREATE OR REPLACE VIEW token_map AS
        SELECT token1 as token_id, id as market_id, question, condition_id, 'token1' as side FROM markets
        UNION ALL
        SELECT token2 as token_id, id as market_id, question, condition_id, 'token2' as side FROM markets
    """)
    
    # Build trades: join orders with token_map, compute derived columns
    con.sql(f"""
        COPY (
            SELECT 
                o.timestamp,
                to_timestamp(o.timestamp) as ts,
                COALESCE(tm.market_id, 'unknown') as market_id,
                COALESCE(tm.condition_id, '') as condition_id,
                tm.question,
                o.maker,
                o.taker,
                COALESCE(tm.side, '') as nonusdc_side,
                
                -- Direction: taker is BUY if paying USDC (takerAssetId = '0')
                CASE WHEN o.takerAssetId = '0' THEN 'SELL' ELSE 'BUY' END as maker_direction,
                CASE WHEN o.takerAssetId = '0' THEN 'BUY' ELSE 'SELL' END as taker_direction,
                
                -- USD amount (whichever side is USDC)
                CASE WHEN o.makerAssetId = '0' THEN o.makerAmountFilled / 1e6
                     WHEN o.takerAssetId = '0' THEN o.takerAmountFilled / 1e6
                     ELSE 0 END as usd_amount,
                
                -- Token amount (non-USDC side)
                CASE WHEN o.makerAssetId != '0' THEN o.makerAmountFilled / 1e6
                     ELSE o.takerAmountFilled / 1e6 END as token_amount,
                
                -- Price = USDC per token
                CASE 
                    WHEN o.takerAssetId = '0' AND o.makerAmountFilled > 0 
                        THEN CAST(o.takerAmountFilled AS DOUBLE) / o.makerAmountFilled
                    WHEN o.makerAssetId = '0' AND o.takerAmountFilled > 0 
                        THEN CAST(o.makerAmountFilled AS DOUBLE) / o.takerAmountFilled
                    ELSE NULL 
                END as price,
                
                o.transactionHash,
                o.month
                
            FROM read_parquet('{ORDERS_PATH}') o
            LEFT JOIN token_map tm 
                ON CASE WHEN o.makerAssetId != '0' THEN o.makerAssetId 
                        ELSE o.takerAssetId END = tm.token_id
        ) TO '{TRADES_DIR}'
        (FORMAT PARQUET, PARTITION_BY (month), COMPRESSION zstd, ROW_GROUP_SIZE 500000)
    """)
    
    elapsed = time.time() - t0
    
    # Stats
    row_count = con.sql(f"SELECT count(*) FROM read_parquet('{TRADES_DIR}/**/*.parquet')").fetchone()[0]
    matched = con.sql(f"SELECT count(*) FROM read_parquet('{TRADES_DIR}/**/*.parquet') WHERE market_id != 'unknown'").fetchone()[0]
    
    total_size = 0
    for root, dirs, files in os.walk(TRADES_DIR):
        for f in files:
            total_size += os.path.getsize(os.path.join(root, f))
    
    # Update state
    state_file = f'{PARQUET_DIR}/state.json'
    state = {}
    if os.path.exists(state_file):
        with open(state_file) as f:
            state = json.load(f)
    
    state['trades_rows'] = row_count
    state['trades_matched'] = matched
    state['trades_unmatched'] = row_count - matched
    state['trades_size_gb'] = round(total_size / (1024**3), 2)
    state['trades_built_at'] = time.strftime('%Y-%m-%dT%H:%M:%SZ')
    state['trades_build_seconds'] = round(elapsed)
    
    with open(state_file, 'w') as f:
        json.dump(state, f, indent=2)
    
    print(f"✅ Trades: {row_count:,} rows → {total_size/(1024**3):.1f} GB")
    print(f"   Matched to markets: {matched:,} ({matched/row_count*100:.1f}%)")
    print(f"   Unmatched: {row_count-matched:,}")
    print(f"   Time: {elapsed:.0f}s ({elapsed/60:.1f} min)")
    
    con.close()


if __name__ == '__main__':
    build_trades()
