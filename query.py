#!/usr/bin/env python3
"""
Polymarket DuckDB Query Layer
Reads from pre-joined trades parquet for fast queries.
Falls back to raw orders + market join if trades not built yet.
"""

import duckdb
import os

DATA_DIR = '/home/node/.openclaw/workspace/poly_data'
PARQUET_DIR = f'{DATA_DIR}/parquet'
ORDERS_PATH = f'{PARQUET_DIR}/orders/**/*.parquet'
MARKETS_PATH = f'{PARQUET_DIR}/markets.parquet'
TRADES_PATH = f'{PARQUET_DIR}/trades/**/*.parquet'

PLATFORM_WALLETS = [
    '0xc5d563a36ae78145c45a50134d48a1215220f80a',
    '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e'
]

_PW_LIST = ','.join(f"'{w}'" for w in PLATFORM_WALLETS)


def get_con():
    con = duckdb.connect()
    con.sql("SET memory_limit='24GB'")
    con.sql("SET threads=6")
    return con


def _has_trades():
    return os.path.exists(f'{PARQUET_DIR}/trades')


# ============================================================
# Fast queries using pre-joined trades parquet
# ============================================================

def get_market_trades(condition_id: str, limit: int = None):
    """All trades for a market by condition_id."""
    con = get_con()
    lim = f"LIMIT {limit}" if limit else ""
    return con.sql(f"""
        SELECT * FROM read_parquet('{TRADES_PATH}')
        WHERE condition_id = $1
        ORDER BY timestamp {lim}
    """, params=[condition_id]).df()


def get_market_trades_by_slug(slug: str, limit: int = None):
    """All trades for a market by slug substring."""
    con = get_con()
    lim = f"LIMIT {limit}" if limit else ""
    # Need to join with markets for slug
    return con.sql(f"""
        SELECT t.* FROM read_parquet('{TRADES_PATH}') t
        JOIN read_parquet('{MARKETS_PATH}') m ON t.market_id = m.id
        WHERE m.market_slug LIKE $1
        ORDER BY t.timestamp {lim}
    """, params=[f'%{slug}%']).df()


def get_btc_markets():
    """All BTC/Bitcoin prediction markets."""
    con = get_con()
    return con.sql(f"""
        SELECT id, question, answer1, answer2, volume, market_slug, 
               condition_id, createdAt, closedTime
        FROM read_parquet('{MARKETS_PATH}')
        WHERE lower(question) LIKE '%btc%' 
           OR lower(question) LIKE '%bitcoin%'
        ORDER BY volume DESC NULLS LAST
    """).df()


def get_whale_orders(min_usd: float = 50000, limit: int = 1000):
    """Large orders above USD threshold."""
    con = get_con()
    return con.sql(f"""
        SELECT ts, maker, taker, usd_amount, transactionHash,
               question, market_id
        FROM read_parquet('{TRADES_PATH}')
        WHERE usd_amount >= $1
          AND maker NOT IN ({_PW_LIST})
        ORDER BY usd_amount DESC
        LIMIT {limit}
    """, params=[min_usd]).df()


def get_volume_by_market(top_n: int = 50):
    """Highest volume markets by total USD traded."""
    con = get_con()
    return con.sql(f"""
        SELECT market_id, question,
               SUM(usd_amount) as total_usd,
               COUNT(*) as trade_count,
               COUNT(DISTINCT maker) as unique_makers
        FROM read_parquet('{TRADES_PATH}')
        WHERE maker NOT IN ({_PW_LIST})
          AND market_id != 'unknown'
        GROUP BY market_id, question
        ORDER BY total_usd DESC
        LIMIT {top_n}
    """).df()


def get_daily_volume(condition_id: str):
    """Daily volume timeseries for a market."""
    con = get_con()
    return con.sql(f"""
        SELECT DATE_TRUNC('day', ts) as date,
               SUM(usd_amount) as daily_usd,
               COUNT(*) as trades
        FROM read_parquet('{TRADES_PATH}')
        WHERE condition_id = $1
        GROUP BY date ORDER BY date
    """, params=[condition_id]).df()


def get_smart_money(min_trades: int = 100, min_usd: float = 100000):
    """Traders with high activity and volume."""
    con = get_con()
    return con.sql(f"""
        SELECT maker as trader,
               COUNT(*) as total_trades,
               SUM(usd_amount) as total_volume,
               COUNT(DISTINCT market_id) as markets_traded,
               MIN(ts) as first_trade,
               MAX(ts) as last_trade
        FROM read_parquet('{TRADES_PATH}')
        WHERE maker NOT IN ({_PW_LIST})
        GROUP BY maker
        HAVING COUNT(*) >= $1 AND SUM(usd_amount) >= $2
        ORDER BY total_volume DESC
        LIMIT 100
    """, params=[min_trades, min_usd]).df()


def get_trader_history(address: str, limit: int = 1000):
    """Trade history for a specific address."""
    con = get_con()
    return con.sql(f"""
        SELECT ts, usd_amount, price, taker_direction as direction,
               question, market_id, transactionHash
        FROM read_parquet('{TRADES_PATH}')
        WHERE maker = $1
        ORDER BY timestamp DESC
        LIMIT {limit}
    """, params=[address]).df()


def get_recent_activity(hours: int = 24, min_usd: float = 1000):
    """Recent high-value trading activity."""
    con = get_con()
    return con.sql(f"""
        SELECT ts, maker, usd_amount, transactionHash,
               question, market_id
        FROM read_parquet('{TRADES_PATH}')
        WHERE ts >= now() - INTERVAL '{hours} hours'
          AND usd_amount >= $1
          AND maker NOT IN ({_PW_LIST})
        ORDER BY timestamp DESC
    """, params=[min_usd]).df()


def get_btc_volume_timeseries():
    """Daily volume across all BTC-related markets."""
    con = get_con()
    return con.sql(f"""
        SELECT DATE_TRUNC('day', ts) as date,
               SUM(usd_amount) as daily_usd,
               COUNT(*) as trades,
               COUNT(DISTINCT market_id) as active_markets
        FROM read_parquet('{TRADES_PATH}')
        WHERE lower(question) LIKE '%btc%' 
           OR lower(question) LIKE '%bitcoin%'
        GROUP BY date ORDER BY date
    """).df()


def search_markets(query: str, limit: int = 20):
    """Search markets by question text."""
    con = get_con()
    return con.sql(f"""
        SELECT id, question, volume, market_slug, condition_id, closedTime
        FROM read_parquet('{MARKETS_PATH}')
        WHERE lower(question) LIKE $1
        ORDER BY volume DESC NULLS LAST
        LIMIT {limit}
    """, params=[f'%{query.lower()}%']).df()


def stats():
    """Quick overview stats."""
    con = get_con()
    
    markets_count = con.sql(f"SELECT count(*) FROM read_parquet('{MARKETS_PATH}')").fetchone()[0]
    
    if _has_trades():
        trades_count = con.sql(f"SELECT count(*) FROM read_parquet('{TRADES_PATH}')").fetchone()[0]
        date_range = con.sql(f"""
            SELECT min(ts) as earliest, max(ts) as latest
            FROM read_parquet('{TRADES_PATH}')
        """).fetchone()
        source = "trades (pre-joined)"
        count = trades_count
    else:
        count = con.sql(f"SELECT count(*) FROM read_parquet('{ORDERS_PATH}')").fetchone()[0]
        date_range = con.sql(f"""
            SELECT to_timestamp(min(timestamp)) as earliest, to_timestamp(max(timestamp)) as latest
            FROM read_parquet('{ORDERS_PATH}')
        """).fetchone()
        source = "orders (raw)"
    
    print(f"📊 Polymarket Data Stats")
    print(f"   Source:  {source}")
    print(f"   Rows:    {count:,}")
    print(f"   Markets: {markets_count:,}")
    print(f"   Range:   {date_range[0]} → {date_range[1]}")
    
    return {'rows': count, 'markets': markets_count, 
            'earliest': date_range[0], 'latest': date_range[1]}


if __name__ == '__main__':
    stats()
