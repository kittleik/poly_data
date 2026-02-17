#!/usr/bin/env python3
"""Parallel Goldsky scraper - splits time range into N workers."""

import os
import sys
import json
import time
import pandas as pd
from datetime import datetime, timezone
from gql import gql, Client
from gql.transport.requests import RequestsHTTPTransport
from flatten_json import flatten
import multiprocessing as mp

QUERY_URL = "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn"
COLUMNS = ['timestamp', 'maker', 'makerAssetId', 'makerAmountFilled', 'taker', 'takerAssetId', 'takerAmountFilled', 'transactionHash']
OUTPUT_DIR = 'goldsky/chunks'
AT_ONCE = 1000

def scrape_range(args):
    worker_id, ts_start, ts_end = args
    outfile = f'{OUTPUT_DIR}/chunk_{worker_id:03d}.csv'
    
    last_timestamp = ts_start
    last_id = None
    sticky_timestamp = None
    total = 0
    batches = 0
    
    # Resume support
    if os.path.exists(outfile):
        try:
            result = os.popen(f'tail -1 {outfile}').read().strip()
            if result and not result.startswith('timestamp'):
                parts = result.split(',')
                resumed_ts = int(parts[0])
                total = int(os.popen(f'wc -l < {outfile}').read().strip()) - 1
                if total > 0:
                    last_timestamp = resumed_ts - 1
                    print(f"[W{worker_id}] Resuming from ts={last_timestamp}, {total:,} existing rows", flush=True)
        except:
            pass
    
    while True:
        if sticky_timestamp is not None:
            where = f'timestamp: "{sticky_timestamp}", id_gt: "{last_id}"'
        else:
            where = f'timestamp_gt: "{last_timestamp}"'
        
        q = f'''query {{
            orderFilledEvents(orderBy: timestamp, orderDirection: asc, first: {AT_ONCE},
                where: {{{where}}}) {{
                fee id maker makerAmountFilled makerAssetId orderHash
                taker takerAmountFilled takerAssetId timestamp transactionHash
            }}
        }}'''
        
        try:
            transport = RequestsHTTPTransport(url=QUERY_URL, verify=True, retries=3)
            client = Client(transport=transport)
            res = client.execute(gql(q))
        except Exception as e:
            print(f"[W{worker_id}] Error: {e}, retrying in 5s...", flush=True)
            time.sleep(5)
            continue
        
        events = res.get('orderFilledEvents', [])
        
        if not events:
            if sticky_timestamp is not None:
                # Done with this sticky timestamp, advance
                last_timestamp = sticky_timestamp
                sticky_timestamp = None
                last_id = None
                continue
            # Truly done
            break
        
        df = pd.DataFrame([flatten(x) for x in events])
        df = df.sort_values(['timestamp', 'id'], ascending=True).reset_index(drop=True)
        
        batch_last_ts = int(df.iloc[-1]['timestamp'])
        batch_last_id = df.iloc[-1]['id']
        batch_first_ts = int(df.iloc[0]['timestamp'])
        
        # Check if first event is already past our range
        if batch_first_ts > ts_end and sticky_timestamp is None:
            break
        
        # Filter events past our range (but keep if sticky — we need to exhaust the timestamp)
        if sticky_timestamp is None:
            df = df[df['timestamp'].astype(int) <= ts_end]
            if len(df) == 0:
                break
            batch_last_ts = int(df.iloc[-1]['timestamp'])
            batch_last_id = df.iloc[-1]['id']
        
        # Update cursor
        if len(events) >= AT_ONCE:
            # Full batch — need sticky pagination
            if batch_first_ts == batch_last_ts or sticky_timestamp is not None:
                # All at same ts (or already sticky) — paginate by id
                sticky_timestamp = batch_last_ts if sticky_timestamp is None else sticky_timestamp
                last_id = batch_last_id
            else:
                # Mixed timestamps — go sticky at last ts to not miss any
                sticky_timestamp = batch_last_ts
                last_id = batch_last_id
        else:
            # Partial batch — we got everything
            if sticky_timestamp is not None:
                last_timestamp = sticky_timestamp
                sticky_timestamp = None
                last_id = None
            else:
                last_timestamp = batch_last_ts
        
        # Save
        df_save = df[COLUMNS]
        if os.path.exists(outfile):
            df_save.to_csv(outfile, index=None, mode='a', header=None)
        else:
            df_save.to_csv(outfile, index=None)
        
        total += len(df_save)
        batches += 1
        
        if batches % 100 == 0:
            readable = datetime.fromtimestamp(batch_last_ts, tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
            print(f"[W{worker_id}] {total:,} rows, batch {batches}, at {readable}", flush=True)
        
        # Only break on partial + non-sticky + past range
        if len(events) < AT_ONCE and sticky_timestamp is None and batch_last_ts >= ts_end:
            break
    
    readable_start = datetime.fromtimestamp(ts_start, tz=timezone.utc).strftime('%Y-%m-%d')
    readable_end = datetime.fromtimestamp(ts_end, tz=timezone.utc).strftime('%Y-%m-%d')
    print(f"[W{worker_id}] DONE: {total:,} rows ({readable_start} to {readable_end})", flush=True)
    return worker_id, total


def main():
    NUM_WORKERS = int(sys.argv[1]) if len(sys.argv) > 1 else 8
    
    # Time range: Nov 2022 (earliest data) to now
    ts_start = 1669060200  # 2022-11-21
    ts_end = int(time.time())
    
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    # Clear old chunks
    for f in os.listdir(OUTPUT_DIR):
        if f.endswith('.csv'):
            os.remove(f'{OUTPUT_DIR}/{f}')
    
    # Split into chunks
    chunk_size = (ts_end - ts_start) // NUM_WORKERS
    ranges = []
    for i in range(NUM_WORKERS):
        c_start = ts_start + (i * chunk_size) if i == 0 else ts_start + (i * chunk_size) - 1
        c_end = ts_start + ((i + 1) * chunk_size) - 1 if i < NUM_WORKERS - 1 else ts_end
        ranges.append((i, c_start, c_end))
        s = datetime.fromtimestamp(c_start, tz=timezone.utc).strftime('%Y-%m-%d')
        e = datetime.fromtimestamp(c_end, tz=timezone.utc).strftime('%Y-%m-%d')
        print(f"Worker {i}: {s} to {e}")
    
    print(f"\nStarting {NUM_WORKERS} parallel workers...", flush=True)
    
    with mp.Pool(NUM_WORKERS) as pool:
        results = pool.map(scrape_range, ranges)
    
    # Merge chunks in order
    print("\nMerging chunks...", flush=True)
    all_files = sorted([f'{OUTPUT_DIR}/{f}' for f in os.listdir(OUTPUT_DIR) if f.endswith('.csv')])
    
    with open('goldsky/orderFilled.csv', 'w') as out:
        for i, f in enumerate(all_files):
            with open(f) as inp:
                if i == 0:
                    out.write(inp.read())
                else:
                    next(inp)  # skip header
                    out.write(inp.read())
    
    total = sum(r[1] for r in results)
    size_mb = os.path.getsize('goldsky/orderFilled.csv') / (1024*1024)
    print(f"\n=== COMPLETE: {total:,} total rows, {size_mb:.1f} MB in goldsky/orderFilled.csv ===", flush=True)


if __name__ == '__main__':
    main()
