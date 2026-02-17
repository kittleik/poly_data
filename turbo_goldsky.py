#!/usr/bin/env python3
"""Turbo parallel Goldsky scraper - many workers, resume-capable."""

import os
import sys
import json
import time
import csv
import requests
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

QUERY_URL = "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn"
COLUMNS = ['timestamp', 'maker', 'makerAssetId', 'makerAmountFilled', 'taker', 'takerAssetId', 'takerAmountFilled', 'transactionHash']
OUTPUT_DIR = 'goldsky/chunks'
AT_ONCE = 1000

# Rate limiting: shared across threads
request_times = []
rate_lock = threading.Lock()
REQUESTS_PER_SECOND = 25  # conservative limit

stats_lock = threading.Lock()
global_stats = {'total_rows': 0, 'total_batches': 0, 'errors': 0}

def rate_limit():
    """Simple rate limiter."""
    with rate_lock:
        now = time.time()
        # Clean old entries
        while request_times and request_times[0] < now - 1.0:
            request_times.pop(0)
        if len(request_times) >= REQUESTS_PER_SECOND:
            sleep_time = request_times[0] + 1.0 - now
            if sleep_time > 0:
                time.sleep(sleep_time)
        request_times.append(time.time())

def gql_query(where_clause):
    """Raw GraphQL query via requests (faster than gql library)."""
    q = {
        "query": f"""{{
            orderFilledEvents(orderBy: timestamp, orderDirection: asc, first: {AT_ONCE},
                where: {{{where_clause}}}) {{
                id maker makerAmountFilled makerAssetId
                taker takerAmountFilled takerAssetId timestamp transactionHash
            }}
        }}"""
    }
    rate_limit()
    resp = requests.post(QUERY_URL, json=q, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    if 'errors' in data:
        raise Exception(f"GraphQL error: {data['errors']}")
    return data['data']['orderFilledEvents']

def scrape_range(args):
    worker_id, ts_start, ts_end = args
    outfile = f'{OUTPUT_DIR}/chunk_{worker_id:04d}.csv'
    
    last_timestamp = ts_start
    last_id = None
    sticky_timestamp = None
    total = 0
    batches = 0
    
    # Resume support
    if os.path.exists(outfile):
        try:
            with open(outfile, 'rb') as f:
                f.seek(0, 2)
                fsize = f.tell()
                if fsize > 100:
                    f.seek(max(0, fsize - 500))
                    lines = f.read().decode('utf-8', errors='ignore').strip().split('\n')
                    last_line = lines[-1]
                    if last_line and not last_line.startswith('timestamp'):
                        parts = last_line.split(',')
                        resumed_ts = int(parts[0])
                        # Count lines fast
                        f.seek(0)
                        total = sum(1 for _ in f) - 1
                        last_timestamp = resumed_ts - 1
                        print(f"[W{worker_id}] Resume: ts={last_timestamp}, {total:,} rows", flush=True)
        except Exception as e:
            print(f"[W{worker_id}] Resume error: {e}", flush=True)
    
    while True:
        if sticky_timestamp is not None:
            where = f'timestamp: "{sticky_timestamp}", id_gt: "{last_id}"'
        else:
            where = f'timestamp_gt: "{last_timestamp}"'
        
        try:
            events = gql_query(where)
        except Exception as e:
            with stats_lock:
                global_stats['errors'] += 1
            err_str = str(e)
            if '429' in err_str or 'rate' in err_str.lower():
                time.sleep(3)
            else:
                print(f"[W{worker_id}] Error: {e}, retry...", flush=True)
                time.sleep(2)
            continue
        
        if not events:
            if sticky_timestamp is not None:
                last_timestamp = sticky_timestamp
                sticky_timestamp = None
                last_id = None
                continue
            break
        
        # Sort by timestamp, id
        events.sort(key=lambda x: (int(x['timestamp']), x['id']))
        
        batch_last_ts = int(events[-1]['timestamp'])
        batch_last_id = events[-1]['id']
        batch_first_ts = int(events[0]['timestamp'])
        
        if batch_first_ts > ts_end and sticky_timestamp is None:
            break
        
        # Filter past range
        if sticky_timestamp is None:
            events = [e for e in events if int(e['timestamp']) <= ts_end]
            if not events:
                break
            batch_last_ts = int(events[-1]['timestamp'])
            batch_last_id = events[-1]['id']
        
        # Cursor logic
        if len(events) >= AT_ONCE:
            sticky_timestamp = batch_last_ts
            last_id = batch_last_id
        else:
            if sticky_timestamp is not None:
                last_timestamp = sticky_timestamp
                sticky_timestamp = None
                last_id = None
            else:
                last_timestamp = batch_last_ts
        
        # Write CSV
        file_exists = os.path.exists(outfile)
        with open(outfile, 'a', newline='') as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(COLUMNS)
            for e in events:
                writer.writerow([e[c] for c in COLUMNS])
        
        total += len(events)
        batches += 1
        
        with stats_lock:
            global_stats['total_rows'] += len(events)
            global_stats['total_batches'] += 1
        
        if batches % 200 == 0:
            readable = datetime.fromtimestamp(batch_last_ts, tz=timezone.utc).strftime('%Y-%m-%d')
            print(f"[W{worker_id}] {total:,} rows, at {readable}", flush=True)
        
        if len(events) < AT_ONCE and sticky_timestamp is None and batch_last_ts >= ts_end:
            break
    
    s = datetime.fromtimestamp(ts_start, tz=timezone.utc).strftime('%Y-%m-%d')
    e_str = datetime.fromtimestamp(ts_end, tz=timezone.utc).strftime('%Y-%m-%d')
    print(f"[W{worker_id}] DONE: {total:,} rows ({s} to {e_str})", flush=True)
    return worker_id, total


def progress_reporter(stop_event):
    """Print progress every 30s."""
    start = time.time()
    while not stop_event.is_set():
        stop_event.wait(30)
        elapsed = time.time() - start
        with stats_lock:
            rows = global_stats['total_rows']
            batches = global_stats['total_batches']
            errors = global_stats['errors']
        rate = rows / elapsed if elapsed > 0 else 0
        print(f"[PROGRESS] {elapsed:.0f}s: {rows:,} rows, {batches:,} batches, {rate:.0f} rows/s, {errors} errors", flush=True)


def main():
    NUM_WORKERS = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    
    ts_start = 1669060200  # 2022-11-21
    ts_end = int(time.time())
    
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    # Don't clear — we resume!
    
    # Split into chunks
    chunk_size = (ts_end - ts_start) // NUM_WORKERS
    ranges = []
    for i in range(NUM_WORKERS):
        c_start = ts_start + (i * chunk_size) if i == 0 else ts_start + (i * chunk_size) - 1
        c_end = ts_start + ((i + 1) * chunk_size) - 1 if i < NUM_WORKERS - 1 else ts_end
        ranges.append((i, c_start, c_end))
    
    for i, c_start, c_end in ranges:
        s = datetime.fromtimestamp(c_start, tz=timezone.utc).strftime('%Y-%m-%d')
        e = datetime.fromtimestamp(c_end, tz=timezone.utc).strftime('%Y-%m-%d')
        print(f"W{i}: {s} → {e}")
    
    print(f"\n🚀 Launching {NUM_WORKERS} threads (rate limit: {REQUESTS_PER_SECOND} req/s)...\n", flush=True)
    
    stop_event = threading.Event()
    reporter = threading.Thread(target=progress_reporter, args=(stop_event,), daemon=True)
    reporter.start()
    
    with ThreadPoolExecutor(max_workers=NUM_WORKERS) as pool:
        futures = {pool.submit(scrape_range, r): r[0] for r in ranges}
        results = []
        for fut in as_completed(futures):
            wid = futures[fut]
            try:
                results.append(fut.result())
            except Exception as e:
                print(f"Worker {wid} failed: {e}", flush=True)
    
    stop_event.set()
    
    # Merge chunks in order
    print("\n📦 Merging chunks...", flush=True)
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
    print(f"\n✅ COMPLETE: {total:,} total rows, {size_mb:.1f} MB", flush=True)


if __name__ == '__main__':
    main()
