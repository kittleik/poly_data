#!/usr/bin/env python3
"""Catchup Goldsky scraper - Dec 28 2025 to now, parallel threads."""

import os, sys, time, csv, requests, threading
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

QUERY_URL = "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn"
COLUMNS = ['timestamp', 'maker', 'makerAssetId', 'makerAmountFilled', 'taker', 'takerAssetId', 'takerAmountFilled', 'transactionHash']
AT_ONCE = 1000

request_times = []
rate_lock = threading.Lock()
RPS = 25
stats_lock = threading.Lock()
stats = {'rows': 0, 'batches': 0, 'errors': 0}

def rate_limit():
    with rate_lock:
        now = time.time()
        while request_times and request_times[0] < now - 1.0:
            request_times.pop(0)
        if len(request_times) >= RPS:
            sl = request_times[0] + 1.0 - now
            if sl > 0: time.sleep(sl)
        request_times.append(time.time())

def gql_query(where):
    q = {"query": f"""{{ orderFilledEvents(orderBy: timestamp, orderDirection: asc, first: {AT_ONCE}, where: {{{where}}}) {{ id maker makerAmountFilled makerAssetId taker takerAmountFilled takerAssetId timestamp transactionHash }} }}"""}
    rate_limit()
    r = requests.post(QUERY_URL, json=q, timeout=30)
    r.raise_for_status()
    d = r.json()
    if 'errors' in d: raise Exception(d['errors'])
    return d['data']['orderFilledEvents']

def scrape_range(worker_id, ts_start, ts_end, outfile):
    last_ts = ts_start; last_id = None; sticky = None; total = 0
    
    if os.path.exists(outfile):
        try:
            with open(outfile,'rb') as f:
                f.seek(0,2); sz=f.tell()
                if sz>100:
                    f.seek(max(0,sz-500)); lines=f.read().decode('utf-8',errors='ignore').strip().split('\n')
                    parts=lines[-1].split(',')
                    if not parts[0].startswith('t'):
                        last_ts=int(parts[0])-1; f.seek(0); total=sum(1 for _ in f)-1
                        print(f"[W{worker_id}] Resume: {total:,} rows",flush=True)
        except: pass
    
    while True:
        where = f'timestamp: "{sticky}", id_gt: "{last_id}"' if sticky else f'timestamp_gt: "{last_ts}"'
        try:
            events = gql_query(where)
        except Exception as e:
            with stats_lock: stats['errors']+=1
            time.sleep(3 if '429' in str(e) else 2); continue
        
        if not events:
            if sticky: last_ts=sticky; sticky=None; last_id=None; continue
            break
        
        events.sort(key=lambda x:(int(x['timestamp']),x['id']))
        blt=int(events[-1]['timestamp']); bli=events[-1]['id']
        
        if int(events[0]['timestamp'])>ts_end and not sticky: break
        if not sticky: events=[e for e in events if int(e['timestamp'])<=ts_end]
        if not events: break
        blt=int(events[-1]['timestamp']); bli=events[-1]['id']
        
        if len(events)>=AT_ONCE: sticky=blt; last_id=bli
        else:
            if sticky: last_ts=sticky; sticky=None; last_id=None
            else: last_ts=blt
        
        exists=os.path.exists(outfile)
        with open(outfile,'a',newline='') as f:
            w=csv.writer(f)
            if not exists: w.writerow(COLUMNS)
            for e in events: w.writerow([e[c] for c in COLUMNS])
        
        total+=len(events)
        with stats_lock: stats['rows']+=len(events); stats['batches']+=1
        
        if total%50000<1000:
            rd=datetime.fromtimestamp(blt,tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
            print(f"[W{worker_id}] {total:,} rows, at {rd}",flush=True)
        
        if len(events)<AT_ONCE and not sticky and blt>=ts_end: break
    
    print(f"[W{worker_id}] DONE: {total:,} rows",flush=True)
    return total

def main():
    N = int(sys.argv[1]) if len(sys.argv)>1 else 20
    ts_start = 1766880000  # Dec 28 2025
    ts_end = int(time.time())
    
    os.makedirs('goldsky/catchup', exist_ok=True)
    
    chunk = (ts_end-ts_start)//N
    ranges = []
    for i in range(N):
        s = ts_start+(i*chunk) if i==0 else ts_start+(i*chunk)-1
        e = ts_start+((i+1)*chunk)-1 if i<N-1 else ts_end
        ranges.append((i,s,e,f'goldsky/catchup/chunk_{i:04d}.csv'))
        print(f"W{i}: {datetime.fromtimestamp(s,tz=timezone.utc).strftime('%Y-%m-%d')} → {datetime.fromtimestamp(e,tz=timezone.utc).strftime('%Y-%m-%d')}")
    
    print(f"\n🚀 {N} threads, {RPS} req/s, ~{(ts_end-ts_start)//86400} days to fill\n",flush=True)
    
    t0=time.time()
    def reporter():
        while not stop.is_set():
            stop.wait(15)
            el=time.time()-t0
            with stats_lock: r=stats['rows']; b=stats['batches']; er=stats['errors']
            print(f"[PROGRESS] {el:.0f}s: {r:,} rows, {r/el:.0f}/s, {er} errors",flush=True)
    
    stop=threading.Event()
    threading.Thread(target=reporter,daemon=True).start()
    
    with ThreadPoolExecutor(max_workers=N) as pool:
        futs={pool.submit(scrape_range,*r):r[0] for r in ranges}
        results=[f.result() for f in as_completed(futs)]
    stop.set()
    
    print("\n📦 Merging...",flush=True)
    files=sorted([f'goldsky/catchup/{f}' for f in os.listdir('goldsky/catchup') if f.endswith('.csv')])
    with open('goldsky/orderFilled_catchup.csv','w') as out:
        for i,f in enumerate(files):
            with open(f) as inp:
                if i==0: out.write(inp.read())
                else: next(inp); out.write(inp.read())
    
    total=sum(results)
    sz=os.path.getsize('goldsky/orderFilled_catchup.csv')/(1024*1024)
    print(f"\n✅ DONE: {total:,} rows, {sz:.1f} MB in goldsky/orderFilled_catchup.csv",flush=True)

if __name__=='__main__': main()
