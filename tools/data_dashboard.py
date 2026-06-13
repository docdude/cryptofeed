'''
Copyright (C) 2017-2025 Bryant Moscon - bmoscon@gmail.com

Please see the LICENSE file for the terms and conditions
associated with this software.
'''
'''
Data dashboard for the Parquet market-data collector.

Periodically audits what the collector has written to disk and the health of the
running service. Auto-discovers every <kind>/<EXCHANGE>/<SYMBOL> stream under the
data directory and, for each, reports row counts, time coverage, freshness, the
largest internal gap, and a live price / spread sampled from the most recent file.

Reads only finalized ``*.parquet`` files (open ``*.parquet.tmp`` parts are skipped,
exactly like a query-time glob would), so it never sees a partially written file.

Usage:
    .venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data
    .venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data --watch 60
    .venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data --service cryptofeed
    .venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data --check
    .venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data --check --all-parts
'''
import argparse
import glob
import json
import os
import shutil
import subprocess
import time
from datetime import datetime, timezone

import duckdb


# A stream is "fresh" if its active writer was appended within this many seconds.
# Flush interval is ~60s, so anything beyond a few multiples means a stalled feed.
FRESH_LIMIT_S = 180
# Flag any interior gap between consecutive rows larger than this (seconds).
# Book snapshots stream continuously (~3-5s); a gap signals a true outage.
# Trades are naturally sparse; only flag if no trade for 30 min (likely outage).
GAP_WARN_BOOK_S = 60
GAP_WARN_TRADE_S = 1800
# How many book snapshots to inspect per file in the integrity check.
CHECK_SAMPLE = 5000


def _fmt_ts(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime('%m-%d %H:%M:%S')


def _fmt_age(seconds: float) -> str:
    seconds = int(seconds)
    if seconds < 60:
        return f'{seconds}s'
    if seconds < 3600:
        return f'{seconds // 60}m{seconds % 60:02d}s'
    return f'{seconds // 3600}h{(seconds % 3600) // 60:02d}m'


def discover_streams(data_dir: str):
    '''Yield (kind, exchange, symbol, glob_pattern) for every stream on disk.'''
    streams = []
    for kind_path in sorted(glob.glob(os.path.join(data_dir, '*'))):
        if not os.path.isdir(kind_path):
            continue
        kind = os.path.basename(kind_path)
        for ex_path in sorted(glob.glob(os.path.join(kind_path, '*'))):
            exchange = os.path.basename(ex_path)
            for sym_path in sorted(glob.glob(os.path.join(ex_path, '*'))):
                symbol = os.path.basename(sym_path)
                pattern = os.path.join(sym_path, '*.parquet')
                if glob.glob(pattern):
                    streams.append((kind, exchange, symbol, pattern))
    return streams


def discover_tmp_only_streams(data_dir: str, finalized_streams):
    '''Find ALL streams with active .tmp writers, regardless of finalized parquets.'''
    streams = []
    for kind_path in sorted(glob.glob(os.path.join(data_dir, '*'))):
        if not os.path.isdir(kind_path):
            continue
        kind = os.path.basename(kind_path)
        for ex_path in sorted(glob.glob(os.path.join(kind_path, '*'))):
            exchange = os.path.basename(ex_path)
            for sym_path in sorted(glob.glob(os.path.join(ex_path, '*'))):
                symbol = os.path.basename(sym_path)
                tmp_files = glob.glob(os.path.join(sym_path, '*.parquet.tmp'))
                if tmp_files:
                    streams.append((kind, exchange, symbol, tmp_files))
    return streams


def tmp_stream_summary(con, kind, tmp_files):
    '''Show basic stats from active .tmp writer(s). Since .tmp files lack a
    valid parquet footer (written on roll), we can only report file metadata.'''
    newest = max(tmp_files, key=os.path.getmtime)
    write_age = time.time() - os.path.getmtime(newest)
    size_kb = os.path.getsize(newest) / 1024

    summary = {'rows': None, 'lo': None, 'hi': None, 'gap': 0,
               'parts': 0, 'tmp': len(tmp_files),
               'write_age': write_age, 'live_only': True,
               'size_kb': size_kb}
    summary['quote'] = ''
    return summary


def service_status(service: str):
    '''Return a one-line health string for the systemd service, or None.'''
    if not service or not shutil.which('systemctl'):
        return None
    try:
        active = subprocess.run(['systemctl', 'is-active', service],
                                capture_output=True, text=True).stdout.strip()
        pid = subprocess.run(['systemctl', 'show', '-p', 'MainPID', '--value', service],
                             capture_output=True, text=True).stdout.strip()
        info = f'service {service}: {active}'
        if pid and pid != '0' and os.path.isdir(f'/proc/{pid}'):
            out = subprocess.run(['ps', '-o', '%cpu,rss,etimes', '--no-headers', '-p', pid],
                                 capture_output=True, text=True).stdout.split()
            if len(out) == 3:
                cpu, rss_kb, etimes = out
                info += (f'  pid={pid}  cpu={cpu}%  '
                         f'rss={int(rss_kb) // 1024}MB  up={_fmt_age(int(etimes))}')
        return info
    except Exception as exc:  # pragma: no cover - diagnostics only
        return f'service {service}: status unavailable ({exc})'


def stream_summary(con, kind, pattern):
    '''Aggregate stats for one stream from its finalized parquet files.'''
    row = con.execute(
        f"SELECT count(*), min(timestamp), max(timestamp) "
        f"FROM read_parquet('{pattern}')"
    ).fetchone()
    n, lo, hi = row
    if not n:
        return None

    # Largest interior gap between consecutive ticks.
    gap = con.execute(
        f"SELECT max(d) FROM ("
        f"  SELECT timestamp - lag(timestamp) OVER (ORDER BY timestamp) AS d"
        f"  FROM read_parquet('{pattern}')"
        f")"
    ).fetchone()[0] or 0.0

    # Liveness: the open *.parquet.tmp part is appended to every flush
    # (~60s), so its mtime is the true write-activity signal. Fall back to the
    # newest finalized file when no part is currently open.
    activity = glob.glob(pattern + '.tmp') or glob.glob(pattern)
    write_age = time.time() - max(os.path.getmtime(f) for f in activity)

    summary = {'rows': n, 'lo': lo, 'hi': hi, 'gap': gap,
               'parts': len(glob.glob(pattern)),
               'tmp': len(glob.glob(pattern + '.tmp')),
               'write_age': write_age}

    # Latest price (trades) or spread (book) from the newest finalized file.
    newest = max(glob.glob(pattern), key=os.path.getmtime)
    if kind == 'book_snapshots':
        bids, asks = con.execute(
            f"SELECT bids, asks FROM read_parquet('{newest}') "
            f"ORDER BY timestamp DESC LIMIT 1"
        ).fetchone()
        summary['quote'] = _book_quote(bids, asks)
    else:
        price, side = con.execute(
            f"SELECT price, side FROM read_parquet('{newest}') "
            f"ORDER BY timestamp DESC LIMIT 1"
        ).fetchone()
        summary['quote'] = f'last={price:g} ({side})'
    return summary


def _book_quote(bids_json: str, asks_json: str) -> str:
    '''Best bid / ask / spread / level counts from one snapshot row.'''
    try:
        bids = json.loads(bids_json)
        asks = json.loads(asks_json)
        best_bid = float(bids[0][0]) if bids else float('nan')
        best_ask = float(asks[0][0]) if asks else float('nan')
        spread = best_ask - best_bid
        bps = (spread / best_bid * 10_000) if best_bid else float('nan')
        return (f'bid={best_bid:g} ask={best_ask:g} '
                f'spread={spread:.2f} ({bps:.1f}bps) '
                f'levels={len(bids)}/{len(asks)}')
    except (ValueError, IndexError, TypeError):
        return 'book parse error'


def check_book_file(con, path: str, sample: int = CHECK_SAMPLE) -> dict:
    '''Validate one book parquet for crossed quotes, per-side ordering, and
    chronological row order. Returns a dict of issue counts.'''
    n, lo, hi = con.execute(
        f"SELECT count(*), min(timestamp), max(timestamp) FROM read_parquet('{path}')"
    ).fetchone()
    res = {'rows': n or 0, 'lo': lo, 'hi': hi, 'out_of_order': 0,
           'crossed': 0, 'bad_bid_order': 0, 'bad_ask_order': 0, 'empty': 0,
           'checked': 0, 'first_cross': None}
    if not n:
        return res

    # File (storage) order must already be ascending in timestamp.
    res['out_of_order'] = con.execute(
        f"SELECT count(*) FROM ("
        f"  SELECT timestamp - lag(timestamp) OVER (ORDER BY rn) AS d FROM ("
        f"    SELECT timestamp, row_number() OVER () AS rn FROM read_parquet('{path}')"
        f"  )"
        f") WHERE d < 0"
    ).fetchone()[0]

    rows = con.execute(
        f"SELECT timestamp, bids, asks FROM read_parquet('{path}') ORDER BY timestamp"
    ).fetchall()
    step = max(1, len(rows) // sample)
    for i in range(0, len(rows), step):
        ts, bids_json, asks_json = rows[i]
        try:
            bids = json.loads(bids_json)
            asks = json.loads(asks_json)
        except (ValueError, TypeError):
            res['empty'] += 1
            continue
        if not bids or not asks:
            res['empty'] += 1
            continue
        res['checked'] += 1
        bid_p = [float(x[0]) for x in bids]
        ask_p = [float(x[0]) for x in asks]
        if bid_p[0] >= ask_p[0]:
            res['crossed'] += 1
            if res['first_cross'] is None:
                res['first_cross'] = (ts, bid_p[0], ask_p[0])
        if any(bid_p[j] < bid_p[j + 1] for j in range(len(bid_p) - 1)):
            res['bad_bid_order'] += 1
        if any(ask_p[j] > ask_p[j + 1] for j in range(len(ask_p) - 1)):
            res['bad_ask_order'] += 1
    return res


def run_integrity_check(data_dir: str, all_parts: bool):
    '''Audit every book_snapshots stream for crossed/unordered books.'''
    now = datetime.now(timezone.utc)
    print('  ' + '=' * 100)
    scope = 'all finalized parts' if all_parts else 'newest finalized part per stream'
    print(f'  ORDER BOOK INTEGRITY CHECK   {now:%Y-%m-%d %H:%M:%S} UTC   ({scope})')
    print('  ' + '=' * 100)

    book_streams = [s for s in discover_streams(data_dir) if s[0] == 'book_snapshots']
    if not book_streams:
        print('  no book_snapshots streams found.')
        return 0

    con = duckdb.connect()
    total_issues = 0
    for _kind, exchange, symbol, pattern in book_streams:
        files = sorted(glob.glob(pattern))
        if not all_parts:
            files = [max(files, key=os.path.getmtime)]
        agg = {'rows': 0, 'checked': 0, 'out_of_order': 0, 'crossed': 0,
               'bad_bid_order': 0, 'bad_ask_order': 0, 'empty': 0, 'first_cross': None}
        for path in files:
            r = check_book_file(con, path)
            for k in ('rows', 'checked', 'out_of_order', 'crossed',
                      'bad_bid_order', 'bad_ask_order', 'empty'):
                agg[k] += r[k]
            if agg['first_cross'] is None and r['first_cross'] is not None:
                agg['first_cross'] = r['first_cross']

        issues = (agg['out_of_order'] + agg['crossed']
                  + agg['bad_bid_order'] + agg['bad_ask_order'])
        total_issues += issues
        status = 'OK' if issues == 0 else 'FAIL'
        print(f"\n  [{status}] book_snapshots/{exchange}/{symbol}"
              f"   files={len(files)}  rows={agg['rows']:,}  checked={agg['checked']:,}")
        print(f"        out-of-order rows : {agg['out_of_order']}")
        print(f"        crossed (bid>=ask): {agg['crossed']}")
        print(f"        bids not desc     : {agg['bad_bid_order']}")
        print(f"        asks not asc      : {agg['bad_ask_order']}")
        if agg['empty']:
            print(f"        empty/one-sided   : {agg['empty']}")
        if agg['first_cross']:
            ts, bid, ask = agg['first_cross']
            print(f"        first cross @ {_fmt_ts(ts)}  bid={bid:g} ask={ask:g}")
    con.close()

    print('\n  ' + '-' * 100)
    verdict = 'ALL STREAMS CLEAN' if total_issues == 0 else f'{total_issues} ISSUE(S) FOUND'
    print(f'  {verdict}')
    return 1 if total_issues else 0


def render(data_dir: str, service: str):
    now = datetime.now(timezone.utc)
    print('  ' + '=' * 158)
    print(f'  MARKET DATA DASHBOARD   {now:%Y-%m-%d %H:%M:%S} UTC   data_dir={data_dir}')

    svc = service_status(service)
    if svc:
        print(f'  {svc}')

    total_bytes = sum(
        os.path.getsize(f) for f in glob.glob(os.path.join(data_dir, '**', '*.parquet'), recursive=True)
    )
    open_tmp = len(glob.glob(os.path.join(data_dir, '**', '*.parquet.tmp'), recursive=True))
    print(f'  on-disk (finalized): {total_bytes / 1e6:.0f} MB   open writers (.tmp): {open_tmp}')
    print('  ' + '=' * 158)

    streams = discover_streams(data_dir)
    tmp_only = discover_tmp_only_streams(data_dir, streams)
    if not streams and not tmp_only:
        print('  no finalized parquet files found yet.')
        return

    con = duckdb.connect()
    header = f'  {"STREAM":34} {"ROWS":>11}  {"COVERAGE (UTC)":>24} {"FRESH":>15} {"GAP":>6}  {"QUOTE":>32}'
    print(header)
    print('  ' + '-' * 158)
    for kind, exchange, symbol, pattern in streams:
        label = f'{kind}/{exchange}/{symbol}'
        try:
            s = stream_summary(con, kind, pattern)
        except Exception as exc:
            print(f'  {label:34} ERROR: {exc}')
            continue
        if not s:
            print(f'  {label:34} (empty)')
            continue
        age = s['write_age']
        fresh = _fmt_age(age)
        fresh_flag = '' if age <= FRESH_LIMIT_S else ' !'
        gap_limit = GAP_WARN_BOOK_S if kind == 'book_snapshots' else GAP_WARN_TRADE_S
        gap_flag = '' if s['gap'] <= gap_limit else ' !'
        coverage = f"{_fmt_ts(s['lo'])} --> {_fmt_ts(s['hi'])}"
        print(f"  {label:34} {s['rows']:>11,}  {coverage:31} "
              f"{fresh:>5}{fresh_flag:>2} {_fmt_age(s['gap']):>4}{gap_flag:>2}  {s['quote']}")

    # Show active .tmp writers
    if tmp_only:
        print('  ' + '-' * 158)
        print('  ACTIVE WRITERS (.tmp — current hour, not yet finalized):')
        print('  ' + '-' * 158)
        for kind, exchange, symbol, tmp_files in tmp_only:
            label = f'{kind}/{exchange}/{symbol}'
            try:
                s = tmp_stream_summary(con, kind, tmp_files)
            except Exception as exc:
                print(f'  {label:34} ERROR: {exc}')
                continue
            if not s:
                print(f'  {label:34} (no .tmp)')
                continue
            age = s['write_age']
            fresh = _fmt_age(age)
            fresh_flag = '' if age <= FRESH_LIMIT_S else ' !'
            size_str = f"{s['size_kb']:.0f} KB"
            print(f"  {label:34} {'writing':>11}  "
                  f"{'size=' + size_str:>31} "
                  f"{fresh:>5}{fresh_flag:>2}   {'--':>4}    (live — not yet readable)")

    con.close()
    print('  ' + '-' * 158)
    print('  fresh    = age of the active writer (open .tmp part, appended each flush); '
          f'! if > {FRESH_LIMIT_S}s')
    print('  coverage = span of rows (finalized or live .tmp); '
          'live streams read directly from the open writer')
    print(f'  ! gap    = books >{GAP_WARN_BOOK_S}s or trades >{GAP_WARN_TRADE_S}s '
          '(true collection outage, not sparse trading)')


def main():
    parser = argparse.ArgumentParser(description='Market-data collector dashboard.')
    parser.add_argument('--data-dir', default='/mnt/usb/market_data',
                        help='Root of the collector output (default: /mnt/usb/market_data)')
    parser.add_argument('--service', default='cryptofeed',
                        help='systemd service name to report on, or "" to skip')
    parser.add_argument('--watch', type=int, default=0, metavar='SECONDS',
                        help='Refresh every N seconds instead of printing once')
    parser.add_argument('--check', action='store_true',
                        help='Run an order-book integrity check (crossed quotes, '
                             'level ordering, chronological order) instead of the dashboard')
    parser.add_argument('--all-parts', action='store_true',
                        help='With --check, validate every finalized part (default: newest part per stream)')
    args = parser.parse_args()

    if not os.path.isdir(args.data_dir):
        parser.error(f'data dir not found: {args.data_dir}')

    if args.check:
        raise SystemExit(run_integrity_check(args.data_dir, args.all_parts))

    if args.watch <= 0:
        render(args.data_dir, args.service)
        return

    try:
        while True:
            os.system('clear')
            render(args.data_dir, args.service)
            print(f'\n  refreshing every {args.watch}s — Ctrl-C to exit')
            time.sleep(args.watch)
    except KeyboardInterrupt:
        print('\nbye')


if __name__ == '__main__':
    main()
