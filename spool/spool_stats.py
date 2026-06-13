#!/usr/bin/env python3
"""
Hourly stats collector — analyzes finalized .parquet files and stores metrics
in metrics.db. Runs after each hourly roll. Processes only files not yet seen.

Also parses collector.log for disconnect/reconnect events.

Persists through drain — metrics.db is the permanent audit trail.

Usage:
    python3 spool_stats.py [--data-dir /mnt/market_data] [--db /mnt/market_data/.spool/metrics.db]
"""
import argparse
import glob
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timezone

import duckdb

DATA_DIR = '/mnt/market_data'
DB_PATH = '/mnt/market_data/.spool/metrics.db'
LOG_PATH = '/home/cryptofeed/collector.log'

# Gap thresholds (seconds) — only flag real outages
GAP_BOOK_S = 60
GAP_TRADE_COINBASE_S = 300
GAP_TRADE_BINANCE_S = 1800


def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute('PRAGMA journal_mode=WAL')
    conn.executescript('''
        CREATE TABLE IF NOT EXISTS file_stats (
            path        TEXT PRIMARY KEY,
            stream      TEXT NOT NULL,
            kind        TEXT NOT NULL,
            exchange    TEXT NOT NULL,
            symbol      TEXT NOT NULL,
            rows        INTEGER NOT NULL,
            ts_min      REAL NOT NULL,
            ts_max      REAL NOT NULL,
            max_gap     REAL NOT NULL,
            gap_count   INTEGER NOT NULL DEFAULT 0,
            file_size   INTEGER NOT NULL,
            analyzed_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS disconnects (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp   TEXT NOT NULL,
            conn_id     TEXT NOT NULL,
            message     TEXT
        );

        CREATE TABLE IF NOT EXISTS log_cursor (
            id          INTEGER PRIMARY KEY CHECK (id = 1),
            offset      INTEGER NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_file_stats_stream_ts
            ON file_stats(stream, ts_min);
        CREATE INDEX IF NOT EXISTS idx_disconnects_ts
            ON disconnects(timestamp);
    ''')
    conn.execute('INSERT OR IGNORE INTO log_cursor (id, offset) VALUES (1, 0)')
    conn.commit()
    return conn


def analyze_parquet(ddb, path: str, kind: str, exchange: str) -> dict:
    """Compute stats for one finalized parquet file."""
    row = ddb.execute(
        f"SELECT count(*), min(timestamp), max(timestamp) "
        f"FROM read_parquet('{path}')"
    ).fetchone()
    n, ts_min, ts_max = row
    if not n:
        return None

    # Compute max gap and count of significant gaps
    if kind == 'book_snapshots':
        threshold = GAP_BOOK_S
    elif exchange == 'COINBASE':
        threshold = GAP_TRADE_COINBASE_S
    else:
        threshold = GAP_TRADE_BINANCE_S

    gaps = ddb.execute(
        f"SELECT max(d), count(*) FILTER (WHERE d > {threshold}) FROM ("
        f"  SELECT timestamp - lag(timestamp) OVER (ORDER BY timestamp) AS d"
        f"  FROM read_parquet('{path}')"
        f")"
    ).fetchone()
    max_gap = gaps[0] or 0.0
    gap_count = gaps[1] or 0

    return {
        'rows': n,
        'ts_min': ts_min,
        'ts_max': ts_max,
        'max_gap': max_gap,
        'gap_count': gap_count,
        'file_size': os.path.getsize(path),
    }


def collect_file_stats(conn: sqlite3.Connection, data_dir: str):
    """Find new finalized parquets and analyze them."""
    # Get already-processed files
    processed = set(r[0] for r in conn.execute('SELECT path FROM file_stats').fetchall())

    ddb = duckdb.connect()
    new_count = 0

    for kind_path in sorted(glob.glob(os.path.join(data_dir, '*'))):
        if not os.path.isdir(kind_path):
            continue
        kind = os.path.basename(kind_path)
        for ex_path in sorted(glob.glob(os.path.join(kind_path, '*'))):
            exchange = os.path.basename(ex_path)
            for sym_path in sorted(glob.glob(os.path.join(ex_path, '*'))):
                symbol = os.path.basename(sym_path)
                for parquet in glob.glob(os.path.join(sym_path, '*.parquet')):
                    if parquet in processed:
                        continue
                    try:
                        stats = analyze_parquet(ddb, parquet, kind, exchange)
                    except Exception:
                        continue
                    if not stats:
                        continue
                    stream = f'{kind}/{exchange}/{symbol}'
                    conn.execute(
                        'INSERT OR REPLACE INTO file_stats '
                        '(path, stream, kind, exchange, symbol, rows, ts_min, ts_max, '
                        'max_gap, gap_count, file_size, analyzed_at) '
                        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                        (parquet, stream, kind, exchange, symbol,
                         stats['rows'], stats['ts_min'], stats['ts_max'],
                         stats['max_gap'], stats['gap_count'], stats['file_size'],
                         datetime.now(timezone.utc).isoformat())
                    )
                    new_count += 1

    ddb.close()
    conn.commit()
    return new_count


def parse_log_disconnects(conn: sqlite3.Connection, log_path: str):
    """Parse collector.log for disconnect events since last read."""
    if not os.path.exists(log_path):
        return 0

    cursor_offset = conn.execute('SELECT offset FROM log_cursor WHERE id = 1').fetchone()[0]
    file_size = os.path.getsize(log_path)

    # If log was truncated (restart), reset cursor
    if file_size < cursor_offset:
        cursor_offset = 0

    if file_size <= cursor_offset:
        return 0

    disconnect_re = re.compile(
        r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+) : WARNING : (.+?): encountered connection issue'
    )

    count = 0
    with open(log_path, 'r') as f:
        f.seek(cursor_offset)
        for line in f:
            m = disconnect_re.match(line)
            if m:
                ts_str, conn_id = m.groups()
                conn.execute(
                    'INSERT INTO disconnects (timestamp, conn_id, message) VALUES (?, ?, ?)',
                    (ts_str, conn_id, 'connection issue - reconnecting')
                )
                count += 1
        new_offset = f.tell()

    conn.execute('UPDATE log_cursor SET offset = ? WHERE id = 1', (new_offset,))
    conn.commit()
    return count


def main():
    parser = argparse.ArgumentParser(description='Hourly stats collector')
    parser.add_argument('--data-dir', default=DATA_DIR)
    parser.add_argument('--db', default=DB_PATH)
    parser.add_argument('--log', default=LOG_PATH)
    args = parser.parse_args()

    os.makedirs(os.path.dirname(args.db), exist_ok=True)
    conn = init_db(args.db)

    new_files = collect_file_stats(conn, args.data_dir)
    disconnects = parse_log_disconnects(conn, args.log)

    print(f'stats: {new_files} new files analyzed, {disconnects} disconnects logged')
    conn.close()


if __name__ == '__main__':
    main()
