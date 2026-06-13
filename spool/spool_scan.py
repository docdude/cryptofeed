#!/usr/bin/env python3
"""
spool_scan.py — VM-side scanner

Finds newly-finalized .parquet files (not .tmp), computes SHA256,
and registers them in the spool state DB as 'ready' for drain.

Run periodically via systemd timer (e.g. every 5 minutes) or
as a long-running watcher.

Usage:
    python3 spool_scan.py [--data-dir /mnt/market_data] [--once]
    python3 spool_scan.py --watch   # inotify-based continuous mode
"""

import argparse
import hashlib
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import spool_db

LOG = logging.getLogger('spool_scan')
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(name)s %(levelname)s %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

DEFAULT_DATA_DIR = '/mnt/market_data'


def sha256_file(filepath: str, chunk_size: int = 1 << 20) -> str:
    """Compute SHA256 hex digest of a file."""
    h = hashlib.sha256()
    with open(filepath, 'rb') as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def scan_completed_files(data_dir: str) -> list:
    """
    Walk data_dir and return list of completed .parquet files
    (files NOT ending in .tmp).
    """
    completed = []
    for root, dirs, files in os.walk(data_dir):
        # Skip the .spool metadata directory
        if '.spool' in root:
            continue
        for fname in files:
            if fname.endswith('.parquet') and not fname.endswith('.parquet.tmp'):
                completed.append(os.path.join(root, fname))
    return completed


def scan_and_register(data_dir: str, db_path: str = None) -> int:
    """
    Scan for new completed parquet files and register them.
    Returns number of newly registered files.
    """
    # Get already-known paths to skip re-hashing
    known_paths = set()
    for row in spool_db.list_ready(db_path):
        known_paths.add(row['abs_path'])
    for row in spool_db.list_acked(db_path):
        known_paths.add(row['abs_path'])

    completed = scan_completed_files(data_dir)
    new_count = 0

    for abs_path in sorted(completed):
        if abs_path in known_paths:
            continue

        try:
            stat = os.stat(abs_path)
            rel_path = os.path.relpath(abs_path, data_dir)
            checksum = sha256_file(abs_path)

            spool_db.register_file(
                rel_path=rel_path,
                abs_path=abs_path,
                sha256=checksum,
                size_bytes=stat.st_size,
                mtime=stat.st_mtime,
                db_path=db_path,
            )
            new_count += 1
            LOG.info('Registered: %s (%s, %d bytes)', rel_path, checksum[:12], stat.st_size)
        except (OSError, IOError) as e:
            LOG.warning('Error processing %s: %s', abs_path, e)

    return new_count


def run_once(data_dir: str, db_path: str = None):
    """Single scan pass."""
    spool_db.init_db(db_path)
    new = scan_and_register(data_dir, db_path)
    stats = spool_db.get_stats(db_path)
    LOG.info(
        'Scan complete: %d new files registered. '
        'Queue: %d ready (%s), %d acked (%s)',
        new,
        stats['ready']['count'],
        _human_bytes(stats['ready']['bytes']),
        stats['acked']['count'],
        _human_bytes(stats['acked']['bytes']),
    )


def run_loop(data_dir: str, interval: int = 300, db_path: str = None):
    """Continuous scan loop (alternative to systemd timer)."""
    spool_db.init_db(db_path)
    LOG.info('Starting continuous scan loop (interval=%ds)', interval)
    while True:
        try:
            scan_and_register(data_dir, db_path)
        except Exception:
            LOG.exception('Error during scan')
        time.sleep(interval)


def _human_bytes(n: int) -> str:
    for unit in ('B', 'KB', 'MB', 'GB'):
        if abs(n) < 1024:
            return f'{n:.1f} {unit}'
        n /= 1024
    return f'{n:.1f} TB'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Spool scanner — register completed parquet files')
    parser.add_argument('--data-dir', default=DEFAULT_DATA_DIR,
                        help='Root data directory to scan')
    parser.add_argument('--db', default=None,
                        help='Path to state DB (default: <data-dir>/.spool/state.db)')
    parser.add_argument('--once', action='store_true',
                        help='Run a single scan and exit')
    parser.add_argument('--interval', type=int, default=300,
                        help='Seconds between scans in loop mode (default: 300)')
    args = parser.parse_args()

    db_path = args.db or os.path.join(args.data_dir, '.spool', 'state.db')
    os.environ['SPOOL_DB'] = db_path

    if args.once:
        run_once(args.data_dir, db_path)
    else:
        run_loop(args.data_dir, args.interval, db_path)
