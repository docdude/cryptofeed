#!/usr/bin/env python3
"""
Daily integrity report — queries metrics.db for the last 24h and sends a
Telegram summary with per-stream coverage, gaps, disconnects, and disk usage.

Usage:
    python3 spool_integrity_report.py [--db /mnt/market_data/.spool/metrics.db] [--config config.yaml]
    python3 spool_integrity_report.py --hours 48  # look back 48h instead of 24
"""
import argparse
import json
import os
import shutil
import sqlite3
import time
import urllib.request
from datetime import datetime, timezone

DB_PATH = '/mnt/market_data/.spool/metrics.db'
CONFIG_PATH = '/home/cryptofeed/config.yaml'
DATA_DIR = '/mnt/market_data'

# Book snapshots arrive ~every 3s. Coverage = (ts_max - ts_min) / wall_clock_time
# Only compute coverage for books and high-volume trade streams
COVERAGE_STREAMS = {'book_snapshots'}


def load_telegram_config(config_path: str):
    import yaml
    with open(config_path) as f:
        cfg = yaml.safe_load(f)
    tg = cfg.get('telegram', {})
    return tg.get('token'), tg.get('chat_id')


def send_telegram(token: str, chat_id: str, message: str):
    url = f'https://api.telegram.org/bot{token}/sendMessage'
    payload = json.dumps({
        'chat_id': chat_id,
        'text': message,
        'parse_mode': 'HTML',
        'disable_notification': False,
    }).encode()
    req = urllib.request.Request(url, data=payload,
                                headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req, timeout=15)


def fmt_duration(seconds: float) -> str:
    s = int(seconds)
    if s < 60:
        return f'{s}s'
    if s < 3600:
        return f'{s // 60}m{s % 60:02d}s'
    return f'{s // 3600}h{(s % 3600) // 60:02d}m'


def generate_report(db_path: str, hours: int) -> tuple:
    """Generate report text and a boolean indicating issues found."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    now = time.time()
    cutoff = now - (hours * 3600)

    # Per-stream aggregates
    streams = conn.execute('''
        SELECT stream, kind, exchange, symbol,
               sum(rows) as total_rows,
               min(ts_min) as first_ts,
               max(ts_max) as last_ts,
               max(max_gap) as worst_gap,
               sum(gap_count) as total_gaps,
               sum(file_size) as total_bytes,
               count(*) as file_count
        FROM file_stats
        WHERE ts_min >= ?
        GROUP BY stream
        ORDER BY kind, exchange, symbol
    ''', (cutoff,)).fetchall()

    # Disconnects in window
    disconnects = conn.execute('''
        SELECT conn_id, count(*) as cnt
        FROM disconnects
        WHERE timestamp >= datetime(?, 'unixepoch')
        GROUP BY conn_id
        ORDER BY cnt DESC
    ''', (cutoff,)).fetchall()

    total_disconnects = sum(d['cnt'] for d in disconnects)

    # Spool drain stats (from spool state.db if available)
    spool_db = os.path.join(os.path.dirname(db_path), 'state.db')
    drained = 0
    if os.path.exists(spool_db):
        try:
            sc = sqlite3.connect(spool_db)
            row = sc.execute(
                "SELECT count(*) FROM files WHERE state IN ('acked', 'deleted') AND acked_at >= datetime(?, 'unixepoch')",
                (cutoff,)
            ).fetchone()
            drained = row[0] if row else 0
            sc.close()
        except Exception:
            pass

    # Disk usage
    disk = shutil.disk_usage(DATA_DIR)
    disk_used_gb = (disk.total - disk.free) / 1e9
    disk_total_gb = disk.total / 1e9

    conn.close()

    # Build report
    issues = []
    lines = [f'📊 <b>Integrity Report</b> — {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC']
    lines.append(f'Window: last {hours}h\n')

    if not streams:
        lines.append('⚠️ No finalized data in this window.')
        return '\n'.join(lines), True

    lines.append('<b>STREAMS:</b>')
    lines.append('<pre>')
    for s in streams:
        stream_label = f"{s['kind'][:5]}/{s['exchange']}/{s['symbol']}"
        rows_str = f"{s['total_rows']:>9,}"
        files_str = f"{s['file_count']}f"

        # Coverage: what % of the wall clock was covered
        wall_time = hours * 3600
        data_span = s['last_ts'] - s['first_ts'] if s['last_ts'] and s['first_ts'] else 0
        if s['kind'] in COVERAGE_STREAMS and data_span > 0:
            coverage_pct = min(100.0, (data_span / wall_time) * 100)
            cov_str = f"{coverage_pct:5.1f}%"
            if coverage_pct < 95:
                issues.append(f"{stream_label} coverage {coverage_pct:.1f}%")
        else:
            cov_str = "   --"

        # Gaps
        gap_str = f"{s['total_gaps']}g" if s['total_gaps'] else " 0g"
        if s['total_gaps'] and s['kind'] == 'book_snapshots':
            issues.append(f"{stream_label} {s['total_gaps']} gaps (worst: {fmt_duration(s['worst_gap'])})")

        worst = fmt_duration(s['worst_gap']) if s['worst_gap'] > 0 else '--'

        lines.append(f"  {stream_label:30} {rows_str} {cov_str} {gap_str:>4} worst:{worst:>6} {files_str}")

    lines.append('</pre>')

    # Disconnects
    lines.append(f'\n<b>DISCONNECTS:</b> {total_disconnects}')
    if disconnects:
        for d in disconnects[:5]:
            lines.append(f"  {d['conn_id']}: {d['cnt']}x")
        if total_disconnects > 0:
            issues.append(f"{total_disconnects} disconnect(s)")

    # Drain + Disk
    lines.append(f'\n<b>DRAIN:</b> {drained} files transferred')
    lines.append(f'<b>DISK:</b> {disk_used_gb:.1f} / {disk_total_gb:.0f} GB')

    if disk_used_gb / disk_total_gb > 0.80:
        issues.append(f"Disk {disk_used_gb:.0f}/{disk_total_gb:.0f} GB (>80%)")

    # Verdict
    if issues:
        lines.append('\n⚠️ <b>ISSUES:</b>')
        for i in issues:
            lines.append(f'  • {i}')
    else:
        lines.append('\n✅ No issues detected.')

    return '\n'.join(lines), len(issues) > 0


def main():
    parser = argparse.ArgumentParser(description='Daily integrity report')
    parser.add_argument('--db', default=DB_PATH)
    parser.add_argument('--config', default=CONFIG_PATH)
    parser.add_argument('--hours', type=int, default=24)
    parser.add_argument('--stdout', action='store_true', help='Print only, skip Telegram')
    args = parser.parse_args()

    if not os.path.exists(args.db):
        print(f'No metrics DB at {args.db} — run spool_stats.py first')
        return

    report, has_issues = generate_report(args.db, args.hours)

    if args.stdout:
        # Strip HTML for terminal
        import re
        print(re.sub(r'<[^>]+>', '', report))
        return

    token, chat_id = load_telegram_config(args.config)
    if not token or not chat_id:
        print('No telegram config')
        print(report)
        return

    send_telegram(token, chat_id, report)
    print(f'Report sent (issues: {has_issues})')


if __name__ == '__main__':
    main()
