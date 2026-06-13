#!/usr/bin/env python3
"""
Watchdog: alert via Telegram if any feed stream goes stale.

Checks mtime of active .tmp writers. Book snapshots arrive every ~3s,
so if a .tmp hasn't been touched in STALE_BOOK_S seconds, the feed is
likely dead. Trades are sparse, so only alert if ALL tmp files are stale.

Runs via systemd timer (every 2-3 min). Sends at most one alert per
COOLDOWN_S to avoid spam.

Usage:
    python3 spool_watchdog.py [--data-dir /mnt/market_data] [--config config.yaml]
"""
import argparse
import glob
import json
import os
import sys
import time
import urllib.request

STALE_BOOK_S = 120      # book .tmp not written in 2 min = dead feed
COOLDOWN_S = 900        # don't re-alert within 15 min
COOLDOWN_FILE = '/tmp/spool_watchdog_last_alert'


def load_telegram_config(config_path: str):
    try:
        import yaml
    except ImportError:
        # fallback: parse just the telegram section manually
        return None, None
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
    urllib.request.urlopen(req, timeout=10)


def in_cooldown() -> bool:
    if not os.path.exists(COOLDOWN_FILE):
        return False
    return (time.time() - os.path.getmtime(COOLDOWN_FILE)) < COOLDOWN_S


def set_cooldown():
    with open(COOLDOWN_FILE, 'w') as f:
        f.write(str(time.time()))


def check_streams(data_dir: str):
    """Return list of (stream_label, age_seconds) for stale book streams.

    Book snapshots are continuous (~every 3s), so stale mtime = dead feed.
    Trades are naturally sparse, but they share the same WebSocket — if books
    are alive, trades are too. Only monitor books to avoid false alarms.
    """
    now = time.time()
    stale = []

    book_dir = os.path.join(data_dir, 'book_snapshots')
    for tmp in glob.glob(os.path.join(book_dir, '**', '*.parquet.tmp'), recursive=True):
        rel = os.path.relpath(tmp, data_dir)
        parts = rel.split(os.sep)
        label = f'{parts[1]}/{parts[2]}' if len(parts) >= 3 else rel
        age = now - os.path.getmtime(tmp)
        if age > STALE_BOOK_S:
            stale.append((label, age))

    return stale


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--data-dir', default='/mnt/market_data')
    parser.add_argument('--config', default='/home/cryptofeed/config.yaml')
    args = parser.parse_args()

    # Check if collector is even running
    import subprocess
    result = subprocess.run(['systemctl', 'is-active', 'cryptofeed'],
                           capture_output=True, text=True)
    if result.stdout.strip() != 'active':
        # Service not running — ExecStopPost already notifies, skip
        return

    # Check for stale streams
    stale = check_streams(args.data_dir)
    if not stale:
        return

    if in_cooldown():
        return

    token, chat_id = load_telegram_config(args.config)
    if not token or not chat_id:
        print('No telegram config found', file=sys.stderr)
        return

    lines = ['⚠️ <b>Feed watchdog alert</b>\n']
    for label, age in sorted(stale):
        minutes = int(age) // 60
        lines.append(f'  • <code>{label}</code> — stale {minutes}m')
    lines.append(f'\nHost: {os.uname().nodename}')

    send_telegram(token, chat_id, '\n'.join(lines))
    set_cooldown()
    print(f'Alert sent: {len(stale)} stale stream(s)')


if __name__ == '__main__':
    main()
