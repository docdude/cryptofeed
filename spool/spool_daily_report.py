#!/usr/bin/env python3
"""
spool_daily_report.py — Daily notification of transfer status.

Run via cron at e.g. 08:00 local time:
    0 8 * * * python3 /home/cryptofeed/spool/spool_daily_report.py

Reads Telegram credentials from /home/cryptofeed/config.yaml (telegram.token
and telegram.chat_id) — same config used by the collector.

Sends a summary of:
  - Files drained in last 24h
  - Current queue depth (pending files on VM)
  - Disk usage on VM
  - Any errors/warnings

Notification channels: Telegram bot, email (SMTP), or generic webhook.
"""

import argparse
import json
import logging
import os
import smtplib
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from email.mime.text import MIMEText

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import spool_db

LOG = logging.getLogger('spool_report')
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

DEFAULT_DATA_DIR = '/mnt/market_data'
DEFAULT_CONFIG = '/home/cryptofeed/config.yaml'


def load_telegram_config(config_path: str) -> tuple:
    """Load telegram token and chat_id from config.yaml."""
    if not os.path.exists(config_path):
        return '', ''
    with open(config_path) as f:
        cfg = yaml.safe_load(f) or {}
    tg = cfg.get('telegram', {})
    return str(tg.get('token', '')), str(tg.get('chat_id', ''))


def get_disk_usage(path: str) -> dict:
    """Get disk usage stats for a path."""
    try:
        stat = os.statvfs(path)
        total = stat.f_blocks * stat.f_frsize
        free = stat.f_bavail * stat.f_frsize
        used = total - free
        return {
            'total_gb': total / (1024**3),
            'used_gb': used / (1024**3),
            'free_gb': free / (1024**3),
            'pct_used': (used / total * 100) if total > 0 else 0,
        }
    except OSError:
        return {'total_gb': 0, 'used_gb': 0, 'free_gb': 0, 'pct_used': 0}


def get_24h_stats(db_path: str) -> dict:
    """Get transfer stats for the last 24 hours from the DB."""
    import sqlite3
    conn = sqlite3.connect(db_path, timeout=10)
    conn.row_factory = sqlite3.Row

    cutoff = time.time() - 86400

    # Files drained (acked or deleted) in last 24h
    row = conn.execute(
        'SELECT COUNT(*) as cnt, COALESCE(SUM(size_bytes), 0) as bytes '
        'FROM spool_files WHERE acked_at > ? AND state IN (?, ?, ?)',
        (cutoff, 'acked', 'deleted', 'ready')
    ).fetchone()
    acked_24h = {'count': row['cnt'], 'bytes': row['bytes']}

    # Files scanned in last 24h (any state — they stay in DB now)
    row = conn.execute(
        'SELECT COUNT(*) as cnt, COALESCE(SUM(size_bytes), 0) as bytes '
        'FROM spool_files WHERE scanned_at > ?', (cutoff,)
    ).fetchone()
    scanned_24h = {'count': row['cnt'], 'bytes': row['bytes']}

    conn.close()
    return {'acked_24h': acked_24h, 'scanned_24h': scanned_24h}


def build_report(data_dir: str, db_path: str) -> str:
    """Build the daily report message."""
    stats = spool_db.get_stats(db_path)
    stats_24h = get_24h_stats(db_path)
    disk = get_disk_usage(data_dir)

    now = datetime.now(tz=timezone.utc)
    lines = [
        f"<b>📊 Daily Spool Report — {now:%Y-%m-%d %H:%M UTC}</b>",
        "",
        "<b>Last 24h:</b>",
        f"  Scanned: {stats_24h['scanned_24h']['count']} files "
        f"({stats_24h['scanned_24h']['bytes'] / 1024 / 1024:.1f} MB)",
        f"  Drained: {stats_24h['acked_24h']['count']} files "
        f"({stats_24h['acked_24h']['bytes'] / 1024 / 1024:.1f} MB)",
        "",
        "<b>Queue:</b>",
        f"  Pending: {stats['ready']['count']} files "
        f"({stats['ready']['bytes'] / 1024 / 1024:.1f} MB)",
        f"  Acked (awaiting cleanup): {stats['acked']['count']} files",
        "",
        "<b>VM Disk ({}):</b>".format(data_dir),
        f"  Used: {disk['used_gb']:.1f} / {disk['total_gb']:.1f} GB "
        f"({disk['pct_used']:.0f}%)",
        f"  Free: {disk['free_gb']:.1f} GB",
    ]

    # Warnings
    if disk['pct_used'] > 80:
        lines.append("")
        lines.append(f"⚠️ <b>DISK WARNING:</b> {disk['pct_used']:.0f}% used!")
    if stats['ready']['count'] > 200:
        lines.append("")
        lines.append(f"⚠️ <b>QUEUE BACKLOG:</b> {stats['ready']['count']} files pending drain!")

    return '\n'.join(lines)


def send_telegram(token: str, chat_id: str, message: str):
    """Send message via Telegram Bot API."""
    url = f'https://api.telegram.org/bot{token}/sendMessage'
    data = json.dumps({
        'chat_id': chat_id,
        'text': message,
        'parse_mode': 'HTML',
    }).encode()
    req = urllib.request.Request(url, data=data, method='POST',
                                headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req, timeout=15)


def send_email(smtp_host: str, smtp_port: int, sender: str, recipient: str,
               password: str, subject: str, body: str):
    """Send report via email (SMTP/TLS)."""
    # Strip HTML tags for plain text email
    import re
    plain = re.sub(r'<[^>]+>', '', body)

    msg = MIMEText(plain)
    msg['Subject'] = subject
    msg['From'] = sender
    msg['To'] = recipient

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.starttls()
        server.login(sender, password)
        server.send_message(msg)


def send_webhook(url: str, message: str):
    """Send to a generic webhook (JSON body)."""
    data = json.dumps({'text': message}).encode()
    req = urllib.request.Request(url, data=data, method='POST',
                                headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req, timeout=15)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Daily spool report')
    parser.add_argument('--data-dir', default=DEFAULT_DATA_DIR)
    parser.add_argument('--db', default=None)
    parser.add_argument('--config', default=DEFAULT_CONFIG,
                        help='Path to config.yaml with telegram credentials')

    # Notification targets (override config.yaml if provided)
    parser.add_argument('--telegram-token', default='')
    parser.add_argument('--telegram-chat-id', default='')
    parser.add_argument('--webhook-url', default=os.environ.get('SPOOL_WEBHOOK_URL', ''))
    parser.add_argument('--smtp-host', default=os.environ.get('SMTP_HOST', ''))
    parser.add_argument('--smtp-port', type=int, default=int(os.environ.get('SMTP_PORT', '587')))
    parser.add_argument('--smtp-sender', default=os.environ.get('SMTP_SENDER', ''))
    parser.add_argument('--smtp-password', default=os.environ.get('SMTP_PASSWORD', ''))
    parser.add_argument('--smtp-recipient', default=os.environ.get('SMTP_RECIPIENT', ''))

    # Just print to stdout (for testing)
    parser.add_argument('--stdout', action='store_true', help='Print report to stdout only')

    args = parser.parse_args()
    db_path = args.db or os.path.join(args.data_dir, '.spool', 'state.db')

    # Load telegram creds: CLI flags > config.yaml > env vars
    tg_token = args.telegram_token
    tg_chat_id = args.telegram_chat_id
    if not tg_token or not tg_chat_id:
        cfg_token, cfg_chat_id = load_telegram_config(args.config)
        tg_token = tg_token or cfg_token
        tg_chat_id = tg_chat_id or cfg_chat_id
    if not tg_token:
        tg_token = os.environ.get('TELEGRAM_BOT_TOKEN', '')
    if not tg_chat_id:
        tg_chat_id = os.environ.get('TELEGRAM_CHAT_ID', '')

    spool_db.init_db(db_path)
    report = build_report(args.data_dir, db_path)

    if args.stdout:
        # Strip HTML for terminal display
        import re
        print(re.sub(r'<[^>]+>', '', report))
        sys.exit(0)

    sent = False

    if tg_token and tg_chat_id:
        try:
            send_telegram(tg_token, tg_chat_id, report)
            LOG.info('Telegram notification sent')
            sent = True
        except Exception as e:
            LOG.error('Telegram send failed: %s', e)

    if args.webhook_url:
        try:
            send_webhook(args.webhook_url, report)
            LOG.info('Webhook notification sent')
            sent = True
        except Exception as e:
            LOG.error('Webhook send failed: %s', e)

    if args.smtp_host and args.smtp_sender and args.smtp_recipient:
        try:
            send_email(
                args.smtp_host, args.smtp_port,
                args.smtp_sender, args.smtp_recipient,
                args.smtp_password,
                f'Spool Drain Report — {datetime.now(tz=timezone.utc):%Y-%m-%d}',
                report
            )
            LOG.info('Email notification sent')
            sent = True
        except Exception as e:
            LOG.error('Email send failed: %s', e)

    if not sent:
        LOG.warning('No notification channel configured — printing to stdout')
        import re
        print(re.sub(r'<[^>]+>', '', report))
