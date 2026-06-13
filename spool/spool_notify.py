#!/usr/bin/env python3
"""
spool_notify.py — Send a Telegram notification from systemd hooks.

Usage:
    python3 spool_notify.py "Service started on $(hostname)"
    python3 spool_notify.py --config /path/to/config.yaml "Custom message"

Reads telegram credentials from config.yaml (same as collector).
Designed to be called from systemd ExecStartPost/ExecStopPost/OnFailure.
"""

import json
import os
import socket
import sys
import urllib.request

import yaml

DEFAULT_CONFIG = '/home/cryptofeed/config.yaml'


def send_telegram(token: str, chat_id: str, message: str):
    url = f'https://api.telegram.org/bot{token}/sendMessage'
    data = json.dumps({
        'chat_id': chat_id,
        'text': message,
        'parse_mode': 'HTML',
    }).encode()
    req = urllib.request.Request(url, data=data, method='POST',
                                headers={'Content-Type': 'application/json'})
    urllib.request.urlopen(req, timeout=10)


def main():
    config_path = DEFAULT_CONFIG
    args = sys.argv[1:]

    # Parse optional --config flag
    if '--config' in args:
        idx = args.index('--config')
        config_path = args[idx + 1]
        args = args[:idx] + args[idx + 2:]

    message = ' '.join(args) if args else f'Service event on {socket.gethostname()}'

    if not os.path.exists(config_path):
        print(f'Config not found: {config_path}', file=sys.stderr)
        sys.exit(1)

    with open(config_path) as f:
        cfg = yaml.safe_load(f) or {}

    tg = cfg.get('telegram', {})
    token = str(tg.get('token', ''))
    chat_id = str(tg.get('chat_id', ''))

    if not token or not chat_id:
        print('Telegram credentials missing in config', file=sys.stderr)
        sys.exit(1)

    try:
        send_telegram(token, chat_id, message)
    except Exception as e:
        print(f'Send failed: {e}', file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
