#!/usr/bin/env python3
"""
spool_serve.py — VM-side CLI interface for the drain client.

The local drain client calls these commands over SSH:
    ssh vm "python3 /home/cryptofeed/spool/spool_serve.py list"
    ssh vm "python3 /home/cryptofeed/spool/spool_serve.py ack <id> <sha256>"
    ssh vm "python3 /home/cryptofeed/spool/spool_serve.py stats"

All output is JSON for easy parsing by the drain client.
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import spool_db

DEFAULT_DATA_DIR = '/mnt/market_data'


def cmd_list(db_path: str):
    """List all files ready for drain (FIFO order)."""
    rows = spool_db.list_ready(db_path)
    print(json.dumps(rows))


def cmd_ack(file_id: int, sha256_confirm: str, db_path: str):
    """Acknowledge receipt and integrity of a file."""
    result = spool_db.ack_file(file_id, sha256_confirm, db_path)
    if result:
        print(json.dumps({'status': 'ok', 'id': file_id}))
    else:
        print(json.dumps({'status': 'error', 'id': file_id,
                          'message': 'checksum mismatch or file not in ready state'}))
        sys.exit(1)


def cmd_ack_batch(acks_json: str, db_path: str):
    """Acknowledge multiple files at once. Input: JSON array of [id, sha256] pairs."""
    acks = json.loads(acks_json)
    results = []
    for file_id, sha256_confirm in acks:
        ok = spool_db.ack_file(file_id, sha256_confirm, db_path)
        results.append({'id': file_id, 'status': 'ok' if ok else 'error'})
    print(json.dumps(results))
    if any(r['status'] == 'error' for r in results):
        sys.exit(1)


def cmd_stats(db_path: str):
    """Print queue statistics."""
    stats = spool_db.get_stats(db_path)
    print(json.dumps(stats))


def cmd_cleanup(db_path: str):
    """Delete acked files from disk and mark as deleted in DB (history preserved 7d)."""
    acked = spool_db.list_acked(db_path)
    deleted = 0
    errors = 0
    for row in acked:
        abs_path = row['abs_path']
        try:
            if os.path.exists(abs_path):
                os.remove(abs_path)
            spool_db.mark_deleted(row['id'], db_path)
            deleted += 1
        except OSError as e:
            errors += 1
            print(json.dumps({'error': f'Failed to delete {abs_path}: {e}'}),
                  file=sys.stderr)
    # Purge history older than 7 days
    spool_db.purge_old(days=7, db_path=db_path)
    print(json.dumps({'deleted': deleted, 'errors': errors}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Spool serve — CLI for drain client')
    parser.add_argument('--data-dir', default=DEFAULT_DATA_DIR)
    parser.add_argument('--db', default=None)

    sub = parser.add_subparsers(dest='command')

    sub.add_parser('list', help='List files ready for drain')
    sub.add_parser('stats', help='Show queue statistics')
    sub.add_parser('cleanup', help='Delete acked files from disk')

    ack_p = sub.add_parser('ack', help='Acknowledge a single file')
    ack_p.add_argument('file_id', type=int)
    ack_p.add_argument('sha256')

    ack_batch_p = sub.add_parser('ack-batch', help='Acknowledge multiple files')
    ack_batch_p.add_argument('acks_json', help='JSON array of [id, sha256] pairs')

    args = parser.parse_args()
    db_path = args.db or os.path.join(args.data_dir, '.spool', 'state.db')

    spool_db.init_db(db_path)

    if args.command == 'list':
        cmd_list(db_path)
    elif args.command == 'ack':
        cmd_ack(args.file_id, args.sha256, db_path)
    elif args.command == 'ack-batch':
        cmd_ack_batch(args.acks_json, db_path)
    elif args.command == 'stats':
        cmd_stats(db_path)
    elif args.command == 'cleanup':
        cmd_cleanup(db_path)
    else:
        parser.print_help()
        sys.exit(1)
