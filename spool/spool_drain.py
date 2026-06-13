#!/usr/bin/env python3
"""
spool_drain.py — Local server drain client

Connects to the VM via SSH, pulls completed parquet files, verifies SHA256
integrity, acknowledges receipt, and triggers remote cleanup.

Designed to be robust against:
  - Network interruptions (retry with exponential backoff)
  - Local server power loss (incomplete transfers are re-attempted)
  - Partial failures (ack only verified files, leave others for next run)

Usage (run via cron or systemd timer every 5–15 minutes):
    python3 spool_drain.py --host <vm-ip> --local-dir /data/market_data

Or continuous mode:
    python3 spool_drain.py --host <vm-ip> --local-dir /data/market_data --loop --interval 300

Environment:
    SPOOL_SSH_KEY      Path to SSH private key (default: ~/.ssh/id_ed25519)
    SPOOL_SSH_USER     SSH user (default: root)
    SPOOL_SSH_PORT     SSH port (default: 22)
    SPOOL_VM_HOST      VM hostname/IP (alternative to --host)
    SPOOL_NOTIFY_URL   Telegram/webhook URL for notifications (optional)
"""

import argparse
import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

LOG = logging.getLogger('spool_drain')
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(name)s %(levelname)s %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# Lockfile to prevent concurrent drain runs
LOCK_FILE = '/tmp/spool_drain.lock'
DEFAULT_CONFIG = '/home/cryptofeed/config.yaml'


def load_telegram_config(config_path: str) -> tuple:
    """Load telegram token and chat_id from config.yaml."""
    if not config_path or not os.path.exists(config_path):
        LOG.debug('Telegram config not found at %s — notifications disabled', config_path)
        return '', ''
    with open(config_path) as f:
        cfg = yaml.safe_load(f) or {}
    tg = cfg.get('telegram', {})
    token = str(tg.get('token', ''))
    chat_id = str(tg.get('chat_id', ''))
    if not token or not chat_id:
        LOG.warning('Telegram config incomplete in %s (token=%s, chat_id=%s)',
                    config_path, bool(token), bool(chat_id))
    return token, chat_id


class DrainConfig:
    """Configuration for the drain client."""

    def __init__(self, host: str, local_dir: str, ssh_key: str = None,
                 ssh_user: str = None, ssh_port: int = None,
                 remote_python: str = '/home/cryptofeed/.venv/bin/python3',
                 remote_spool_dir: str = '/home/cryptofeed/spool',
                 remote_data_dir: str = '/mnt/market_data',
                 batch_size: int = 50,
                 max_retries: int = 5,
                 notify_url: str = None,
                 config_path: str = None):
        self.host = host or os.environ.get('SPOOL_VM_HOST', '')
        self.local_dir = local_dir
        self.ssh_key = ssh_key or os.environ.get('SPOOL_SSH_KEY', os.path.expanduser('~/.ssh/id_ed25519'))
        self.ssh_user = ssh_user or os.environ.get('SPOOL_SSH_USER', 'root')
        self.ssh_port = ssh_port or int(os.environ.get('SPOOL_SSH_PORT', '22'))
        self.remote_python = remote_python
        self.remote_spool_dir = remote_spool_dir
        self.remote_data_dir = remote_data_dir
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.notify_url = notify_url or os.environ.get('SPOOL_NOTIFY_URL', '')
        self.config_path = config_path or DEFAULT_CONFIG


class LockError(Exception):
    pass


def acquire_lock(lock_path: str = LOCK_FILE) -> int:
    """Acquire a lockfile. Raises LockError if already held."""
    if os.path.exists(lock_path):
        # Check if the PID is still alive
        try:
            with open(lock_path) as f:
                pid = int(f.read().strip())
            os.kill(pid, 0)  # signal 0 = check existence
            raise LockError(f'Another drain process is running (pid={pid})')
        except (ValueError, ProcessLookupError, PermissionError):
            # Stale lockfile — remove it
            os.remove(lock_path)
            LOG.warning('Removed stale lockfile (pid no longer exists)')

    with open(lock_path, 'w') as f:
        f.write(str(os.getpid()))
    return os.getpid()


def release_lock(lock_path: str = LOCK_FILE):
    """Release the lockfile."""
    try:
        os.remove(lock_path)
    except OSError:
        pass


def sha256_file(filepath: str, chunk_size: int = 1 << 20) -> str:
    """Compute SHA256 hex digest of a local file."""
    h = hashlib.sha256()
    with open(filepath, 'rb') as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


class SSHClient:
    """Thin wrapper around SSH/rsync subprocess calls."""

    def __init__(self, config: DrainConfig):
        self.config = config
        self._ssh_opts = [
            '-o', 'BatchMode=yes',
            '-o', 'StrictHostKeyChecking=accept-new',
            '-o', 'ConnectTimeout=15',
            '-o', 'ServerAliveInterval=30',
            '-o', 'ServerAliveCountMax=3',
            '-i', config.ssh_key,
            '-p', str(config.ssh_port),
        ]

    def _ssh_target(self) -> str:
        return f'{self.config.ssh_user}@{self.config.host}'

    def run_remote(self, cmd: str, timeout: int = 60) -> str:
        """Run a command on the VM via SSH. Returns stdout."""
        full_cmd = ['ssh'] + self._ssh_opts + [self._ssh_target(), cmd]
        LOG.debug('SSH: %s', cmd)
        result = subprocess.run(
            full_cmd,
            capture_output=True, text=True, timeout=timeout
        )
        if result.returncode != 0:
            raise RuntimeError(
                f'SSH command failed (rc={result.returncode}): {result.stderr.strip()}'
            )
        return result.stdout

    def rsync_file(self, remote_path: str, local_path: str, timeout: int = 300) -> bool:
        """
        rsync a single file from VM to local. Uses partial/resume.
        Returns True on success.
        """
        os.makedirs(os.path.dirname(local_path), exist_ok=True)

        # Use a .partial suffix during transfer, rename on completion
        partial_path = local_path + '.partial'

        ssh_cmd = f'ssh {" ".join(self._ssh_opts)}'
        rsync_cmd = [
            'rsync',
            '-avz',                     # archive, verbose, compress
            '--partial',                # keep partial files on interrupt
            '--partial-dir=.rsync-partial',
            '--timeout=120',            # I/O timeout
            '-e', ssh_cmd,
            f'{self._ssh_target()}:{remote_path}',
            partial_path,
        ]

        LOG.debug('rsync: %s -> %s', remote_path, partial_path)
        result = subprocess.run(rsync_cmd, capture_output=True, text=True, timeout=timeout)

        if result.returncode == 0 and os.path.exists(partial_path):
            # Atomic rename: only visible to readers once fully transferred
            os.replace(partial_path, local_path)
            return True
        else:
            LOG.warning('rsync failed (rc=%d): %s', result.returncode, result.stderr.strip())
            # Clean up failed partial
            if os.path.exists(partial_path):
                os.remove(partial_path)
            return False

    def test_connection(self) -> bool:
        """Test SSH connectivity."""
        try:
            self.run_remote('echo ok', timeout=15)
            return True
        except (RuntimeError, subprocess.TimeoutExpired, OSError):
            return False


def drain_once(config: DrainConfig) -> dict:
    """
    Single drain pass:
      1. Query VM for ready files
      2. rsync each to local (up to batch_size)
      3. Verify SHA256
      4. Batch-ack verified files
      5. Trigger cleanup on VM

    Returns summary dict.
    """
    ssh = SSHClient(config)
    summary = {
        'started_at': time.time(),
        'files_transferred': 0,
        'files_verified': 0,
        'files_failed': 0,
        'bytes_transferred': 0,
        'errors': [],
    }

    # 1. Get list of ready files
    serve_cmd = f'{config.remote_python} {config.remote_spool_dir}/spool_serve.py --data-dir {config.remote_data_dir} list'
    try:
        raw = ssh.run_remote(serve_cmd, timeout=30)
        ready_files = json.loads(raw)
    except (RuntimeError, json.JSONDecodeError) as e:
        summary['errors'].append(f'Failed to list ready files: {e}')
        LOG.error('Failed to get ready list: %s', e)
        return summary

    if not ready_files:
        LOG.info('No files ready for drain')
        return summary

    LOG.info('%d files ready for drain', len(ready_files))

    # 2 & 3. Transfer and verify (FIFO order, limited to batch_size)
    acks = []  # [(file_id, sha256), ...]

    for entry in ready_files[:config.batch_size]:
        file_id = entry['id']
        rel_path = entry['rel_path']
        remote_abs = entry['abs_path']
        expected_sha = entry['sha256']
        expected_size = entry['size_bytes']

        local_path = os.path.join(config.local_dir, rel_path)

        # Skip if already exists locally and matches (idempotent re-run)
        if os.path.exists(local_path):
            try:
                local_sha = sha256_file(local_path)
                if local_sha == expected_sha:
                    LOG.info('Already verified locally: %s', rel_path)
                    acks.append((file_id, local_sha))
                    summary['files_verified'] += 1
                    continue
                else:
                    # Corrupted local copy, re-download
                    LOG.warning('Local copy corrupted, re-downloading: %s', rel_path)
                    os.remove(local_path)
            except OSError:
                pass

        # Transfer
        success = False
        for attempt in range(config.max_retries):
            try:
                if ssh.rsync_file(remote_abs, local_path):
                    success = True
                    break
            except subprocess.TimeoutExpired:
                LOG.warning('rsync timeout for %s (attempt %d/%d)',
                            rel_path, attempt + 1, config.max_retries)
            except OSError as e:
                LOG.warning('rsync error for %s: %s (attempt %d/%d)',
                            rel_path, e, attempt + 1, config.max_retries)

            # Exponential backoff: 5s, 10s, 20s, 40s, 80s
            if attempt < config.max_retries - 1:
                wait = 5 * (2 ** attempt)
                LOG.info('Retrying in %ds...', wait)
                time.sleep(wait)

        if not success:
            summary['files_failed'] += 1
            summary['errors'].append(f'Transfer failed after {config.max_retries} attempts: {rel_path}')
            LOG.error('Failed to transfer: %s', rel_path)
            continue

        summary['files_transferred'] += 1
        summary['bytes_transferred'] += expected_size

        # Verify
        try:
            local_sha = sha256_file(local_path)
        except OSError as e:
            summary['files_failed'] += 1
            summary['errors'].append(f'Cannot read transferred file: {rel_path}: {e}')
            continue

        if local_sha != expected_sha:
            summary['files_failed'] += 1
            summary['errors'].append(
                f'SHA256 MISMATCH: {rel_path} (expected={expected_sha[:12]}, got={local_sha[:12]})'
            )
            LOG.error('INTEGRITY FAILURE: %s', rel_path)
            # Remove corrupted file
            os.remove(local_path)
            continue

        LOG.info('Verified: %s (%s)', rel_path, local_sha[:12])
        acks.append((file_id, local_sha))
        summary['files_verified'] += 1

    # 4. Batch-ack all verified files
    if acks:
        acks_json = json.dumps(acks)
        ack_cmd = (
            f'{config.remote_python} {config.remote_spool_dir}/spool_serve.py '
            f'--data-dir {config.remote_data_dir} ack-batch \'{acks_json}\''
        )
        try:
            result = ssh.run_remote(ack_cmd, timeout=30)
            LOG.info('Batch ack result: %s', result.strip())
        except RuntimeError as e:
            summary['errors'].append(f'Batch ack failed: {e}')
            LOG.error('Batch ack failed: %s', e)

    # 5. Trigger cleanup
    if acks:
        cleanup_cmd = (
            f'{config.remote_python} {config.remote_spool_dir}/spool_serve.py '
            f'--data-dir {config.remote_data_dir} cleanup'
        )
        try:
            result = ssh.run_remote(cleanup_cmd, timeout=30)
            LOG.info('Cleanup result: %s', result.strip())
        except RuntimeError as e:
            summary['errors'].append(f'Cleanup failed (non-critical): {e}')
            LOG.warning('Cleanup failed: %s', e)

    summary['finished_at'] = time.time()
    summary['duration_s'] = summary['finished_at'] - summary['started_at']
    return summary


def send_notification(config: DrainConfig, message: str):
    """Send a notification via Telegram (from config.yaml) or generic webhook."""
    import urllib.request
    import urllib.parse

    # Try Telegram from config.yaml first
    tg_token, tg_chat_id = load_telegram_config(
        getattr(config, 'config_path', DEFAULT_CONFIG)
    )
    if tg_token and tg_chat_id:
        try:
            url = f'https://api.telegram.org/bot{tg_token}/sendMessage'
            data = json.dumps({
                'chat_id': tg_chat_id,
                'text': message,
                'parse_mode': 'HTML',
            }).encode()
            req = urllib.request.Request(url, data=data, method='POST',
                                        headers={'Content-Type': 'application/json'})
            urllib.request.urlopen(req, timeout=10)
            return
        except Exception as e:
            LOG.warning('Telegram notification failed: %s', e)

    # Fallback to notify_url if set
    if not config.notify_url:
        return
    try:
        if 'api.telegram.org' in config.notify_url:
            url = config.notify_url
            data = json.dumps({'text': message, 'parse_mode': 'HTML'}).encode()
            req = urllib.request.Request(url, data=data, method='POST',
                                        headers={'Content-Type': 'application/json'})
        else:
            data = json.dumps({'text': message}).encode()
            req = urllib.request.Request(
                config.notify_url, data=data, method='POST',
                headers={'Content-Type': 'application/json'}
            )
        urllib.request.urlopen(req, timeout=10)
    except Exception as e:
        LOG.warning('Notification failed: %s', e)


def format_summary(summary: dict) -> str:
    """Format a drain summary for logging/notification."""
    ts = datetime.fromtimestamp(summary.get('started_at', 0), tz=timezone.utc)
    lines = [
        f"<b>Spool Drain Report</b> — {ts:%Y-%m-%d %H:%M UTC}",
        f"Transferred: {summary['files_transferred']}",
        f"Verified: {summary['files_verified']}",
        f"Failed: {summary['files_failed']}",
        f"Bytes: {summary['bytes_transferred'] / 1024 / 1024:.1f} MB",
        f"Duration: {summary.get('duration_s', 0):.1f}s",
    ]
    if summary.get('errors'):
        lines.append(f"Errors: {'; '.join(summary['errors'][:3])}")
    return '\n'.join(lines)


def run_drain(config: DrainConfig):
    """Single drain pass with locking and notifications."""
    try:
        acquire_lock()
    except LockError as e:
        LOG.warning('Skipping: %s', e)
        return

    try:
        # Test connectivity first
        ssh = SSHClient(config)
        if not ssh.test_connection():
            LOG.error('Cannot connect to VM at %s:%d', config.host, config.ssh_port)
            send_notification(config, f'⚠️ Spool drain: cannot reach VM ({config.host})')
            return

        summary = drain_once(config)

        # Log summary
        LOG.info('Drain complete: %d transferred, %d verified, %d failed',
                 summary['files_transferred'], summary['files_verified'],
                 summary['files_failed'])

        # Notify on failures or if meaningful work was done
        if summary['files_failed'] > 0:
            send_notification(config, format_summary(summary))
        elif summary['files_transferred'] > 0:
            send_notification(config, format_summary(summary))

    except Exception:
        LOG.exception('Unhandled error in drain')
        send_notification(config, '🚨 Spool drain crashed — check logs')
    finally:
        release_lock()


def run_loop(config: DrainConfig, interval: int = 300):
    """Continuous drain loop with backoff on repeated failures."""
    consecutive_failures = 0
    max_backoff = 1800  # cap at 30 minutes

    while True:
        try:
            acquire_lock()
        except LockError:
            time.sleep(60)
            continue

        try:
            ssh = SSHClient(config)
            if not ssh.test_connection():
                consecutive_failures += 1
                backoff = min(interval * (2 ** min(consecutive_failures, 5)), max_backoff)
                LOG.warning('VM unreachable, backing off %ds (failures=%d)',
                            backoff, consecutive_failures)
                release_lock()
                time.sleep(backoff)
                continue

            summary = drain_once(config)
            consecutive_failures = 0

            if summary['files_failed'] > 0:
                send_notification(config, format_summary(summary))

        except Exception:
            LOG.exception('Error in drain loop')
            consecutive_failures += 1
        finally:
            release_lock()

        time.sleep(interval)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description='Spool drain — pull verified parquet files from VM',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__
    )
    parser.add_argument('--host', required=False,
                        help='VM hostname/IP (or set SPOOL_VM_HOST)')
    parser.add_argument('--local-dir', required=True,
                        help='Local directory to store drained parquet files')
    parser.add_argument('--ssh-key', default=None,
                        help='Path to SSH private key')
    parser.add_argument('--ssh-user', default=None,
                        help='SSH username (default: root)')
    parser.add_argument('--ssh-port', type=int, default=None,
                        help='SSH port (default: 22)')
    parser.add_argument('--remote-spool-dir', default='/home/cryptofeed/spool',
                        help='Path to spool scripts on VM')
    parser.add_argument('--remote-data-dir', default='/mnt/market_data',
                        help='Path to data directory on VM')
    parser.add_argument('--batch-size', type=int, default=50,
                        help='Max files to transfer per run (default: 50)')
    parser.add_argument('--max-retries', type=int, default=5,
                        help='Max retries per file transfer (default: 5)')
    parser.add_argument('--loop', action='store_true',
                        help='Run continuously instead of once')
    parser.add_argument('--interval', type=int, default=300,
                        help='Seconds between drain passes in loop mode')
    parser.add_argument('--notify-url', default=None,
                        help='Telegram/webhook URL for notifications')
    parser.add_argument('--config', default=DEFAULT_CONFIG,
                        help='Path to config.yaml with telegram credentials')

    args = parser.parse_args()

    if not args.host and not os.environ.get('SPOOL_VM_HOST'):
        parser.error('--host is required (or set SPOOL_VM_HOST)')

    config = DrainConfig(
        host=args.host,
        local_dir=args.local_dir,
        ssh_key=args.ssh_key,
        ssh_user=args.ssh_user,
        ssh_port=args.ssh_port,
        remote_spool_dir=args.remote_spool_dir,
        remote_data_dir=args.remote_data_dir,
        batch_size=args.batch_size,
        max_retries=args.max_retries,
        notify_url=args.notify_url,
        config_path=args.config,
    )

    os.makedirs(config.local_dir, exist_ok=True)

    if args.loop:
        run_loop(config, args.interval)
    else:
        run_drain(config)
