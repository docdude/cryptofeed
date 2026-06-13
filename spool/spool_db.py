"""
SQLite state database for the spool drain system.

Tracks every finalized parquet file through its lifecycle:
    ready → acked → (row deleted, file removed from disk)

WAL mode is used for crash safety and concurrent-read support.
"""

import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

DB_PATH = os.environ.get('SPOOL_DB', '/mnt/market_data/.spool/state.db')


def _ensure_dir(path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)


def init_db(db_path: str = None):
    """Create the DB and tables if they don't exist."""
    db_path = db_path or DB_PATH
    _ensure_dir(db_path)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA busy_timeout=10000')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS spool_files (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            rel_path    TEXT UNIQUE NOT NULL,    -- relative to data_dir
            abs_path    TEXT NOT NULL,
            sha256      TEXT NOT NULL,
            size_bytes  INTEGER NOT NULL,
            mtime       REAL NOT NULL,           -- file mtime at scan
            state       TEXT NOT NULL DEFAULT 'ready',  -- ready | acked
            scanned_at  REAL NOT NULL,           -- unix ts when first seen
            acked_at    REAL,                    -- unix ts when ack received
            deleted_at  REAL                     -- unix ts when file removed
        )
    ''')
    conn.execute('''
        CREATE INDEX IF NOT EXISTS idx_state ON spool_files(state)
    ''')
    conn.execute('''
        CREATE INDEX IF NOT EXISTS idx_rel_path ON spool_files(rel_path)
    ''')
    conn.commit()
    conn.close()


@contextmanager
def get_conn(db_path: str = None):
    """Context manager yielding a connection with auto-commit/rollback."""
    db_path = db_path or DB_PATH
    conn = sqlite3.connect(db_path, timeout=30)
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA busy_timeout=10000')
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def register_file(rel_path: str, abs_path: str, sha256: str,
                  size_bytes: int, mtime: float, db_path: str = None):
    """Register a newly-found completed parquet file."""
    with get_conn(db_path) as conn:
        conn.execute('''
            INSERT OR IGNORE INTO spool_files
                (rel_path, abs_path, sha256, size_bytes, mtime, state, scanned_at)
            VALUES (?, ?, ?, ?, ?, 'ready', ?)
        ''', (rel_path, abs_path, sha256, size_bytes, mtime, time.time()))


def list_ready(db_path: str = None) -> list:
    """Return all files in 'ready' state, ordered by mtime (FIFO)."""
    with get_conn(db_path) as conn:
        rows = conn.execute('''
            SELECT id, rel_path, abs_path, sha256, size_bytes, mtime, scanned_at
            FROM spool_files
            WHERE state = 'ready'
            ORDER BY mtime ASC
        ''').fetchall()
        return [dict(r) for r in rows]


def ack_file(file_id: int, sha256_confirm: str, db_path: str = None) -> bool:
    """
    Mark a file as acknowledged. Verifies sha256 matches.
    Returns True if acked, False if checksum mismatch.
    """
    with get_conn(db_path) as conn:
        row = conn.execute(
            'SELECT sha256 FROM spool_files WHERE id = ? AND state = ?',
            (file_id, 'ready')
        ).fetchone()
        if row is None:
            return False
        if row['sha256'] != sha256_confirm:
            return False
        conn.execute(
            'UPDATE spool_files SET state = ?, acked_at = ? WHERE id = ?',
            ('acked', time.time(), file_id)
        )
        return True


def list_acked(db_path: str = None) -> list:
    """Return all files in 'acked' state, ready for deletion."""
    with get_conn(db_path) as conn:
        rows = conn.execute('''
            SELECT id, rel_path, abs_path, sha256, size_bytes, acked_at
            FROM spool_files
            WHERE state = 'acked'
            ORDER BY acked_at ASC
        ''').fetchall()
        return [dict(r) for r in rows]


def mark_deleted(file_id: int, db_path: str = None):
    """Mark file as deleted (preserves history for reporting)."""
    with get_conn(db_path) as conn:
        conn.execute(
            'UPDATE spool_files SET state = ?, deleted_at = ? WHERE id = ?',
            ('deleted', time.time(), file_id)
        )


def purge_old(days: int = 7, db_path: str = None):
    """Remove records older than `days` from the deleted state."""
    cutoff = time.time() - (days * 86400)
    with get_conn(db_path) as conn:
        conn.execute(
            'DELETE FROM spool_files WHERE state = ? AND deleted_at < ?',
            ('deleted', cutoff)
        )


def get_stats(db_path: str = None) -> dict:
    """Return summary counts for monitoring."""
    with get_conn(db_path) as conn:
        stats = {}
        for state in ('ready', 'acked', 'deleted'):
            row = conn.execute(
                'SELECT COUNT(*) as cnt, COALESCE(SUM(size_bytes),0) as total_bytes '
                'FROM spool_files WHERE state = ?', (state,)
            ).fetchone()
            stats[state] = {'count': row['cnt'], 'bytes': row['total_bytes']}
        return stats
