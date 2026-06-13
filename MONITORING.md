# Data Integrity Monitoring

Automated monitoring system that tracks data quality metrics persistently,
independent of the spool drain. Even after parquet files are drained to
ryanserver, the metrics remain in `metrics.db` as a permanent audit trail.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         Hetzner VM                                           │
│                                                                             │
│  collector.py → .parquet (hourly roll)                                      │
│       │                                                                     │
│       ├── collector.log (disconnect events)                                 │
│       │                                                                     │
│       ▼                                                                     │
│  spool-stats.timer (every hour at :05)                                      │
│    → spool_stats.py                                                         │
│       • reads each new .parquet with duckdb                                 │
│       • computes rows, coverage, max_gap, gap_count, file_size              │
│       • parses collector.log for disconnect events                          │
│       • stores everything in metrics.db                                     │
│                                                                             │
│  spool-integrity-report.timer (daily 08:00 UTC)                             │
│    → spool_integrity_report.py                                              │
│       • queries last 24h from metrics.db                                    │
│       • per-stream: coverage %, gaps, worst gap, row count                  │
│       • disconnect summary                                                  │
│       • disk usage + drain stats                                            │
│       • sends Telegram report                                               │
│                                                                             │
│  spool-watchdog.timer (every 3 min)                                         │
│    → spool_watchdog.py                                                      │
│       • checks .tmp mtime (book snapshots)                                  │
│       • alerts if any book stream stale > 2 min                             │
│       • 15 min cooldown between alerts                                      │
│                                                                             │
│  metrics.db  ← persists through drain (permanent audit trail)               │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Components

### 1. `spool_stats.py` — Hourly Stats Collector

Location: `/home/cryptofeed/spool/spool_stats.py`  
Schedule: Every hour at :05 (via `spool-stats.timer`)  
DB: `/mnt/market_data/.spool/metrics.db`

Processes newly finalized `.parquet` files and logs:
- Row count, min/max timestamp, data span
- Maximum interior gap and count of gaps exceeding thresholds
- File size
- Disconnect events from `collector.log`

**Gap thresholds (only flags real outages):**

| Stream type | Threshold | Rationale |
|-------------|-----------|-----------|
| `book_snapshots` | 60s | Books arrive every ~3s continuously |
| `trades/COINBASE` | 300s | BTC-USD trades multiple times per second |
| `trades/BINANCE_US` | 1800s | Sparse market, 15-30 min between trades is normal |

### 2. `spool_integrity_report.py` — Daily Telegram Report

Location: `/home/cryptofeed/spool/spool_integrity_report.py`  
Schedule: Daily at 08:00 UTC (via `spool-integrity-report.timer`)

Queries `metrics.db` for the configured window and sends a Telegram summary.

**Issues flagged:**
- Book stream coverage < 95%
- Any book stream with gap_count > 0
- Disconnects > 0
- Disk usage > 80%

### 3. `spool_watchdog.py` — Real-Time Feed Alert

Location: `/home/cryptofeed/spool/spool_watchdog.py`  
Schedule: Every 3 min (via `spool-watchdog.timer`)

Checks `.tmp` mtime for book snapshot streams only. If any book `.tmp` is
untouched for >2 minutes, sends an immediate Telegram alert. Books are the
reliable heartbeat — they share a WebSocket with trades, so dead books = dead
connection.

**Cooldown:** 15 minutes between alerts (no spam).

---

## Database Schema (`metrics.db`)

```sql
-- Per-file stats (one row per finalized .parquet file, forever)
CREATE TABLE file_stats (
    path        TEXT PRIMARY KEY,
    stream      TEXT NOT NULL,      -- e.g. "book_snapshots/COINBASE/BTC-USD"
    kind        TEXT NOT NULL,      -- "book_snapshots" or "trades"
    exchange    TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    rows        INTEGER NOT NULL,
    ts_min      REAL NOT NULL,      -- epoch of first row
    ts_max      REAL NOT NULL,      -- epoch of last row
    max_gap     REAL NOT NULL,      -- seconds
    gap_count   INTEGER NOT NULL,   -- gaps exceeding threshold
    file_size   INTEGER NOT NULL,   -- bytes
    analyzed_at TEXT NOT NULL        -- ISO timestamp
);

-- Connection drop events (parsed from collector.log)
CREATE TABLE disconnects (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   TEXT NOT NULL,
    conn_id     TEXT NOT NULL,      -- e.g. "COINBASE.ws.3"
    message     TEXT
);

-- Tracks how far we've read in collector.log (survives log rotation)
CREATE TABLE log_cursor (
    id      INTEGER PRIMARY KEY CHECK (id = 1),
    offset  INTEGER NOT NULL DEFAULT 0
);
```

---

## Systemd Units

| Unit | Schedule | Purpose |
|------|----------|---------|
| `spool-stats.timer` | `*:05` (hourly) | Analyze new parquets → metrics.db |
| `spool-integrity-report.timer` | `08:00 UTC` daily | Telegram summary |
| `spool-watchdog.timer` | every 3 min | Real-time stale feed alert |

---

## Manual CLI

```bash
cd /home/cryptofeed

# ─── Stats Collector ───────────────────────────────────────────────────────
# Run manually (analyzes any un-processed parquets right now)
.venv/bin/python3 spool/spool_stats.py

# Custom data dir / db path
.venv/bin/python3 spool/spool_stats.py --data-dir /mnt/market_data --db /mnt/market_data/.spool/metrics.db

# ─── Integrity Report ─────────────────────────────────────────────────────
# Print report to terminal (no Telegram)
.venv/bin/python3 spool/spool_integrity_report.py --stdout

# Look back 48 hours instead of default 24
.venv/bin/python3 spool/spool_integrity_report.py --stdout --hours 48

# Send report via Telegram
.venv/bin/python3 spool/spool_integrity_report.py

# ─── Watchdog ─────────────────────────────────────────────────────────────
# Manual check (alerts only if feeds stale)
.venv/bin/python3 spool/spool_watchdog.py

# ─── Query metrics.db directly ────────────────────────────────────────────
# Total rows collected per stream (all time)
.venv/bin/python3 -c "
import sqlite3
conn = sqlite3.connect('/mnt/market_data/.spool/metrics.db')
for r in conn.execute('SELECT stream, sum(rows), count(*) FROM file_stats GROUP BY stream'):
    print(f'{r[0]:40} {r[1]:>10,} rows  ({r[2]} files)')
"

# Worst gaps in last 24h
.venv/bin/python3 -c "
import sqlite3, time
conn = sqlite3.connect('/mnt/market_data/.spool/metrics.db')
cutoff = time.time() - 86400
for r in conn.execute('''
    SELECT stream, max(max_gap), sum(gap_count)
    FROM file_stats WHERE ts_min >= ? GROUP BY stream ORDER BY max(max_gap) DESC
''', (cutoff,)):
    print(f'{r[0]:40} worst_gap={r[1]:.0f}s  gaps={r[2]}')
"

# Disconnect history
.venv/bin/python3 -c "
import sqlite3
conn = sqlite3.connect('/mnt/market_data/.spool/metrics.db')
for r in conn.execute('SELECT timestamp, conn_id FROM disconnects ORDER BY timestamp DESC LIMIT 20'):
    print(f'{r[0]}  {r[1]}')
"

# ─── Timer status ─────────────────────────────────────────────────────────
systemctl list-timers 'spool-*' --no-pager
journalctl -u spool-stats --since "1 hour ago" --no-pager
journalctl -u spool-integrity-report --since "1 day ago" --no-pager
journalctl -u spool-watchdog --since "10 min ago" --no-pager
```

---

## Configuration

All Telegram credentials are read from `/home/cryptofeed/config.yaml`:

```yaml
telegram:
    token: "your-bot-token"
    chat_id: "your-chat-id"
```

The watchdog also reads this via `--config` flag (defaults to `/home/cryptofeed/config.yaml`).

---

## Data Lifecycle & Retention

```
.tmp (active writer) → .parquet (finalized, hourly roll)
                            │
                            ├── spool_stats.py analyzes → metrics.db (permanent)
                            │
                            ├── spool_scan.py registers → state.db (for drain)
                            │
                            └── spool_drain.py transfers to ryanserver
                                    │
                                    └── spool_serve.py cleanup → file deleted from VM
                                            │
                                            └── metrics.db STILL HAS the stats ✓
```

**Key point:** `metrics.db` stores per-file stats independently of the file's
existence on disk. Once a file is analyzed, its metrics persist forever — even
after drain deletes the `.parquet`. This is the permanent audit trail.

---

## Troubleshooting

| Symptom | Check |
|---------|-------|
| No report at 08:00 | `journalctl -u spool-integrity-report` |
| Report shows "No finalized data" | Stats timer may not have run — check `journalctl -u spool-stats` |
| Watchdog spamming alerts | Feed is genuinely dead — check `systemctl status cryptofeed` |
| metrics.db missing | First run: `.venv/bin/python3 spool/spool_stats.py` to create it |
| Report shows 0 disconnects but dashboard showed gaps | Log was truncated before stats ran — gaps still show in `file_stats.max_gap` |
| Disk filling up | Drain timer not running on ryanserver — check client side |
