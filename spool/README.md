# FIFO Spool Drain System

Robust file transfer pipeline: VM (Hetzner) → Local Server, with SHA256
integrity verification and crash-safe state tracking.

## Architecture

```
┌─────────────────────── HETZNER VM (always on) ───────────────────────┐
│                                                                       │
│  collector.py ──writes──► /mnt/market_data/                          │
│                            ├── trades/COINBASE/BTC-USD/*.parquet      │
│                            ├── book_snapshots/...                     │
│                            └── .spool/state.db   ◄── spool_scan      │
│                                                                       │
│  [spool-scan.timer]     every 5min: find new .parquet, SHA256, DB    │
│  [spool-cleanup.timer]  every 30min: delete acked files from disk    │
│                                                                       │
│  spool_serve.py  ◄── SSH commands from local server                  │
│    ├── list      → JSON of ready files + checksums                   │
│    ├── ack-batch → mark files as verified                            │
│    └── cleanup   → delete acked files                                │
│                                                                       │
└───────────────────────────────────────────────────────────────────────┘
                              │ SSH + rsync
                              ▼
┌─────────────── LOCAL SERVER (intermittent) ───────────────────────────┐
│                                                                       │
│  [spool-drain.timer]  every 10min:                                   │
│    1. SSH → list ready files                                         │
│    2. rsync each file (with resume)                                  │
│    3. Verify SHA256 locally                                          │
│    4. SSH → ack-batch verified files                                 │
│    5. SSH → cleanup (deletes from VM)                                │
│                                                                       │
│  Result: /data/market_data/ mirrors the VM layout                    │
│                                                                       │
└───────────────────────────────────────────────────────────────────────┘
```

## State Machine (per file)

```
[collector writes .tmp] → [rolled to .parquet] → READY → ACKED → DELETED
                                                   │        │        │
                                            spool_scan  spool_drain  spool_cleanup
```

## Robustness Guarantees

| Failure Mode | Behavior |
|---|---|
| Local server offline | VM accumulates files in `ready` state; drain resumes automatically when connectivity returns |
| Network interruption mid-transfer | rsync `--partial` preserves progress; next run resumes from where it left off |
| Local server power loss | Incomplete files have `.partial` suffix and are never acked; re-downloaded on next run |
| VM crash | Only the current `.parquet.tmp` (≤1h of data) is lost; all finalized `.parquet` files are intact |
| SHA256 mismatch | File is NOT acked, corrupted local copy is deleted, re-attempted next run |
| Concurrent drain runs | Lockfile prevents overlap |
| Disk full on VM | Daily report alerts when >80% used; queue backlog warning at >200 files |

## Setup

### Prerequisites

- Python 3.8+ on both machines
- `rsync` on local server
- SSH key-based auth from local server → VM (no password)

### 1. VM Side (this machine)

```bash
cd /home/cryptofeed/spool
chmod +x install_vm.sh
sudo bash install_vm.sh
```

This will:
- Initialize the SQLite state database
- Run an initial scan of existing parquet files
- Install and enable systemd timers

### 2. Local Server Side

Copy `spool_drain.py` to your local server:

```bash
scp root@YOUR_VM_IP:/home/cryptofeed/spool/spool_drain.py /usr/local/bin/
```

Edit the systemd unit template and install:

```bash
# Edit for your setup:
sudo cp spool-drain.service /etc/systemd/system/
sudo cp spool-drain.timer /etc/systemd/system/
sudo systemctl edit spool-drain.service  # adjust paths, user, VM IP

sudo systemctl daemon-reload
sudo systemctl enable --now spool-drain.timer
```

Or run manually / via cron:

```bash
# Cron (every 10 min):
*/10 * * * * /usr/bin/python3 /usr/local/bin/spool_drain.py \
    --host YOUR_VM_IP \
    --local-dir /data/market_data \
    --ssh-user root \
    >> /var/log/spool-drain.log 2>&1
```

### 3. Notifications (Optional)

#### Telegram Bot

1. Create a bot via @BotFather, get the token
2. Get your chat ID (message @userinfobot)
3. Set environment variables:

```bash
export TELEGRAM_BOT_TOKEN="123456:ABC..."
export TELEGRAM_CHAT_ID="-100..."
```

#### Daily Report (VM cron)

```bash
# Daily at 08:00 UTC:
0 8 * * * python3 /home/cryptofeed/spool/spool_daily_report.py \
    --telegram-token "$TELEGRAM_BOT_TOKEN" \
    --telegram-chat-id "$TELEGRAM_CHAT_ID"
```

Or test it now:
```bash
python3 spool_daily_report.py --stdout
```

## Manual Operations

```bash
# Check queue status:
python3 spool_serve.py --data-dir /mnt/market_data stats

# List pending files:
python3 spool_serve.py --data-dir /mnt/market_data list | python3 -m json.tool

# Force a scan now:
python3 spool_scan.py --data-dir /mnt/market_data --once

# Force cleanup now:
python3 spool_serve.py --data-dir /mnt/market_data cleanup

# Daily report to stdout:
python3 spool_daily_report.py --stdout

# Check systemd timer status:
systemctl list-timers 'spool-*'
journalctl -u spool-scan --since "1 hour ago"
journalctl -u spool-cleanup --since "1 hour ago"
```

## File Layout

```
/home/cryptofeed/spool/
├── spool_db.py              # SQLite state management
├── spool_scan.py            # VM: find + hash completed files
├── spool_serve.py           # VM: CLI for drain client (list/ack/cleanup)
├── spool_drain.py           # LOCAL: pull, verify, ack
├── spool_daily_report.py    # Notification/reporting
├── install_vm.sh            # VM setup script
├── README.md                # This file
└── systemd/
    ├── spool-scan.service
    ├── spool-scan.timer
    ├── spool-cleanup.service
    ├── spool-cleanup.timer
    ├── spool-drain.service   # Template for local server
    └── spool-drain.timer     # Template for local server
```

## Tuning

| Parameter | Default | Notes |
|---|---|---|
| Scan interval | 5 min | VM timer; lower = faster drain, more CPU |
| Drain interval | 10 min | Local timer; balance between freshness and SSH overhead |
| Cleanup interval | 30 min | VM timer; no rush since files are already acked |
| Batch size | 50 | Files per drain pass; prevents one run from taking too long |
| Max retries | 5 | Per-file, with exponential backoff (5s→80s) |
| Roll interval | 3600s | Set in collector.py; bounds max data loss on crash |
