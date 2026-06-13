# Spool Drain Setup Guide

FIFO spool drain: VM (Hetzner) → ryanserver (192.168.1.187), with SHA256
integrity verification and automatic deletion of transferred files.

---

## Overview

The collector on Hetzner writes rolling Parquet parts to `/mnt/market_data/`.
The spool system detects completed files, queues them for transfer, and the local
server (ryanserver) pulls them via SSH+rsync, verifies integrity, then signals
the VM to delete the originals — freeing disk on the Hetzner volume.

```
┌───────── Hetzner VM ─────────┐        ┌──── ryanserver (192.168.1.187) ────┐
│                               │        │                                     │
│  collector.py → .parquet      │        │  spool_drain.py (timer, every 10m)  │
│                               │  SSH   │    1. list ready files              │
│  spool-scan.timer (5 min)     │◄───────│    2. rsync each file               │
│    → SHA256 + register in DB  │        │    3. verify SHA256 locally         │
│                               │        │    4. ack back to VM                │
│  spool-cleanup.timer (30 min) │        │    5. trigger remote delete         │
│    → delete acked files       │        │                                     │
│                               │        │  Result: /mnt/usb/market_data/      │
└───────────────────────────────┘        └─────────────────────────────────────┘
```

---

## VM Side (Hetzner)

Location: `/home/cryptofeed/spool/`  
State DB: `/mnt/market_data/.spool/state.db`

### Scripts

| File | Purpose |
|------|---------|
| `spool_db.py` | SQLite state management (WAL mode, crash-safe) |
| `spool_scan.py` | Finds finalized `.parquet` files, computes SHA256, registers in DB |
| `spool_serve.py` | CLI that the drain client calls via SSH (list/ack/cleanup) |
| `spool_daily_report.py` | Daily Telegram status notification |
| `spool_notify.py` | Lightweight Telegram sender for systemd hooks |

### Installed systemd Units

| Unit | Type | Schedule | Purpose |
|------|------|----------|---------|
| `spool-scan.timer` | timer | every 5 min | Discover new `.parquet` files, compute SHA256 |
| `spool-cleanup.timer` | timer | every 30 min | Delete files verified by ryanserver |
| `notify-failure@.service` | oneshot | on-failure | Telegram alert when any service fails |
| `cryptofeed.service` | simple | always-on | Collector with start/stop/failure notifications |

### Telegram Notifications (VM)

The collector service sends Telegram on:
- **Start**: `ExecStartPost` → "✅ Collector started"
- **Stop**: `ExecStopPost` → "⏹️ Collector stopped"
- **Failure**: `OnFailure=notify-failure@%n.service` → "🚨 Collector FAILED"

### Manual Commands (on VM)

```bash
cd /home/cryptofeed/spool

# Queue status
/home/cryptofeed/.venv/bin/python3 spool_serve.py --data-dir /mnt/market_data stats

# List pending files (JSON)
/home/cryptofeed/.venv/bin/python3 spool_serve.py --data-dir /mnt/market_data list

# Force immediate scan
/home/cryptofeed/.venv/bin/python3 spool_scan.py --data-dir /mnt/market_data --once

# Force cleanup of acked files
/home/cryptofeed/.venv/bin/python3 spool_serve.py --data-dir /mnt/market_data cleanup

# Daily report (stdout)
/home/cryptofeed/.venv/bin/python3 spool_daily_report.py --stdout

# Send daily report via Telegram
/home/cryptofeed/.venv/bin/python3 spool_daily_report.py

# Manual Telegram notification
/home/cryptofeed/.venv/bin/python3 spool_notify.py "Your message here"

# Check timer logs
journalctl -u spool-scan --since "1 hour ago"
journalctl -u spool-cleanup --since "1 hour ago"
systemctl list-timers 'spool-*'
```

### Daily Report Cron (VM)

```bash
# Add to root's crontab:
0 8 * * * /home/cryptofeed/.venv/bin/python3 /home/cryptofeed/spool/spool_daily_report.py
```

Reads Telegram credentials from `/home/cryptofeed/config.yaml` automatically.

---

## Client Side (ryanserver)

### Prerequisites

1. Python 3.8+ with `pyyaml` (`pip install pyyaml`)
2. `rsync` installed
3. SSH key-based auth from ryanserver → Hetzner VM (no password prompt)

### 1. Set up SSH key auth

On ryanserver:

```bash
# Generate key if you don't have one
ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519_hetzner -N ""

# Copy to VM
ssh-copy-id -i ~/.ssh/id_ed25519_hetzner root@<HETZNER_VM_IP>

# Test
ssh -i ~/.ssh/id_ed25519_hetzner root@<HETZNER_VM_IP> echo ok
```

### 2. Copy scripts and config

From ryanserver:

```bash
mkdir -p /home/johnny/spool

# Drain client
scp root@<HETZNER_VM_IP>:/home/cryptofeed/spool/spool_drain.py /home/johnny/spool/

# Telegram notifier
scp root@<HETZNER_VM_IP>:/home/cryptofeed/spool/spool_notify.py /home/johnny/spool/

# Config (contains Telegram credentials)
scp root@<HETZNER_VM_IP>:/home/cryptofeed/config.yaml /home/johnny/spool/config.yaml
```

### 3. Test manually

```bash
python3 /home/johnny/spool/spool_drain.py \
    --host <HETZNER_VM_IP> \
    --local-dir /mnt/usb/market_data \
    --ssh-user root \
    --ssh-key ~/.ssh/id_ed25519_hetzner \
    --config /home/johnny/spool/config.yaml \
    --batch-size 10
```

You should see files downloading, SHA256 verification, and ack messages.
If files are transferred, a Telegram summary is sent automatically.

### 4. Install systemd units

Create `/etc/systemd/system/notify-failure@.service`:

```ini
[Unit]
Description=Notify Telegram on service failure (%i)

[Service]
Type=oneshot
User=johnny
ExecStart=/usr/bin/python3 /home/johnny/spool/spool_notify.py --config /home/johnny/spool/config.yaml "🚨 <b>%i FAILED</b> on ryanserver — check logs"
```

Create `/etc/systemd/system/spool-drain.service`:

```ini
[Unit]
Description=Spool drain — pull verified parquet files from Hetzner VM
After=network-online.target
Wants=network-online.target
OnFailure=notify-failure@%n.service

[Service]
Type=oneshot
User=johnny
WorkingDirectory=/home/johnny/spool
ExecStart=/usr/bin/python3 /home/johnny/spool/spool_drain.py \
    --host <HETZNER_VM_IP> \
    --local-dir /mnt/usb/market_data \
    --ssh-user root \
    --ssh-key /home/johnny/.ssh/id_ed25519_hetzner \
    --config /home/johnny/spool/config.yaml \
    --batch-size 50 \
    --max-retries 5

StandardOutput=append:/home/johnny/spool/drain.log
StandardError=append:/home/johnny/spool/drain.log
SyslogIdentifier=spool-drain

TimeoutStartSec=600
```

Create `/etc/systemd/system/spool-drain.timer`:

```ini
[Unit]
Description=Spool drain timer (every 10 min)

[Timer]
OnBootSec=90
OnUnitActiveSec=10min
Persistent=true

[Install]
WantedBy=timers.target
```

Enable:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now spool-drain.timer
```

### 5. Verify

```bash
# Check timer
systemctl list-timers spool-drain

# Check last run
systemctl status spool-drain
journalctl -u spool-drain --since "1 hour ago"

# Or tail the log
tail -f /home/johnny/spool/drain.log
```

### Telegram Notifications (Client)

The drain client sends Telegram on:
- **Transfer complete**: automatic when files are actually transferred (includes file count, bytes, duration)
- **Transfer failures**: SHA256 mismatch, repeated rsync errors
- **VM unreachable**: when SSH connection fails
- **Crash**: unhandled exceptions
- **Service failure**: `OnFailure=notify-failure@%n.service` fires if the service exits non-zero

No notification when queue is empty (silent every 10 min when nothing to do).

---

## Alternative: Cron (simpler)

If you prefer cron over systemd on ryanserver:

```bash
crontab -e
```

```
*/10 * * * * /usr/bin/python3 /home/johnny/spool/spool_drain.py \
    --host <HETZNER_VM_IP> \
    --local-dir /mnt/usb/market_data \
    --ssh-user root \
    --ssh-key /home/johnny/.ssh/id_ed25519_hetzner \
    --config /home/johnny/spool/config.yaml \
    >> /home/johnny/spool/drain.log 2>&1
```

---

## Alternative: Continuous Loop Mode

Instead of a timer, run as a long-lived process on ryanserver:

```bash
python3 /home/johnny/spool/spool_drain.py \
    --host <HETZNER_VM_IP> \
    --local-dir /mnt/usb/market_data \
    --ssh-user root \
    --ssh-key ~/.ssh/id_ed25519_hetzner \
    --config /home/johnny/spool/config.yaml \
    --loop \
    --interval 300
```

This includes built-in exponential backoff if the VM is unreachable.

---

## Notifications Summary

### config.yaml (shared credentials)

```yaml
telegram:
    token: "8465449718:AAGujDtTZuxwmqvF6EyhVrkuA7cIx94-se0"
    chat_id: "8393916421"
```

- **VM**: lives at `/home/cryptofeed/config.yaml` (used by collector, spool scripts, daily report)
- **Client**: copy to `/home/johnny/spool/config.yaml` (used by drain + notify)

### What triggers notifications

| Source | Event | Message |
|--------|-------|---------|
| VM: collector | Started | ✅ Collector started |
| VM: collector | Stopped | ⏹️ Collector stopped |
| VM: collector | Failed | 🚨 Collector FAILED |
| VM: daily report | Cron 08:00 UTC | 📊 Daily summary (queue, disk, 24h stats) |
| Client: drain | Files transferred | Drain Report (count, bytes, duration) |
| Client: drain | Transfer failures | Drain Report with errors |
| Client: drain | VM unreachable | ⚠️ Cannot reach VM |
| Client: drain | Crash | 🚨 Spool drain crashed |
| Client: systemd | Service failed | 🚨 spool-drain.service FAILED |

---

## How It Works (File Lifecycle)

```
collector writes → .parquet.tmp (active, ignored by spool)
         rolls  → .parquet     (finalized, scan picks it up)
    spool_scan  → DB: state=ready, sha256 recorded
   spool_drain  → rsync to ryanserver, verify sha256 locally
                → DB: state=acked
spool_cleanup   → os.remove() on VM, DB: state=deleted
                  (history kept 7 days, then purged)
```

**Only files that pass SHA256 verification on ryanserver are ever deleted from the VM.**

---

## Failure Scenarios

| What happens | System behavior |
|---|---|
| ryanserver is off / network down | VM accumulates `ready` files. Drain resumes when back online. No data lost. |
| Transfer interrupted mid-file | rsync `--partial` preserves partial download. Next run resumes from last byte. |
| Power loss on ryanserver during transfer | File has `.partial` suffix, never acked. Re-downloaded next run. |
| SHA256 mismatch after transfer | File is NOT acked, corrupted local copy deleted. Re-attempted next run. Telegram alert sent. |
| VM crash / reboot | systemd timers restart automatically. Only the open `.parquet.tmp` (≤1 hour) is lost. Telegram: "Collector started" on recovery. |
| Disk filling on VM | Daily report warns at >80% used. Queue backlog warning at >200 files. |
| Duplicate drain runs | Lockfile (`/tmp/spool_drain.lock`) prevents overlap. |
| VM disk full, can't write new data | Drain + cleanup frees space. Monitor the daily report. |

---

## Tuning

| Parameter | Default | Where | Notes |
|---|---|---|---|
| Scan interval | 5 min | VM: `spool-scan.timer` | How quickly new files become drainable |
| Drain interval | 10 min | Client: `spool-drain.timer` | How often local pulls |
| Cleanup interval | 30 min | VM: `spool-cleanup.timer` | How quickly acked files are deleted |
| Batch size | 50 files | Client: `--batch-size` | Caps transfer time per run |
| Max retries | 5 | Client: `--max-retries` | Per file, exponential backoff 5s→80s |
| Roll interval | 3600s | VM: `collector.py` | Max data loss on hard crash |
| History retention | 7 days | VM: `spool_db.purge_old()` | How long deleted records stay for reporting |

---

## Data Layout on ryanserver

After drain, `/mnt/usb/market_data/` mirrors the VM:

```
/mnt/usb/market_data/
    trades/
        COINBASE/BTC-USD/2026-06-12.<session>.0000.parquet
        COINBASE/ETH-USD/2026-06-12.<session>.0000.parquet
        BINANCE_US/BTC-USDT/2026-06-12.<session>.0000.parquet
        BINANCE_US/ETH-USDT/2026-06-12.<session>.0000.parquet
    book_snapshots/
        COINBASE/BTC-USD/2026-06-12.<session>.0000.parquet
        ...
```

Query with DuckDB exactly as documented in SERVER_SETUP.md — same glob patterns work.

---

## Checking Everything Is Working

On ryanserver:
```bash
# Files received today
find /mnt/usb/market_data -name "*.parquet" -newer /tmp/.drain-marker -ls
touch /tmp/.drain-marker

# Total data
du -sh /mnt/usb/market_data

# Drain log
tail -20 /home/johnny/spool/drain.log
```

On Hetzner VM:
```bash
# Queue depth (should stay low if drain is working)
cd /home/cryptofeed/spool
/home/cryptofeed/.venv/bin/python3 spool_serve.py --data-dir /mnt/market_data stats

# Report
/home/cryptofeed/.venv/bin/python3 spool_daily_report.py --stdout
```

---

## File Reference

### VM: `/home/cryptofeed/spool/`

```
spool_db.py              SQLite state management
spool_scan.py            Discover + hash completed parquets
spool_serve.py           CLI for drain client (list/ack/cleanup)
spool_daily_report.py    Daily Telegram summary
spool_notify.py          Lightweight Telegram sender for systemd
install_vm.sh            One-shot VM setup script
systemd/
    spool-scan.service       Scan oneshot
    spool-scan.timer         Every 5 min
    spool-cleanup.service    Cleanup oneshot
    spool-cleanup.timer      Every 30 min
    notify-failure@.service  VM failure notifier
```

### Client: `/home/johnny/spool/`

```
spool_drain.py           Pull, verify, ack, cleanup
spool_notify.py          Telegram sender for systemd hooks
config.yaml              Telegram credentials (copy from VM)
drain.log                Transfer log
```

### Client systemd: `/etc/systemd/system/`

```
spool-drain.service      Drain oneshot (with OnFailure)
spool-drain.timer        Every 10 min
notify-failure@.service  Client failure notifier
```
