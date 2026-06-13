# Cryptofeed Server Setup

**Server**: ryanserver (192.168.1.187)  
**User**: johnny  
**Cryptofeed path**: `/home/johnny/cryptofeed`  
**Data path**: `/mnt/usb/market_data`

---

## USB Drive Setup

Drive: `/dev/sdc2` — 5.5TB ext4

### Mount

```bash
sudo mkdir -p /mnt/usb
sudo mount /dev/sdc2 /mnt/usb
```

### Auto-mount on boot (`/etc/fstab`)

```
UUID=15c8af58-47d1-494a-b649-cf96e351b1d5  /mnt/usb  ext4  defaults,nofail  0  2
```

### Verify

```bash
df -h /mnt/usb
```

---

## systemd Service

File: `/etc/systemd/system/cryptofeed.service`

```ini
[Unit]
Description=Cryptofeed Market Data Collector
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=root
WorkingDirectory=/home/cryptofeed
ExecStart=/home/cryptofeed/.venv/bin/python collector.py --data-dir /mnt/market_data
Restart=on-failure
RestartSec=10
StandardOutput=append:/home/cryptofeed/collector.log
StandardError=append:/home/cryptofeed/collector.log

[Install]
WantedBy=multi-user.target
```
### Mount external drive
/etc/fstab
UUID=15c8af58-47d1-494a-b649-cf96e351b1d5  /mnt/usb  ext4  defaults,nofail  0  2

### Commands

```bash
# create/reload after editing
sudo systemctl daemon-reload

# enable on boot
sudo systemctl enable cryptofeed

# start / stop / restart
sudo systemctl start cryptofeed
sudo systemctl stop cryptofeed
sudo systemctl restart cryptofeed

# status
sudo systemctl status cryptofeed

# live logs
tail -f /home/johnny/cryptofeed/collector.log
```

---

## Data Layout

```
/mnt/usb/market_data/
    trades/
        COINBASE/BTC-USD/2026-06-02.<session>.0000.parquet
        COINBASE/BTC-USD/2026-06-02.<session>.0001.parquet
        COINBASE/ETH-USD/2026-06-02.<session>.0000.parquet
        BINANCE_US/BTC-USDT/2026-06-02.<session>.0000.parquet
        BINANCE_US/ETH-USDT/2026-06-02.<session>.0000.parquet
    book_snapshots/
        COINBASE/BTC-USD/2026-06-02.<session>.0000.parquet
        ...
```

Data is written as **rolling part files**, snappy-compressed Parquet, partitioned
by day. Each part is appended in row groups and rolled to a new file every hour
(`ROLL_INTERVAL`), or sooner if the day changes. `<session>` is unique per
collector process run, so restarts never overwrite earlier data.

Durability:
- A part is written to a temporary `*.parquet.tmp` name and atomically renamed to
  its final `*.parquet` name only when cleanly closed (on roll, midnight, or
  shutdown). Queries that glob `*.parquet` therefore only ever see complete files.
- A hard crash / power-loss leaves an unfinished `*.parquet.tmp` (ignored by the
  glob); at most the currently-open part (<= 1 hour) is lost.
- Leftover `*.parquet.tmp` files from a crash can be deleted, or kept for manual
  recovery attempts. They never affect queries.

Buffers flush to the open part every 60 seconds or 10,000 rows, whichever comes
first.

### Check files

```bash
find /mnt/usb/market_data -name "*.parquet" -ls
du -sh /mnt/usb/market_data/*/*/*/*.parquet
```

### Estimated storage

~1.5 GB/day across all streams. 5.5TB drive lasts 10+ years.

---

## DuckDB

### Install CLI on server

```bash
wget https://github.com/duckdb/duckdb/releases/latest/download/duckdb_cli-linux-amd64.zip
unzip duckdb_cli-linux-amd64.zip -d ~/bin
chmod +x ~/bin/duckdb
```

### Quick queries (CLI)

```bash
~/bin/duckdb
```

```sql
-- row count and time range
SELECT count(*), min(timestamp), max(timestamp)
FROM read_parquet('/mnt/usb/market_data/trades/COINBASE/BTC-USD/*.parquet');

-- latest 10 trades
SELECT * FROM read_parquet('/mnt/usb/market_data/trades/COINBASE/BTC-USD/*.parquet')
ORDER BY timestamp DESC LIMIT 10;

-- daily OHLCV
SELECT
    date_trunc('hour', to_timestamp(timestamp)) AS hour,
    first(price ORDER BY timestamp) AS open,
    max(price) AS high,
    min(price) AS low,
    last(price ORDER BY timestamp) AS close,
    sum(amount) AS volume
FROM read_parquet('/mnt/usb/market_data/trades/COINBASE/BTC-USD/*.parquet')
GROUP BY 1 ORDER BY 1;
```

### Python (Mac — feature engineering)

```bash
pip install duckdb polars pyarrow
```

```python
import duckdb

con = duckdb.connect()

# load all BTC-USD trades across all days
df = con.execute("""
    SELECT *
    FROM read_parquet('/path/to/market_data/trades/COINBASE/BTC-USD/*.parquet')
    ORDER BY timestamp
""").df()

# or scan with Polars
import polars as pl
df = pl.scan_parquet('/path/to/market_data/trades/COINBASE/BTC-USD/*.parquet') \
       .sort('timestamp') \
       .collect()
```

### Access data from Mac via sshfs (optional)

```bash
brew install macfuse sshfs
mkdir ~/server_data
sshfs johnny@192.168.1.187:/mnt/usb/market_data ~/server_data
# now query directly: read_parquet('~/server_data/trades/...')
```

---

## Re-deploy after code changes

From Mac:

```bash
cd /Users/juanloya/Documents/cryptofeed
rsync -av --exclude='.venv' --exclude='__pycache__' --exclude='*.egg-info' \
  --exclude='sample_data' --exclude='.git' \
  ./ johnny@192.168.1.187:/mnt/ssd_backup/cryptofeed/
ssh johnny@192.168.1.187 'sudo systemctl restart cryptofeed'
```
# one-shot snapshot
.venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data

# live, auto-refreshing (e.g. every 60s) — good for a monitor window
.venv/bin/python tools/data_dashboard.py --data-dir /mnt/usb/market_data --watch 60

# quick: newest part per stream (fast, ~5k samples each)
.venv/bin/python tools/data_dashboard.py --check

# thorough: every finalized part on disk
.venv/bin/python tools/data_dashboard.py --check --all-parts