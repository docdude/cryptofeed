'''
Live market data collector — Coinbase (BTC-USD, ETH-USD) + Binance.US (BTC-USDT, ETH-USDT)

Writes to daily-partitioned Parquet files on an external drive.

Usage:
    caffeinate -i .venv/bin/python collector.py [--data-dir /Volumes/MyDrive/market_data]

Directory layout produced:
    <data_dir>/
        trades/
            COINBASE/BTC-USD/2026-06-01.parquet
            COINBASE/ETH-USD/2026-06-01.parquet
            BINANCE_US/BTC-USDT/2026-06-01.parquet
            BINANCE_US/ETH-USDT/2026-06-01.parquet
        book_snapshots/
            COINBASE/BTC-USD/2026-06-01.parquet
            ...

Restart loop (run from shell for auto-recovery on crash):
    while true; do
        caffeinate -i .venv/bin/python collector.py
        echo "$(date): restarting..." >> restart.log
        sleep 10
    done
'''

import argparse
import asyncio
import logging
import os
import sys

from cryptofeed import FeedHandler
from cryptofeed.backends.parquet import BookParquet, TradeParquet
from cryptofeed.defines import L2_BOOK, TRADES
from cryptofeed.exchanges import Coinbase
from cryptofeed.exchanges.binance_us import BinanceUS

LOG = logging.getLogger('feedhandler')

COINBASE_SYMBOLS  = ['BTC-USD', 'ETH-USD']
BINANCEUS_SYMBOLS = ['BTC-USDT', 'ETH-USDT']

# How often (seconds) to flush in-memory buffer to disk.
# Lower = less data lost on crash; higher = fewer small writes (better for USB drives).
FLUSH_INTERVAL = 60

# Flush to disk when this many rows are buffered (safety net for high-throughput feeds).
MAX_BUFFER = 10_000

# How often (seconds) to close the current part file and start a fresh one.
# Bounds how much data a hard crash/power-loss can lose (only the open part),
# and keeps individual Parquet files a reasonable size.
ROLL_INTERVAL = 3600

# Order book depth to maintain, per side. Applied natively via Feed(max_depth=...)
# so the OrderBook only ever holds this many levels and book.to_dict() only
# serializes this many — cutting per-update CPU at the source (far better than
# truncating after serialization). Top-25 is deeper than most book-feature
# formulas need (OFI, imbalance, spread, microprice).
MAX_DEPTH = 25


def build_callbacks(data_dir: str, flush_interval: int, max_buffer: int) -> dict:
    """Return a fresh {TRADES: ..., L2_BOOK: ...} callback dict for one feed."""
    return {
        TRADES:  TradeParquet(
            base_dir=data_dir,
            flush_interval=flush_interval,
            max_buffer=max_buffer,
            roll_interval=ROLL_INTERVAL,
        ),
        L2_BOOK: BookParquet(
            base_dir=data_dir,
            flush_interval=flush_interval,
            max_buffer=max_buffer,
            roll_interval=ROLL_INTERVAL,
            snapshots_only=True,   # full book state each update — best for features
        ),
    }


def main(data_dir: str):
    os.makedirs(data_dir, exist_ok=True)
    LOG.info('Collector starting — data_dir=%s', data_dir)

    fh = FeedHandler(config='config.yaml')

    # Coinbase: one connection per symbol per channel (per best practices docs)
    for symbol in COINBASE_SYMBOLS:
        fh.add_feed(Coinbase(
            symbols=[symbol],
            channels=[L2_BOOK],
            max_depth=MAX_DEPTH,
            retries=-1,
            timeout=120,
            config='config.yaml',
            callbacks=build_callbacks(data_dir, FLUSH_INTERVAL, MAX_BUFFER),
        ))
        fh.add_feed(Coinbase(
            symbols=[symbol],
            channels=[TRADES],
            retries=-1,
            timeout=120,
            config='config.yaml',
            callbacks=build_callbacks(data_dir, FLUSH_INTERVAL, MAX_BUFFER),
        ))

    fh.add_feed(BinanceUS(
        symbols=BINANCEUS_SYMBOLS,
        channels=[TRADES, L2_BOOK],
        max_depth=MAX_DEPTH,   # maintain only top-N book levels (native, pre-callback)
        retries=-1,
        timeout=120,
        callbacks=build_callbacks(data_dir, FLUSH_INTERVAL, MAX_BUFFER),
    ))

    fh.run()


if __name__ == '__main__':
    # Python 3.12+ requires an explicit event loop before uvloop/asyncio.get_event_loop()
    try:
        import uvloop
        loop = uvloop.new_event_loop()
    except ImportError:
        loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    parser = argparse.ArgumentParser(description='Cryptofeed Parquet collector')
    parser.add_argument(
        '--data-dir',
        default=os.path.join(os.path.expanduser('~'), 'market_data'),
        help='Root directory for Parquet output (default: ~/market_data). '
             'Point this at your USB drive, e.g. /Volumes/MyDrive/market_data',
    )
    args = parser.parse_args()
    main(args.data_dir)
