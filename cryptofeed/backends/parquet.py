'''
Copyright (C) 2017-2025 Bryant Moscon - bmoscon@gmail.com

Please see the LICENSE file for the terms and conditions
associated with this software.

Parquet backend — writes trade and L2 book snapshot data to daily-partitioned
Parquet files on disk. Files are flushed every `flush_interval` seconds (default
60s) or when the in-memory buffer reaches `max_buffer` rows (default 10,000).

Directory layout:
    <base_dir>/
        trades/
            COINBASE/
                BTC-USD/
                    2026-06-01.parquet
                    2026-06-02.parquet
        book_snapshots/
            COINBASE/
                BTC-USD/
                    2026-06-01.parquet
'''

import asyncio
import logging
import os
from collections import defaultdict
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from cryptofeed.backends.backend import BackendCallback, BackendBookCallback, BackendQueue, SHUTDOWN_SENTINEL

LOG = logging.getLogger('feedhandler')


# ---------------------------------------------------------------------------
# Arrow schemas
# ---------------------------------------------------------------------------

TRADE_SCHEMA = pa.schema([
    pa.field('timestamp',         pa.float64()),
    pa.field('receipt_timestamp', pa.float64()),
    pa.field('exchange',          pa.string()),
    pa.field('symbol',            pa.string()),
    pa.field('id',                pa.string()),
    pa.field('side',              pa.string()),
    pa.field('amount',            pa.float64()),
    pa.field('price',             pa.float64()),
    pa.field('type',              pa.string()),
])

# L2 snapshot: one row per update tick, bids/asks stored as JSON strings
BOOK_SCHEMA = pa.schema([
    pa.field('timestamp',         pa.float64()),
    pa.field('receipt_timestamp', pa.float64()),
    pa.field('exchange',          pa.string()),
    pa.field('symbol',            pa.string()),
    pa.field('delta',             pa.bool_()),
    pa.field('bids',              pa.string()),   # JSON: [[price, size], ...]
    pa.field('asks',              pa.string()),   # JSON: [[price, size], ...]
])


# ---------------------------------------------------------------------------
# Base
# ---------------------------------------------------------------------------

class ParquetCallback(BackendQueue):
    """
    Base Parquet writer.  Subclasses supply `schema` and `_row(data) -> dict`.
    """

    schema = None          # override in subclass
    default_key = None     # subdirectory name, e.g. 'trades'

    def __init__(self, base_dir: str, flush_interval: int = 60, max_buffer: int = 10_000,
                 roll_interval: int = 3600, **kwargs):
        """
        base_dir: str
            Root directory for all parquet files (e.g. '/Volumes/MyDrive/market_data')
        flush_interval: int
            Seconds between forced flushes to disk (default 60). Each flush appends
            a row group to the currently-open part file (no read-back).
        max_buffer: int
            Flush when this many rows are buffered (default 10,000).
        roll_interval: int
            Seconds after which the open part file is closed and a fresh one is
            started (default 3600). Bounds how much data a hard kill can lose and
            keeps individual files a reasonable size.

        Durability model
        ----------------
        Data for one (exchange, symbol, day) is written as a sequence of rolling
        *part files* rather than one big daily file:

            COINBASE/BTC-USD/2026-06-03.<session>.0000.parquet
            COINBASE/BTC-USD/2026-06-03.<session>.0001.parquet

        While a part is being written it lives under a temporary '.parquet.tmp'
        name and is atomically renamed to its final '.parquet' name only when it
        is cleanly closed (on roll, date change, or shutdown). Consequences:

        * Restart-safe: each process run uses a unique <session> id, so a restart
          never overwrites or truncates data written by a previous run.
        * Crash-safe: a SIGKILL/power-loss leaves an incomplete '.parquet.tmp'
          file that the '*.parquet' glob ignores, so queries stay healthy and at
          most one open part (<= roll_interval of data) is lost.
        * Memory-safe: parts are append-only, existing files are never read back.
        """
        self.base_dir = base_dir
        self.flush_interval = flush_interval
        self.max_buffer = max_buffer
        self.roll_interval = roll_interval
        # unique per process run so restarts never collide with prior parts
        self._session = f"{datetime.now(tz=timezone.utc):%Y%m%dT%H%M%S}-{os.getpid()}"
        # buffer: (exchange, symbol, date_str) -> list[dict]
        self._buffers: dict = defaultdict(list)
        # per-key open part-file state (append-only, never read back)
        self._writers: dict = {}            # key -> pq.ParquetWriter
        self._writer_tmp: dict = {}         # key -> temp path being written
        self._writer_final: dict = {}       # key -> final path to publish on close
        self._writer_opened_at: dict = {}   # key -> loop time the part was opened
        self._part_seq: dict = defaultdict(int)  # key -> next part sequence number
        self.numeric_type = float
        self.none_to = None
        self.running = True

    def _row(self, data: dict) -> dict:
        raise NotImplementedError

    def _date_str(self, timestamp: float) -> str:
        return datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime('%Y-%m-%d')

    def _open_writer(self, key: tuple) -> pq.ParquetWriter:
        exchange, symbol, date_str = key
        directory = os.path.join(self.base_dir, self.default_key, exchange, symbol)
        os.makedirs(directory, exist_ok=True)
        seq = self._part_seq[key]
        self._part_seq[key] += 1
        final = os.path.join(directory, f'{date_str}.{self._session}.{seq:04d}.parquet')
        tmp = final + '.tmp'
        writer = pq.ParquetWriter(tmp, self.schema, compression='snappy')
        self._writers[key] = writer
        self._writer_tmp[key] = tmp
        self._writer_final[key] = final
        self._writer_opened_at[key] = asyncio.get_event_loop().time()
        return writer

    def _close_writer(self, key: tuple):
        writer = self._writers.pop(key, None)
        tmp = self._writer_tmp.pop(key, None)
        final = self._writer_final.pop(key, None)
        self._writer_opened_at.pop(key, None)
        if writer is None:
            return
        writer.close()
        # publish atomically: queries only ever see complete files
        if tmp and final and os.path.exists(tmp):
            os.replace(tmp, final)
            LOG.debug('Parquet: finalized %s', final)

    def _flush_key(self, key: tuple):
        rows = self._buffers.pop(key, [])
        if not rows:
            return
        writer = self._writers.get(key) or self._open_writer(key)
        table = pa.Table.from_pylist(rows, schema=self.schema)
        writer.write_table(table)
        LOG.debug('Parquet: flushed %d rows for %s', len(rows), key)

    def _roll_expired_writers(self):
        """Close (and publish) any part file older than roll_interval."""
        now = asyncio.get_event_loop().time()
        for key in list(self._writers.keys()):
            if now - self._writer_opened_at.get(key, now) >= self.roll_interval:
                try:
                    self._close_writer(key)
                except Exception:
                    LOG.exception('Parquet: error rolling writer for %s', key)

    def _close_stale_writers(self):
        """Close (and publish) writers for any date that has rolled over."""
        today = datetime.now(tz=timezone.utc).strftime('%Y-%m-%d')
        for key in [k for k in self._writers if k[2] != today]:
            try:
                self._close_writer(key)
            except Exception:
                LOG.exception('Parquet: error closing stale writer for %s', key)

    def _flush_all(self):
        for key in list(self._buffers.keys()):
            try:
                self._flush_key(key)
            except Exception:
                LOG.exception('Parquet: error flushing %s', key)

    def _close_all_writers(self):
        for key in list(self._writers.keys()):
            try:
                self._close_writer(key)
            except Exception:
                LOG.exception('Parquet: error closing writer for %s', key)

    async def stop(self):
        """Signal the writer to drain, then WAIT for it to finalize.

        The base BackendQueue.stop() only enqueues the STOP sentinel and returns
        immediately, so FeedHandler.close() can cancel the still-running writer
        task before it finalizes its open part file — leaving an orphaned
        '*.parquet.tmp' and losing up to roll_interval of data on every restart.

        Awaiting the worker here guarantees the final flush + atomic publish of
        all open parts completes before feed shutdown proceeds to task
        cancellation, so a clean SIGTERM/SIGINT never loses the open part.
        """
        self.running = False
        if getattr(self, 'multiprocess', False):
            await super().stop()
            return
        # ensure the writer loop wakes, sees STOP/running=False, and finalizes
        await self.queue.put(SHUTDOWN_SENTINEL)
        worker = getattr(self, 'worker', None)
        if worker is not None:
            try:
                await worker
            except Exception:
                LOG.exception('Parquet: error awaiting writer shutdown')

    async def write(self, data: dict):
        await self.queue.put(data)

    async def writer(self):
        last_flush = asyncio.get_event_loop().time()

        while self.running:
            # drain the queue
            try:
                data = await asyncio.wait_for(self.queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                data = None

            if data == 'STOP':
                break

            if data is not None:
                row = self._row(data)
                ts = data.get('timestamp') or data.get('receipt_timestamp', 0.0)
                key = (data['exchange'], data['symbol'], self._date_str(ts))
                self._buffers[key].append(row)
                self.queue.task_done()

                # flush if buffer is large
                if len(self._buffers[key]) >= self.max_buffer:
                    try:
                        self._flush_key(key)
                    except Exception:
                        LOG.exception('Parquet: error flushing %s', key)

            # periodic flush
            now = asyncio.get_event_loop().time()
            if now - last_flush >= self.flush_interval:
                self._flush_all()
                # close & publish parts that have aged out or rolled past midnight
                self._roll_expired_writers()
                self._close_stale_writers()
                last_flush = now

        # flush buffers and publish all open parts on clean shutdown
        self._flush_all()
        self._close_all_writers()


# ---------------------------------------------------------------------------
# Trades
# ---------------------------------------------------------------------------

class TradeParquet(ParquetCallback, BackendCallback):
    default_key = 'trades'
    schema = TRADE_SCHEMA

    def _row(self, data: dict) -> dict:
        return {
            'timestamp':         float(data.get('timestamp') or data.get('receipt_timestamp', 0.0)),
            'receipt_timestamp': float(data.get('receipt_timestamp', 0.0)),
            'exchange':          str(data.get('exchange', '')),
            'symbol':            str(data.get('symbol', '')),
            'id':                str(data['id']) if data.get('id') is not None else '',
            'side':              str(data.get('side', '')),
            'amount':            float(data.get('amount', 0.0)),
            'price':             float(data.get('price', 0.0)),
            'type':              str(data.get('type', '')),
        }


# ---------------------------------------------------------------------------
# L2 Book snapshots
# ---------------------------------------------------------------------------

import json as _json


class BookParquet(ParquetCallback, BackendBookCallback):
    """
    Writes full L2 book snapshots (and deltas if desired) as Parquet rows.
    bids and asks are stored as JSON strings: '[[price, size], ...]'

    snapshots_only: bool
        If True, only write full snapshots (no deltas). Recommended for most
        feature engineering — gives you the state of the book at each moment.
    snapshot_interval: int
        How many delta updates to accumulate before forcing a fresh snapshot.
        Only used when snapshots_only=False.
    depth: int
        Number of price levels per side to persist (best-first). Default 0,
        which stores the entire book (no truncation) so future work needing
        deeper liquidity is not lost. Set to a positive N to keep only the top
        N levels per side (e.g. 5 to match the canonical top-5 schema).
    """

    default_key = 'book_snapshots'
    schema = BOOK_SCHEMA

    def __init__(self, *args, snapshots_only: bool = True, snapshot_interval: int = 1000, depth: int = 0, **kwargs):
        self.snapshots_only = snapshots_only
        self.snapshot_interval = snapshot_interval
        self.depth = depth
        self.snapshot_count = defaultdict(int)
        super().__init__(*args, **kwargs)

    def _row(self, data: dict) -> dict:
        # OrderBook.to_dict() nests the book under singular keys 'bid'/'ask'
        # (the BID/ASK constants). Both sides are already returned best-first:
        # bids descending (highest price first), asks ascending (lowest price
        # first). So no reversal is needed; top-N truncation is just [:depth].
        book = data.get('book') or {}
        bids = book.get('bid', {})
        asks = book.get('ask', {})
        bid_items = list(bids.items())
        ask_items = list(asks.items())
        if self.depth:
            bid_items = bid_items[:self.depth]
            ask_items = ask_items[:self.depth]
        return {
            'timestamp':         float(data.get('timestamp') or data.get('receipt_timestamp', 0.0)),
            'receipt_timestamp': float(data.get('receipt_timestamp', 0.0)),
            'exchange':          str(data.get('exchange', '')),
            'symbol':            str(data.get('symbol', '')),
            'delta':             bool(data.get('delta')),
            'bids':              _json.dumps([[str(p), str(s)] for p, s in bid_items]),
            'asks':              _json.dumps([[str(p), str(s)] for p, s in ask_items]),
        }

    async def write(self, data: dict):
        await self.queue.put(data)
