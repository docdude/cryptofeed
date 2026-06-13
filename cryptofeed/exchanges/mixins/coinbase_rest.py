'''
Copyright (C) 2017-2025 Bryant Moscon - bmoscon@gmail.com

Please see the LICENSE file for the terms and conditions
associated with this software.
'''
import asyncio
import secrets
from datetime import datetime as dt
from decimal import Decimal
import logging
import time
from typing import Optional, Union, List

import jwt
from cryptography.hazmat.primitives import serialization

from yapic import json

from cryptofeed.defines import BUY, CANCELLED, FILLED, FILL_OR_KILL, IMMEDIATE_OR_CANCEL, MAKER_OR_CANCEL, MARKET, OPEN, PARTIAL, PENDING, SELL, TRADES, TICKER, L2_BOOK, L3_BOOK, ORDER_INFO, ORDER_STATUS, CANDLES, CANCEL_ORDER, PLACE_ORDER, BALANCES, TRADE_HISTORY, LIMIT
from cryptofeed.exceptions import UnexpectedMessage
from cryptofeed.exchange import RestExchange
from cryptofeed.types import OrderBook, Candle, Trade, Ticker, OrderInfo, Balance


LOG = logging.getLogger('feedhandler')


class CoinbaseRestMixin(RestExchange):
    api = "https://api.coinbase.com/api/v3/brokerage"
    sandbox_api = "https://api-sandbox.coinbase.com/api/v3/brokerage"
    rest_channels = (
        TRADES, TICKER, L2_BOOK, L3_BOOK, ORDER_INFO, ORDER_STATUS, CANDLES, CANCEL_ORDER, PLACE_ORDER, BALANCES, TRADE_HISTORY
    )
    order_options = {
        LIMIT: 'limit',
        MARKET: 'market',
        FILL_OR_KILL: {'time_in_force': 'FOK'},
        IMMEDIATE_OR_CANCEL: {'time_in_force': 'IOC'},
        MAKER_OR_CANCEL: {'post_only': 1},
    }

    def _order_status(self, data: dict):
        if 'order_id' not in data and 'status' not in data:
            raise UnexpectedMessage(f"Message from exchange: {data}")

        raw_status = data.get('status', '')
        if raw_status in ('FILLED',):
            status = FILLED
        elif raw_status in ('OPEN', 'QUEUED'):
            status = OPEN
        elif raw_status in ('PENDING', 'PENDING_ACTIVATION'):
            status = PENDING
        elif raw_status in ('CANCELLED', 'CANCEL_QUEUED'):
            status = CANCELLED
        elif raw_status in ('EXPIRED', 'FAILED'):
            status = CANCELLED
        else:
            status = PENDING

        # Extract price from order_configuration or average_filled_price
        price = Decimal('0')
        order_type = LIMIT
        amount = Decimal('0')
        oc = data.get('order_configuration', {})
        if 'limit_limit_gtc' in oc:
            cfg = oc['limit_limit_gtc']
            price = Decimal(cfg.get('limit_price', '0'))
            amount = Decimal(cfg.get('base_size', '0'))
            order_type = LIMIT
        elif 'market_market_ioc' in oc:
            cfg = oc['market_market_ioc']
            amount = Decimal(cfg.get('base_size', cfg.get('quote_size', '0')))
            order_type = MARKET
            if data.get('average_filled_price'):
                price = Decimal(data['average_filled_price'])
        elif data.get('average_filled_price'):
            price = Decimal(data['average_filled_price'])

        filled_size = Decimal(data.get('filled_size', '0') or '0')
        remaining = amount - filled_size

        ts_field = data.get('last_fill_time') or data.get('created_time')
        ts = ts_field.timestamp() if ts_field and hasattr(ts_field, 'timestamp') else 0

        return OrderInfo(
            self.id,
            data['product_id'],
            data['order_id'],
            BUY if data.get('side') == 'BUY' else SELL,
            status,
            order_type,
            price,
            amount,
            remaining,
            ts,
            client_order_id=data.get('client_order_id'),
            raw=data
        )

    def _generate_signature(self, endpoint: str, method: str, body=''):
        private_key = serialization.load_pem_private_key(self.key_secret.encode('utf-8'), password=None)
        now = int(time.time())
        api_host = 'api-sandbox.coinbase.com' if self.sandbox else 'api.coinbase.com'
        # Coinbase JWT URI must not include query parameters
        path = endpoint.split('?')[0]
        payload = {
            'sub': self.key_id,
            'iss': 'cdp',
            'nbf': now,
            'exp': now + 120,
            'uri': f'{method} {api_host}/api/v3/brokerage{path}',
        }
        token = jwt.encode(payload, private_key, algorithm='ES256',
                           headers={'kid': self.key_id, 'nonce': secrets.token_hex()})
        return {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json',
        }

    async def _request(self, method: str, endpoint: str, auth: bool = False, body=None, retry_count=1, retry_delay=60):
        api = self.sandbox_api if self.sandbox else self.api
        header = self._generate_signature(endpoint, method, body=json.dumps(body) if body else '')

        if method == "GET":
            data = await self.http_conn.read(f'{api}{endpoint}', header=header, retry_count=retry_count, retry_delay=retry_delay)
        elif method == 'POST':
            data = await self.http_conn.write(f'{api}{endpoint}', msg=json.dumps(body), header=header, retry_count=retry_count, retry_delay=retry_delay)
        elif method == 'DELETE':
            data = await self.http_conn.delete(f'{api}{endpoint}', header=header, retry_count=retry_count, retry_delay=retry_delay)
        return json.loads(data, parse_float=Decimal)

    def _trade_normalize(self, symbol: str, data: dict) -> dict:
        side = BUY if data['side'] == 'BUY' else SELL
        # yapic.json auto-parses ISO datetime strings to datetime objects
        ts = data['time'].timestamp() if hasattr(data['time'], 'timestamp') else dt.fromisoformat(str(data['time'])).timestamp()
        return Trade(
            self.id,
            symbol,
            side,
            Decimal(data['size']),
            Decimal(data['price']),
            ts,
            id=str(data['trade_id']),
            raw=data)

    async def trades(self, symbol: str, start=None, end=None, retry_count=1, retry_delay=60):
        # GET /products/{product_id}/ticker returns recent market trades
        data = await self._request('GET', f'/products/{symbol}/ticker?limit=100', retry_count=retry_count, retry_delay=retry_delay)
        yield [self._trade_normalize(symbol, d) for d in data.get('trades', [])]

    async def ticker(self, symbol: str, retry_count=1, retry_delay=60):
        # GET /best_bid_ask returns best bid/ask per product
        data = await self._request('GET', f'/best_bid_ask?product_ids={symbol}', retry_count=retry_count, retry_delay=retry_delay)
        pb = data['pricebooks'][0]
        # yapic.json auto-parses ISO datetime strings to datetime objects
        ts = pb['time'].timestamp() if hasattr(pb['time'], 'timestamp') else dt.fromisoformat(str(pb['time'])).timestamp()
        return Ticker(
            self.id,
            symbol,
            Decimal(pb['bids'][0]['price']),
            Decimal(pb['asks'][0]['price']),
            ts,
            raw=pb
        )

    async def l2_book(self, symbol: str, retry_count=1, retry_delay=60):
        # GET /product_book returns full L2 order book
        data = await self._request('GET', f'/product_book?product_id={symbol}', retry_count=retry_count, retry_delay=retry_delay)
        pb = data['pricebook']
        ret = OrderBook(self.id, symbol)
        ret.book.bids = {Decimal(u['price']): Decimal(u['size']) for u in pb['bids']}
        ret.book.asks = {Decimal(u['price']): Decimal(u['size']) for u in pb['asks']}
        return ret

    async def l3_book(self, symbol: str, retry_count=1, retry_delay=60):
        # Advanced Trade has no L3 book endpoint; use product_book (L2) as best available
        return await self.l2_book(symbol, retry_count=retry_count, retry_delay=retry_delay)

    async def balances(self) -> List[Balance]:
        data = await self._request('GET', '/accounts')
        return [Balance(
            self.id,
            entry['currency'],
            Decimal(entry['available_balance']['value']),
            Decimal(entry['hold']['value']),
            raw=entry
        ) for entry in data.get('accounts', [])]

    async def orders(self):
        data = await self._request('GET', '/orders/historical/batch')
        return [self._order_status(order) for order in data.get('orders', [])]

    async def order_status(self, order_id: str):
        try:
            order = await self._request('GET', f'/orders/historical/{order_id}')
            return self._order_status(order.get('order', order))
        except Exception:
            pass
        # Fallback: try batch endpoint
        try:
            data = await self._request('GET', '/orders/historical/batch')
            for o in data.get('orders', []):
                if o.get('order_id') == order_id:
                    return self._order_status(o)
        except Exception:
            pass
        # Order not found - return placeholder
        return OrderInfo(
            self.id, '', order_id, None, PENDING, LIMIT,
            Decimal('0'), Decimal('0'), None, None,
            raw={'order_id': order_id}
        )

    async def place_order(self, symbol: str, side: str, order_type: str, amount: Decimal, price=None, client_order_id=None, options=None):
        ot = self.normalize_order_options(order_type)
        if ot == MARKET and price:
            raise ValueError('Cannot specify price on a market order')
        if ot == LIMIT and not price:
            raise ValueError('Must specify price on a limit order')

        import uuid
        body = {
            'client_order_id': client_order_id or str(uuid.uuid4()),
            'product_id': symbol,
            'side': 'BUY' if side == BUY else 'SELL',
        }

        if ot == LIMIT:
            body['order_configuration'] = {
                'limit_limit_gtc': {
                    'base_size': str(amount),
                    'limit_price': str(price),
                }
            }
        else:
            body['order_configuration'] = {
                'market_market_ioc': {
                    'base_size': str(amount),
                }
            }

        data = await self._request('POST', '/orders', body=body)
        # Advanced Trade wraps order in success_response.order
        order = data.get('success_response', data).get('order', data.get('success_response', data))
        if not order or 'order_id' not in order:
            order = data
        return self._order_status(order)

    async def cancel_order(self, order_id: str):
        data = await self._request('POST', '/orders/batch_cancel', body={'order_ids': [order_id]})
        cancelled = data.get('results', [])
        if cancelled and cancelled[0].get('success'):
            result = cancelled[0]
            return OrderInfo(
                self.id,
                result.get('product_id', ''),
                result.get('order_id', order_id),
                None, CANCELLED, LIMIT,
                Decimal('0'), Decimal('0'), None, None,
                raw=result
            )
        return None

    async def trade_history(self, symbol: str, start=None, end=None):
        data = await self._request('GET', f'/orders/historical/fills?product_id={symbol}')
        return [
            {
                'order_id': fill['order_id'],
                'trade_id': fill['trade_id'],
                'side': BUY if fill['side'] == 'BUY' else SELL,
                'price': Decimal(fill['price']),
                'amount': Decimal(fill['size']),
                'timestamp': fill['trade_time'].timestamp() if hasattr(fill.get('trade_time'), 'timestamp') else None,
                'fee_amount': Decimal(fill['commission']),
                'fee_currency': symbol.split('-')[1]
            }
            for fill in data.get('fills', [])
        ]

    def _candle_normalize(self, symbol: str, data: dict, interval: str) -> dict:
        # Advanced Trade candle: {start, low, high, open, close, volume}
        # start is a unix timestamp string or int (yapic.json may convert it)
        ts = int(data['start']) if not hasattr(data['start'], 'timestamp') else int(data['start'].timestamp())
        interval_secs = {'1m': 60, '5m': 300, '15m': 900, '1h': 3600, '6h': 21600, '1d': 86400}
        return Candle(
            self.id,
            symbol,
            ts,
            ts + interval_secs[interval],
            interval,
            None,
            Decimal(data['open']),
            Decimal(data['close']),
            Decimal(data['high']),
            Decimal(data['low']),
            Decimal(data['volume']),
            True,
            ts,
            raw=data
        )

    def _to_unix_str(self, timestamp):
        """Convert unix float timestamp to integer string, as required by Coinbase Advanced Trade API."""
        return str(int(timestamp))

    async def candles(self, symbol: str, start: Optional[Union[str, dt, float]] = None, end: Optional[Union[str, dt, float]] = None, interval: Optional[str] = '1m', retry_count=1, retry_delay=60):
        """
        Historic rate OHLC candles
        [
            [ time, low, high, open, close, volume ],
            [ 1415398768, 0.32, 4.2, 0.35, 4.2, 12.3 ],
            ...
        ]

        symbol: str
            the symbol to query data for e.g. BTC-USD
        start: str, dt, float
            the start time (optional)
        end:str, dt, float
            the end time (optional)
        interval:
            string corresponding to the interval (1m, 5m, etc)
        """
        # Advanced Trade uses named granularity strings
        valid_intervals = {'1m': 'ONE_MINUTE', '5m': 'FIVE_MINUTE', '15m': 'FIFTEEN_MINUTE',
                           '1h': 'ONE_HOUR', '6h': 'SIX_HOUR', '1d': 'ONE_DAY'}
        interval_secs  = {'1m': 60, '5m': 300, '15m': 900, '1h': 3600, '6h': 21600, '1d': 86400}
        assert interval in valid_intervals, f'Interval must be one of {list(valid_intervals.keys())}'

        start, end = self._interval_normalize(start, end)
        limit = 300
        gran_name = valid_intervals[interval]
        gran_secs = interval_secs[interval]
        if start:
            start_id = start
            end_id_max = end

            LOG.debug(f"candles - stepping through {symbol} ({start}, {end})")
            while True:
                end_id = start_id + (limit - 1) * gran_secs
                if end_id > end_id_max:
                    end_id = end_id_max
                if start_id > end_id_max:
                    break

                url = f'/products/{symbol}/candles?granularity={gran_name}&start={self._to_unix_str(start_id)}&end={self._to_unix_str(end_id)}'
                data = await self._request('GET', url, retry_count=retry_count, retry_delay=retry_delay)
                sorted_candles = sorted(data.get('candles', []), key=lambda x: int(str(x['start'])))
                yield list(map(lambda x: self._candle_normalize(symbol, x, interval), sorted_candles))
                await asyncio.sleep(1 / self.request_limit)
                start_id = end_id + gran_secs
        else:
            data = await self._request('GET', f'/products/{symbol}/candles?granularity={gran_name}', retry_count=retry_count, retry_delay=retry_delay)
            sorted_candles = sorted(data.get('candles', []), key=lambda x: int(str(x['start'])))
            yield [self._candle_normalize(symbol, d, interval) for d in sorted_candles]
