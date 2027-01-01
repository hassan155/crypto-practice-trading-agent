"""Practice trading engine — Binance SPOT TESTNET ONLY.

This agent trades ONLY free test money on https://testnet.binance.vision
(Binance Spot Testnet). It never touches real funds: the base URL is
hard-coded below, and the HTTP client refuses to construct itself against
any other address.

Strategy (per symbol, BTCUSDT and ETHUSDT):
  * 1-minute candles, SMA(9) fast vs SMA(21) slow.
  * fast crosses ABOVE slow -> market buy.
  * fast crosses BELOW slow -> market sell (close position).
  * Open positions also exit on a 2% stop loss or a 4% take profit,
    checked on every price refresh.

Position sizing:
  * Each buy spends at most 10% of the free USDT balance.
  * One open position per symbol.

The API key and secret are read from the environment variables
BINANCE_TESTNET_API_KEY and BINANCE_TESTNET_API_SECRET. They are never
written to logs, the trade log, the dashboard, or error messages.

Every decision and trade is logged with its reason, to stdout and to
state/decisions.jsonl and state/trades.jsonl.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional
from urllib.parse import urlencode

import httpx

logger = logging.getLogger("trading_agent")

# Keep the logs clean: httpx logs every request URL at INFO level, and the
# signed testnet URLs carry the HMAC signature. Nothing about the API
# credentials belongs in the logs, and the per-request lines bury the
# actual trading decisions.
logging.getLogger("httpx").setLevel(logging.WARNING)

# ---------------------------------------------------------------------------
# SAFETY: hard-coded testnet target. This agent must never point anywhere
# else — in particular never at the real-money Binance API.
# ---------------------------------------------------------------------------
TESTNET_BASE_URL = "https://testnet.binance.vision"
_EXPECTED = "https://testnet.binance.vision"
if TESTNET_BASE_URL != _EXPECTED:  # pragma: no cover - guard, cannot fire
    raise RuntimeError(
        "Refusing to start: the trading target must be "
        "https://testnet.binance.vision (Binance Spot Testnet) and nothing else."
    )

# Strategy / risk configuration
SYMBOLS = ["BTCUSDT", "ETHUSDT"]
CANDLE_INTERVAL = "1m"
FAST_WINDOW = 9
SLOW_WINDOW = 21
POSITION_FRACTION = 0.10   # at most 10% of the free USDT balance per buy
STOP_LOSS_PCT = 0.02       # 2% stop loss
TAKE_PROFIT_PCT = 0.04     # 4% take profit

TICK_SECONDS = 60          # strategy runs once a minute
PRICE_REFRESH_SECONDS = 10 # live price / stop-loss / take-profit refresh
KLINE_LIMIT = 150          # candles fetched per symbol (enough for SMA(21) + chart)
CANDLES_KEPT = 240         # candles kept in memory for the chart
DEFAULT_MIN_NOTIONAL = 5.0

STATE_DIR = Path(__file__).resolve().parent / "state"

CROSS_UP = "cross_up"
CROSS_DOWN = "cross_down"


# ---------------------------------------------------------------------------
# Errors the engine survives (API errors, rate limits, network trouble)
# ---------------------------------------------------------------------------
class BinanceError(Exception):
    """A testnet call failed. Never fatal: logged and retried next tick."""

    def __init__(self, message: str, status: Optional[int] = None,
                 code: Optional[int] = None):
        super().__init__(message)
        self.status = status
        self.code = code


class RateLimited(BinanceError):
    """The testnet asked us to back off (HTTP 429 / 418)."""

    def __init__(self, message: str, retry_after: int = 60):
        super().__init__(message, status=429)
        self.retry_after = max(5, int(retry_after))


class ServerBusy(BinanceError):
    """The testnet answered 5xx — retry on a later tick."""


class NetworkError(BinanceError):
    """Timeout / connection trouble — retry on a later tick."""


class OrderRejected(BinanceError):
    """The testnet refused an order (dust, filters, balance...)."""


# ---------------------------------------------------------------------------
# Small math helpers
# ---------------------------------------------------------------------------
def sma(values: List[float], window: int) -> Optional[float]:
    if len(values) < window:
        return None
    return sum(values[-window:]) / window


def sma_series(values: List[float], window: int) -> List[Optional[float]]:
    out: List[Optional[float]] = []
    for i in range(len(values)):
        if i + 1 < window:
            out.append(None)
        else:
            out.append(sum(values[i + 1 - window: i + 1]) / window)
    return out


def _step_decimals(step: float) -> int:
    d = Decimal(str(step)).normalize()
    exponent = d.as_tuple().exponent
    return max(0, -exponent)


def floor_qty(value: float, step: float) -> Decimal:
    """Floor `value` to a multiple of `step`, as a Decimal."""
    step_dec = Decimal(str(step))
    return (Decimal(str(value)) // step_dec) * step_dec


def qty_string(value: float, step: float) -> str:
    decimals = _step_decimals(step)
    d = Decimal(str(value)).quantize(Decimal(1).scaleb(-decimals),
                                     rounding=ROUND_DOWN)
    return f"{d:f}"


def utc_today_start() -> float:
    now = datetime.now(timezone.utc)
    return now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


# ---------------------------------------------------------------------------
# Testnet HTTP client
# ---------------------------------------------------------------------------
class TestnetClient:
    """Async client for the Binance Spot Testnet REST API.

    The base URL is hard-coded; constructing this class against anything
    other than the testnet raises immediately, so the agent cannot start.
    The API key and secret are only ever sent in the X-MBX-APIKEY header
    and the HMAC signature — never logged.
    """

    def __init__(self, api_key: str, api_secret: str):
        if TESTNET_BASE_URL != "https://testnet.binance.vision":
            raise RuntimeError(
                "Refusing to start: the trading target must be "
                "https://testnet.binance.vision (Binance Spot Testnet), not "
                + repr(TESTNET_BASE_URL)
            )
        self.base_url = TESTNET_BASE_URL
        self.api_key = api_key
        self._secret_bytes = api_secret.encode("utf-8")
        self._http = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=httpx.Timeout(10.0, connect=5.0),
        )
        self.time_offset_ms = 0
        self.used_weight_1m = 0

    async def aclose(self) -> None:
        await self._http.aclose()

    async def sync_time(self) -> None:
        data = await self.request("GET", "/api/v3/time")
        local = int(time.time() * 1000)
        self.time_offset_ms = int(data["serverTime"]) - local

    def _signature(self, query: str) -> str:
        return hmac.new(self._secret_bytes, query.encode("utf-8"),
                        hashlib.sha256).hexdigest()

    async def request(self, method: str, path: str,
                      params: Optional[Dict[str, Any]] = None,
                      signed: bool = False) -> Any:
        params = dict(params or {})
        if signed:
            params["recvWindow"] = 10000
            params["timestamp"] = int(time.time() * 1000) + self.time_offset_ms
        query = urlencode(params)
        url = path + ("?" + query if query else "")
        headers: Dict[str, str] = {}
        if signed:
            headers["X-MBX-APIKEY"] = self.api_key
            url += ("&" if query else "?") + "signature=" + self._signature(query)
        try:
            resp = await self._http.request(method, url, headers=headers)
        except httpx.TimeoutException:
            raise NetworkError(f"{method} {path}: timed out") from None
        except httpx.HTTPError:
            raise NetworkError(f"{method} {path}: connection error") from None

        weight = resp.headers.get("x-mbx-used-weight-1m")
        if weight and weight.isdigit():
            self.used_weight_1m = int(weight)

        status = resp.status_code
        if status in (429, 418):
            retry_after = resp.headers.get("retry-after")
            wait = int(retry_after) if (retry_after or "").isdigit() else 60
            raise RateLimited(
                f"rate limited by the testnet (HTTP {status}); backing off {wait}s",
                retry_after=wait,
            )
        if status >= 500:
            raise ServerBusy(f"{method} {path}: HTTP {status}")
        if status >= 400:
            code = None
            msg = ""
            try:
                body = resp.json()
                code = body.get("code")
                msg = body.get("msg") or ""
            except Exception:
                msg = (resp.text or "")[:200]
            raise BinanceError(f"{method} {path}: HTTP {status} code={code} {msg}",
                                status=status, code=code)
        try:
            return resp.json()
        except Exception:
            return None

    # -- public endpoints ---------------------------------------------------
    async def get_klines(self, symbol: str, interval: str, limit: int) -> List[list]:
        return await self.request("GET", "/api/v3/klines", params={
            "symbol": symbol, "interval": interval, "limit": limit})

    async def get_ticker_price(self, symbol: str) -> Dict[str, Any]:
        return await self.request("GET", "/api/v3/ticker/price",
                                  params={"symbol": symbol})

    async def get_exchange_info(self, symbol: str) -> Dict[str, Any]:
        return await self.request("GET", "/api/v3/exchangeInfo",
                                  params={"symbol": symbol})

    # -- signed endpoints ---------------------------------------------------
    async def get_account(self) -> Dict[str, Any]:
        return await self.request("GET", "/api/v3/account", signed=True)

    async def place_market_order(self, symbol: str, side: str,
                                 quantity: str) -> Dict[str, Any]:
        try:
            return await self.request("POST", "/api/v3/order", params={
                "symbol": symbol, "side": side, "type": "MARKET",
                "quantity": quantity}, signed=True)
        except (RateLimited, ServerBusy):
            raise
        except BinanceError as exc:
            raise OrderRejected(str(exc), status=exc.status, code=exc.code) from exc


# ---------------------------------------------------------------------------
# Position
# ---------------------------------------------------------------------------
class Position:
    def __init__(self, symbol: str, qty: float, entry_price: float,
                 opened_at: float, order_id: Optional[int] = None,
                 qty_available: Optional[float] = None):
        self.symbol = symbol
        self.qty = qty                       # quantity bought
        self.qty_available = (qty if qty_available is None
                              else qty_available)  # minus any fee paid in base asset
        self.entry_price = entry_price
        self.opened_at = opened_at
        self.order_id = order_id
        self.last_price = entry_price
        self.last_update = opened_at
        self.sell_failures = 0
        self.unsellable = False             # below exchange minimums

    def stop_price(self) -> float:
        return self.entry_price * (1 - STOP_LOSS_PCT)

    def take_profit_price(self) -> float:
        return self.entry_price * (1 + TAKE_PROFIT_PCT)

    def unrealized(self, price: Optional[float] = None) -> float:
        p = price if price is not None else self.last_price
        return (p - self.entry_price) * self.qty

    def pnl_pct(self, price: Optional[float] = None) -> float:
        p = price if price is not None else self.last_price
        if self.entry_price <= 0:
            return 0.0
        return (p - self.entry_price) / self.entry_price

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "qty": self.qty,
            "qty_available": self.qty_available,
            "entry_price": self.entry_price,
            "opened_at": self.opened_at,
            "order_id": self.order_id,
            "sell_failures": self.sell_failures,
            "unsellable": self.unsellable,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Position":
        return cls(
            symbol=data["symbol"],
            qty=float(data.get("qty", 0.0)),
            entry_price=float(data.get("entry_price", 0.0)),
            opened_at=float(data.get("opened_at", 0.0)),
            order_id=data.get("order_id"),
            qty_available=float(data.get("qty_available", data.get("qty", 0.0))
                                or 0.0) or None,
        )


# ---------------------------------------------------------------------------
# The agent
# ---------------------------------------------------------------------------
class TradingAgent:
    """Background agent: price feed + once-a-minute SMA crossover trading."""

    def __init__(self, state_dir: Path = STATE_DIR):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_file = self.state_dir / "agent_state.json"
        self.trades_file = self.state_dir / "trades.jsonl"
        self.decisions_file = self.state_dir / "decisions.jsonl"

        self.api_key = (os.environ.get("BINANCE_TESTNET_API_KEY") or "").strip()
        self.api_secret = (os.environ.get("BINANCE_TESTNET_API_SECRET") or "").strip()
        self.configured = bool(self.api_key and self.api_secret)

        self.public = TestnetClient("", "")          # public data only
        self.client: Optional[TestnetClient] = None  # signed calls, if configured
        self.key_ok: Optional[bool] = None           # None unknown, False rejected

        self.paused = False
        self.started_at: Optional[float] = None
        self.positions: Dict[str, Position] = {}
        self.balances: Dict[str, Dict[str, float]] = {}
        self.prices: Dict[str, float] = {}
        self.candles: Dict[str, List[List[float]]] = {s: [] for s in SYMBOLS}
        self.chart_sma: Dict[str, Dict[str, List[Optional[float]]]] = {
            s: {"fast": [], "slow": []} for s in SYMBOLS}
        self.filters: Dict[str, Dict[str, float]] = {}
        self.trades: List[Dict[str, Any]] = []
        self.decisions: Deque[Dict[str, Any]] = deque(maxlen=80)
        self.last_error: Optional[str] = None
        self.last_tick: Optional[float] = None
        self.rate_limited_until = 0.0

        self._tasks: List[asyncio.Task] = []
        self._stopping = asyncio.Event()

        self._load_state()
        self._load_trade_log()

    # -- lifecycle ----------------------------------------------------------
    async def start(self) -> None:
        self.started_at = time.time()
        self._stopping.clear()
        self._tasks.append(asyncio.create_task(self._price_loop()))
        if self.configured:
            self.client = TestnetClient(self.api_key, self.api_secret)
            self._tasks.append(asyncio.create_task(self._trade_loop()))
            logger.info("Agent starting: trading %s on the Binance Spot Testnet "
                        "(SMA %d/%d on %s candles, 2%% stop loss, 4%% take profit, "
                        "10%% position sizing).",
                        ", ".join(SYMBOLS), FAST_WINDOW, SLOW_WINDOW, CANDLE_INTERVAL)
        else:
            logger.warning(
                "Setup needed: BINANCE_TESTNET_API_KEY and BINANCE_TESTNET_API_SECRET "
                "are not set. Prices are being read from the testnet, but no "
                "trading will happen until they are added.")

    async def stop(self) -> None:
        self._stopping.set()
        for task in self._tasks:
            task.cancel()
        self._tasks = []
        await self.public.aclose()
        if self.client is not None:
            await self.client.aclose()
        self._save_state()

    # -- background loops ----------------------------------------------------
    async def _price_loop(self) -> None:
        """Every few seconds: live prices + stop-loss / take-profit checks."""
        while not self._stopping.is_set():
            try:
                for symbol in SYMBOLS:
                    data = await self.public.get_ticker_price(symbol)
                    self.prices[symbol] = float(data["price"])
                await self._risk_check()
            except RateLimited as exc:
                self._note_rate_limit(exc)
            except Exception as exc:  # never let the loop die
                self._note_error(exc)
            try:
                await asyncio.wait_for(self._stopping.wait(),
                                       timeout=PRICE_REFRESH_SECONDS)
            except asyncio.TimeoutError:
                pass

    async def _trade_loop(self) -> None:
        """Once a minute, just after each candle closes: SMA crossover."""
        await self._bootstrap()
        while not self._stopping.is_set():
            delay = TICK_SECONDS - (time.time() % TICK_SECONDS) + 3
            try:
                await asyncio.wait_for(self._stopping.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass
            if time.time() < self.rate_limited_until:
                continue
            try:
                await self.tick()
            except RateLimited as exc:
                self._note_rate_limit(exc)
            except Exception as exc:  # never let the loop die
                self._note_error(exc)

    async def _bootstrap(self) -> None:
        """One-off setup: clock sync, exchange filters, account, candles."""
        try:
            await self.public.sync_time()
            if self.client is not None:
                self.client.time_offset_ms = self.public.time_offset_ms
        except Exception as exc:
            self._note_error(exc)
        for symbol in SYMBOLS:
            try:
                info = await self.public.get_exchange_info(symbol)
                entry = info["symbols"][0]
                flt = {"step": 1e-8, "min_qty": 0.0, "min_notional": DEFAULT_MIN_NOTIONAL}
                for f in entry.get("filters", []):
                    if f["filterType"] == "LOT_SIZE":
                        flt["step"] = float(f["stepSize"])
                        flt["min_qty"] = float(f["minQty"])
                    elif f["filterType"] in ("NOTIONAL", "MIN_NOTIONAL"):
                        flt["min_notional"] = float(f.get("minNotional", DEFAULT_MIN_NOTIONAL))
                self.filters[symbol] = flt
            except Exception as exc:
                self._note_error(exc)
        if self.client is not None:
            try:
                await self._refresh_account()
                self.key_ok = True
            except Exception as exc:
                self._note_error(exc)
        for symbol in SYMBOLS:
            try:
                await self._refresh_candles(symbol)
            except Exception as exc:
                self._note_error(exc)

    # -- data refresh ---------------------------------------------------------
    async def _refresh_account(self) -> None:
        assert self.client is not None
        try:
            data = await self.client.get_account()
        except BinanceError as exc:
            if exc.code in (-2015, -2014, -2013, -1022) or exc.status == 401:
                self.key_ok = False
            raise
        self.key_ok = True
        balances: Dict[str, Dict[str, float]] = {}
        for b in data.get("balances", []):
            free = float(b.get("free", 0.0))
            locked = float(b.get("locked", 0.0))
            if free != 0.0 or locked != 0.0:
                balances[b["asset"]] = {"free": free, "locked": locked}
        self.balances = balances

    async def _refresh_candles(self, symbol: str) -> None:
        klines = await self.public.get_klines(symbol, CANDLE_INTERVAL, KLINE_LIMIT)
        candles = [[float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                    float(k[0] / 1000)] for k in klines]
        self.candles[symbol] = candles[-CANDLES_KEPT:]
        closes = [c[0] for c in candles]  # index 0 is open in our storage? no:
        # candles rows are [open, high, low, close, openTimeSeconds]
        closes = [c[3] for c in candles]
        self.chart_sma[symbol] = {
            "fast": sma_series(closes, FAST_WINDOW),
            "slow": sma_series(closes, SLOW_WINDOW),
        }

    # -- the strategy -----------------------------------------------------------
    async def tick(self) -> None:
        """One strategy tick: fetch candles, compute SMAs, decide, maybe trade."""
        self.last_tick = time.time()
        for symbol in SYMBOLS:
            try:
                klines = await self.public.get_klines(symbol, CANDLE_INTERVAL,
                                                      KLINE_LIMIT)
            except RateLimited:
                raise
            except Exception as exc:
                self._note_error(exc)
                self._log_decision(symbol, "hold", f"could not read candles: "
                                f"{self._short(exc)}", close=self.prices.get(symbol),
                                error=str(exc))
                continue

            candles = [[float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                        float(k[0] / 1000)] for k in klines]
            self.candles[symbol] = candles[-CANDLES_KEPT:]
            closes_all = [c[3] for c in candles]
            self.chart_sma[symbol] = {
                "fast": sma_series(closes_all, FAST_WINDOW),
                "slow": sma_series(closes_all, SLOW_WINDOW),
            }

            # Strategy uses CLOSED candles only: drop the still-open last one.
            closes = closes_all[:-1]
            if len(closes) < SLOW_WINDOW + 1:
                self._log_decision(symbol, "hold",
                                   f"not enough closed candles yet ({len(closes)})",
                                   close=closes[-1] if closes else None)
                continue

            fast = sma(closes, FAST_WINDOW)
            slow = sma(closes, SLOW_WINDOW)
            prev_fast = sma(closes[:-1], FAST_WINDOW)
            prev_slow = sma(closes[:-1], SLOW_WINDOW)
            price = self.prices.get(symbol) or closes[-1]

            cross = None
            if (prev_fast is not None and prev_slow is not None
                    and fast is not None and slow is not None):
                if prev_fast <= prev_slow and fast > slow:
                    cross = CROSS_UP
                elif prev_fast >= prev_slow and fast < slow:
                    cross = CROSS_DOWN

            position = self.positions.get(symbol)

            if position is not None:
                await self._manage_position(symbol, position, price, fast, slow,
                                            prev_fast, prev_slow, cross)
            else:
                await self._maybe_enter(symbol, price, fast, slow, prev_fast,
                                        prev_slow, cross)

        self._save_state()

    async def _maybe_enter(self, symbol: str, price: float,
                           fast: Optional[float], slow: Optional[float],
                           prev_fast: Optional[float], prev_slow: Optional[float],
                           cross: Optional[str]) -> None:
        if cross != CROSS_UP:
            self._log_decision(symbol, "hold",
                               f"no entry signal: SMA({FAST_WINDOW}) {self._f(fast)} "
                               f"vs SMA({SLOW_WINDOW}) {self._f(slow)}",
                               close=price, fast=fast, slow=slow,
                               prev_fast=prev_fast, prev_slow=prev_slow)
            return
        if self.paused:
            self._log_decision(symbol, "hold",
                               f"paused — would BUY: SMA({FAST_WINDOW}) crossed above "
                               f"SMA({SLOW_WINDOW})", close=price, fast=fast, slow=slow,
                               prev_fast=prev_fast, prev_slow=prev_slow, cross=cross)
            return
        if self.key_ok is False:
            self._log_decision(symbol, "hold",
                               "signal to BUY, but the testnet rejected the API key — "
                               "check BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET",
                               close=price, fast=fast, slow=slow, cross=cross,
                               error="api key rejected")
            return

        # Position size: at most 10% of the free USDT balance.
        try:
            await self._refresh_account()
        except Exception as exc:
            self._note_error(exc)
            self._log_decision(symbol, "hold",
                               f"signal to BUY, but could not read the test balance: "
                               f"{self._short(exc)}", close=price, fast=fast, slow=slow,
                               cross=cross, error=str(exc))
            return

        usdt = self.balances.get("USDT", {}).get("free", 0.0)
        flt = self.filters.get(symbol, {"step": 1e-8, "min_qty": 0.0,
                                        "min_notional": DEFAULT_MIN_NOTIONAL})
        spend = usdt * POSITION_FRACTION
        min_notional = flt.get("min_notional", DEFAULT_MIN_NOTIONAL)

        if usdt < min_notional / POSITION_FRACTION:
            self._log_decision(symbol, "hold",
                               f"BUY signal (SMA {FAST_WINDOW} crossed above "
                               f"SMA {SLOW_WINDOW}), but the free test USDT balance "
                               f"({usdt:.2f}) is too small: 10% of it is below the "
                               f"{min_notional:.0f} USDT minimum order size",
                               close=price, fast=fast, slow=slow, cross=cross,
                               error="insufficient test USDT")
            return

        qty_dec = floor_qty(spend / price, flt["step"])
        if qty_dec <= 0 or float(qty_dec) * price < min_notional:
            self._log_decision(symbol, "hold",
                               f"BUY signal, but the order size (10% of {usdt:.2f} USDT "
                               f"= {spend:.2f} USDT) is below the "
                               f"{min_notional:.0f} USDT minimum",
                               close=price, fast=fast, slow=slow, cross=cross,
                               error="order below minimum size")
            return

        qty_str = qty_string(float(qty_dec), flt["step"])
        try:
            order = await self.client.place_market_order(symbol, "BUY", qty_str)
        except Exception as exc:
            self._note_error(exc)
            self._log_decision(symbol, "hold",
                               f"BUY signal, but the testnet rejected the order: "
                               f"{self._short(exc)}", close=price, fast=fast, slow=slow,
                               cross=cross, error=str(exc))
            return

        executed = float(order.get("executedQty", 0.0))
        quote = float(order.get("cummulativeQuoteQty", 0.0))
        fill_price = (quote / executed) if executed > 0 else price
        base_asset = symbol[:-4]  # BTCUSDT -> BTC
        base_fee = 0.0
        fees: List[Dict[str, Any]] = []
        for fill in order.get("fills", []) or []:
            amount = float(fill.get("commission", 0.0))
            asset = fill.get("commissionAsset", "")
            if amount:
                fees.append({"asset": asset, "amount": amount})
                if asset == base_asset:
                    base_fee += amount

        position = Position(symbol=symbol, qty=executed, entry_price=fill_price,
                            opened_at=time.time(),
                            order_id=order.get("orderId"),
                            qty_available=max(0.0, executed - base_fee))
        self.positions[symbol] = position
        self.prices[symbol] = fill_price
        trade = {
            "ts": time.time(),
            "symbol": symbol,
            "side": "BUY",
            "qty": executed,
            "price": fill_price,
            "quote_qty": quote,
            "fees": fees,
            "order_id": order.get("orderId"),
            "reason": f"SMA({FAST_WINDOW}) crossed above SMA({SLOW_WINDOW})",
            "entry_price": fill_price,
            "realized_pnl": 0.0,
            "pnl_pct": 0.0,
        }
        self.trades.append(trade)
        self._append_jsonl(self.trades_file, trade)
        self._save_state()
        self._log_decision(
            symbol, "buy",
            f"BUY signal: SMA({FAST_WINDOW}) {self._f(fast)} crossed above "
            f"SMA({SLOW_WINDOW}) {self._f(slow)} — market buy {executed} "
            f"{base_asset} for {quote:.2f} USDT (10% of free balance)",
            close=price, fast=fast, slow=slow, prev_fast=prev_fast,
            prev_slow=prev_slow, cross=cross, order_id=order.get("orderId"),
            executed_qty=executed, quote_qty=quote, price=fill_price)
        logger.info("TRADE BUY %s qty=%s price=%.2f quote=%.2f (SMA cross up)",
                    symbol, executed, fill_price, quote)

    async def _manage_position(self, symbol: str, position: Position,
                               price: float, fast: Optional[float],
                               slow: Optional[float],
                               prev_fast: Optional[float],
                               prev_slow: Optional[float],
                               cross: Optional[str]) -> None:
        position.last_price = price
        position.last_update = time.time()

        exit_reason = None
        if price <= position.stop_price():
            exit_reason = (f"stop loss hit: price {price:.2f} ≤ stop "
                           f"{position.stop_price():.2f} (−{STOP_LOSS_PCT*100:.0f}%)")
        elif price >= position.take_profit_price():
            exit_reason = (f"take profit hit: price {price:.2f} ≥ target "
                           f"{position.take_profit_price():.2f} (+{TAKE_PROFIT_PCT*100:.0f}%)")
        elif cross == CROSS_DOWN:
            exit_reason = (f"SMA({FAST_WINDOW}) crossed below SMA({SLOW_WINDOW})")

        if exit_reason is None:
            self._log_decision(
                symbol, "hold",
                f"in position (entry {position.entry_price:.2f}, "
                f"P&L {position.pnl_pct(price)*100:+.2f}%): holding — no exit signal "
                f"(stop {position.stop_price():.2f}, target "
                f"{position.take_profit_price():.2f})",
                close=price, fast=fast, slow=slow, prev_fast=prev_fast,
                prev_slow=prev_slow)
            return

        if self.paused:
            self._log_decision(
                symbol, "hold", f"paused — would SELL: {exit_reason}",
                close=price, fast=fast, slow=slow, prev_fast=prev_fast,
                prev_slow=prev_slow, cross=cross)
            return

        await self._exit_position(symbol, position, exit_reason, price,
                                  fast=fast, slow=slow, prev_fast=prev_fast,
                                  prev_slow=prev_slow, cross=cross)

    async def _risk_check(self) -> None:
        """Between minute ticks: stop loss / take profit on live prices."""
        if self.paused or not self.positions or self.client is None:
            return
        for symbol, position in list(self.positions.items()):
            price = self.prices.get(symbol)
            if price is None:
                continue
            if price <= position.stop_price():
                await self._exit_position(symbol, position,
                                          f"stop loss hit: price {price:.2f} ≤ stop "
                                          f"{position.stop_price():.2f} "
                                          f"(−{STOP_LOSS_PCT*100:.0f}%)", price)
            elif price >= position.take_profit_price():
                await self._exit_position(symbol, position,
                                          f"take profit hit: price {price:.2f} ≥ target "
                                          f"{position.take_profit_price():.2f} "
                                          f"(+{TAKE_PROFIT_PCT*100:.0f}%)", price)
            else:
                position.last_price = price
                position.last_update = time.time()

    async def _exit_position(self, symbol: str, position: Position,
                             reason: str, price: float,
                             fast: Optional[float] = None,
                             slow: Optional[float] = None,
                             prev_fast: Optional[float] = None,
                             prev_slow: Optional[float] = None,
                             cross: Optional[str] = None) -> None:
        if self.client is None:
            self._log_decision(symbol, "hold",
                               f"exit signal ({reason}) ignored: no API credentials, "
                               "the agent cannot place orders", close=price,
                               error="not configured")
            return
        if position.unsellable:
            self._log_decision(symbol, "hold",
                               f"exit signal ({reason}) ignored: remaining quantity "
                               f"is below the exchange minimum and cannot be sold",
                               close=price, fast=fast, slow=slow, cross=cross)
            return
        if self.key_ok is False:
            self._log_decision(symbol, "hold",
                               f"exit signal ({reason}), but the testnet rejected the "
                               f"API key — check the environment variables",
                               close=price, fast=fast, slow=slow, cross=cross,
                               error="api key rejected")
            return

        flt = self.filters.get(symbol, {"step": 1e-8, "min_qty": 0.0,
                                        "min_notional": DEFAULT_MIN_NOTIONAL})
        base_asset = symbol[:-4]

        # Read the balance fresh before selling: the copy in memory dates
        # from before the buy that opened this position, so it can be lower
        # than what we really hold now (or zero on a fresh account) and
        # would wrongly cap or block the sell.
        try:
            await self._refresh_account()
        except Exception as exc:
            self._note_error(exc)  # keep going with the last known balance

        # Never try to sell more than is actually free on the testnet.
        free_base = self.balances.get(base_asset, {}).get("free", None)
        qty = position.qty_available
        if free_base is not None:
            qty = min(qty, free_base)
        qty_dec = floor_qty(qty, flt["step"])
        if qty_dec <= 0 or float(qty_dec) < flt.get("min_qty", 0.0):
            position.unsellable = True
            self._save_state()
            self._log_decision(symbol, "hold",
                               f"exit signal ({reason}), but the remaining quantity "
                               f"({qty:.8f} {base_asset}) is below the exchange "
                               f"minimum — position closed in the books at a loss of "
                               f"{position.unrealized(price):+.2f} USDT unrealized",
                               close=price, fast=fast, slow=slow, cross=cross,
                               error="dust: cannot sell")
            return

        qty_str = qty_string(float(qty_dec), flt["step"])
        try:
            order = await self.client.place_market_order(symbol, "SELL", qty_str)
        except Exception as exc:
            position.sell_failures += 1
            self._note_error(exc)
            if position.sell_failures >= 3:
                position.unsellable = True
                self._save_state()
            self._log_decision(symbol, "hold",
                               f"SELL signal ({reason}), but the testnet rejected the "
                               f"order: {self._short(exc)} (attempt "
                               f"{position.sell_failures})", close=price, fast=fast,
                               slow=slow, cross=cross, error=str(exc))
            return

        executed = float(order.get("executedQty", 0.0))
        quote = float(order.get("cummulativeQuoteQty", 0.0))
        fill_price = (quote / executed) if executed > 0 else price
        fees = [{"asset": f.get("commissionAsset", ""),
                 "amount": float(f.get("commission", 0.0))}
                for f in (order.get("fills", []) or [])
                if float(f.get("commission", 0.0))]

        realized = (fill_price - position.entry_price) * executed
        pnl_pct = ((fill_price / position.entry_price) - 1) if position.entry_price else 0.0
        trade = {
            "ts": time.time(),
            "symbol": symbol,
            "side": "SELL",
            "qty": executed,
            "price": fill_price,
            "quote_qty": quote,
            "fees": fees,
            "order_id": order.get("orderId"),
            "reason": reason,
            "entry_price": position.entry_price,
            "realized_pnl": realized,
            "pnl_pct": pnl_pct,
        }
        self.trades.append(trade)
        self._append_jsonl(self.trades_file, trade)

        remaining = position.qty_available - executed
        if remaining > 0 and remaining * fill_price >= flt.get("min_notional",
                                                               DEFAULT_MIN_NOTIONAL):
            # partial fill: keep what is left as the position
            position.qty_available = remaining
            position.qty = remaining
            position.sell_failures = 0
        else:
            self.positions.pop(symbol, None)
        self._save_state()
        self._log_decision(
            symbol, "sell", f"SELL: {reason} — market sold {executed} {base_asset} "
            f"at {fill_price:.2f} (entry {position.entry_price:.2f}, "
            f"P&L {realized:+.2f} USDT)",
            close=price, fast=fast, slow=slow, prev_fast=prev_fast,
            prev_slow=prev_slow, cross=cross, order_id=order.get("orderId"),
            executed_qty=executed, quote_qty=quote, price=fill_price)
        logger.info("TRADE SELL %s qty=%s price=%.2f quote=%.2f pnl=%+.2f (%s)",
                    symbol, executed, fill_price, quote, realized, reason)

    # -- pause / resume --------------------------------------------------------
    def set_paused(self, paused: bool) -> None:
        if paused == self.paused:
            return
        self.paused = paused
        self._save_state()
        action = "paused" if paused else "resumed"
        self._log_decision(None, action,
                           f"agent {action} by the operator"
                           + (" — no orders will be placed while paused"
                              if paused else " — automatic trading is on again"))
        logger.info("Agent %s by the operator.", action)

    # -- logging ------------------------------------------------------------------
    def _log_decision(self, symbol: Optional[str], action: str, reason: str,
                      close: Optional[float] = None,
                      fast: Optional[float] = None,
                      slow: Optional[float] = None,
                      prev_fast: Optional[float] = None,
                      prev_slow: Optional[float] = None,
                      cross: Optional[str] = None,
                      order_id: Optional[int] = None,
                      executed_qty: float = 0.0,
                      quote_qty: float = 0.0,
                      price: Optional[float] = None,
                      error: Optional[str] = None) -> None:
        record = {
            "ts": time.time(),
            "symbol": symbol,
            "action": action,
            "reason": reason,
            "close": close,
            "fast": fast,
            "slow": slow,
            "prev_fast": prev_fast,
            "prev_slow": prev_slow,
            "cross": cross,
            "order_id": order_id,
            "executed_qty": executed_qty,
            "quote_qty": quote_qty,
            "price": price if price is not None else close,
            "error": error,
        }
        self.decisions.append(record)
        self._append_jsonl(self.decisions_file, record)
        logger.info("DECISION %s %s: %s", symbol or "agent", action, reason)

    def _note_error(self, exc: Exception) -> None:
        message = str(exc) or exc.__class__.__name__
        self.last_error = f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC — {message}"
        logger.warning("Recoverable error: %s", message)

    def _note_rate_limit(self, exc: RateLimited) -> None:
        self.rate_limited_until = time.time() + exc.retry_after
        self.last_error = (f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC — "
                           f"rate limited by the testnet, backing off {exc.retry_after}s")
        logger.warning("Rate limited by the testnet: backing off %ss "
                       "(the agent will catch up on its own).", exc.retry_after)

    @staticmethod
    def _f(value: Optional[float]) -> str:
        return f"{value:.2f}" if value is not None else "n/a"

    @staticmethod
    def _short(exc: Exception) -> str:
        text = str(exc) or exc.__class__.__name__
        return text if len(text) <= 180 else text[:177] + "..."

    # -- persistence ------------------------------------------------------------
    def _append_jsonl(self, path: Path, record: Dict[str, Any]) -> None:
        try:
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json_dumps(record) + "\n")
        except OSError as exc:
            logger.warning("Could not append to %s: %s", path.name, exc)

    def _save_state(self) -> None:
        state = {
            "paused": self.paused,
            "positions": {s: p.to_dict() for s, p in self.positions.items()},
            "saved_at": time.time(),
        }
        try:
            self.state_file.write_text(json_dumps(state), encoding="utf-8")
        except OSError as exc:
            logger.warning("Could not save state: %s", exc)

    def _load_state(self) -> None:
        try:
            if not self.state_file.exists():
                return
            data = json_loads(self.state_file.read_text(encoding="utf-8"))
            self.paused = bool(data.get("paused", False))
            for sym, pos in (data.get("positions") or {}).items():
                try:
                    self.positions[sym] = Position.from_dict(pos)
                except (KeyError, ValueError, TypeError):
                    continue
            logger.info("Restored state: paused=%s, %d open position(s).",
                        self.paused, len(self.positions))
        except (OSError, ValueError) as exc:
            logger.warning("Could not load saved state (%s); starting fresh.", exc)

    def _load_trade_log(self) -> None:
        if not self.trades_file.exists():
            return
        trades: List[Dict[str, Any]] = []
        try:
            with self.trades_file.open("r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        trades.append(json_loads(line))
                    except ValueError:
                        continue
        except OSError as exc:
            logger.warning("Could not read the trade log: %s", exc)
            return
        self.trades = trades[-1000:]
        logger.info("Loaded %d past trade(s) from the log.", len(self.trades))

    # -- dashboard snapshot -------------------------------------------------------
    def snapshot(self) -> Dict[str, Any]:
        now = time.time()
        today_start = utc_today_start()

        today_realized = sum(t.get("realized_pnl", 0.0)
                             for t in self.trades
                             if t.get("side") == "SELL" and t.get("ts", 0) >= today_start)
        total_realized = sum(t.get("realized_pnl", 0.0)
                             for t in self.trades if t.get("side") == "SELL")

        usdt = self.balances.get("USDT", {}).get("free", 0.0)
        usdt_locked = self.balances.get("USDT", {}).get("locked", 0.0)

        positions_view = []
        unrealized_today = 0.0
        unrealized_total = 0.0
        for symbol, p in sorted(self.positions.items()):
            price = self.prices.get(symbol, p.last_price)
            unrl = p.unrealized(price)
            pct = p.pnl_pct(price)
            if p.opened_at >= today_start:
                unrealized_today += unrl
            unrealized_total += unrl
            positions_view.append({
                "symbol": symbol,
                "qty": p.qty,
                "entry_price": p.entry_price,
                "current_price": price,
                "unrealized_pnl": unrl,
                "unrealized_pct": pct,
                "stop_price": p.stop_price(),
                "take_profit_price": p.take_profit_price(),
                "opened_at": p.opened_at,
                "order_id": p.order_id,
                "unsellable": p.unsellable,
            })

        base_value = 0.0
        for asset, amounts in self.balances.items():
            if asset == "USDT":
                continue
            symbol = asset + "USDT"
            price = self.prices.get(symbol)
            if price:
                base_value += (amounts.get("free", 0.0)
                               + amounts.get("locked", 0.0)) * price

        mode = "setup" if not self.configured else (
            "key_error" if self.key_ok is False else "live")

        return {
            "mode": mode,
            "paused": self.paused,
            "base_url": TESTNET_BASE_URL,
            "symbols": SYMBOLS,
            "strategy": {
                "interval": CANDLE_INTERVAL,
                "fast": FAST_WINDOW,
                "slow": SLOW_WINDOW,
                "position_fraction": POSITION_FRACTION,
                "stop_loss_pct": STOP_LOSS_PCT,
                "take_profit_pct": TAKE_PROFIT_PCT,
            },
            "server_time": now,
            "started_at": self.started_at,
            "last_tick": self.last_tick,
            "last_error": self.last_error,
            "used_weight_1m": self.public.used_weight_1m,
            "prices": self.prices,
            "balances": sorted(
                ({"asset": a, "free": v.get("free", 0.0),
                  "locked": v.get("locked", 0.0)}
                 for a, v in self.balances.items()),
                key=lambda b: b["asset"]),
            "usdt_free": usdt,
            "usdt_locked": usdt_locked,
            "equity_usdt": usdt + usdt_locked + base_value,
            "positions": positions_view,
            "candles": self.candles,
            "sma": self.chart_sma,
            "pnl": {
                "today_realized": today_realized,
                "today_unrealized": unrealized_today,
                "today_total": today_realized + unrealized_today,
                "total_realized": total_realized,
                "total_unrealized": unrealized_total,
                "total": total_realized + unrealized_total,
                "today_trades": sum(1 for t in self.trades
                                    if t.get("ts", 0) >= today_start),
                "total_trades": len(self.trades),
                "wins": sum(1 for t in self.trades
                            if t.get("side") == "SELL"
                            and t.get("realized_pnl", 0.0) > 0),
                "losses": sum(1 for t in self.trades
                              if t.get("side") == "SELL"
                              and t.get("realized_pnl", 0.0) < 0),
            },
            "trades": list(reversed(self.trades[-100:])),
            "decisions": list(reversed(list(self.decisions)[-40:])),
        }


# JSON helpers (named to avoid shadowing anything)
def json_dumps(obj: Any) -> str:
    import json
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def json_loads(text: str) -> Any:
    import json
    return json.loads(text)
