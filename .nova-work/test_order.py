"""One-off end-to-end test against the Binance Spot Testnet (TEST MONEY ONLY).

Proves, through the engine's own code paths:
  1. the signed /api/v3/account call returns the real testnet balance,
  2. the engine can place a real market order (tiny ETHUSDT buy),
  3. the engine's exit path can sell it back (with a fresh balance read),
Never prints the API key or secret.
"""
import asyncio
import sys
import time

sys.path.insert(0, "/workspace")

import engine
from engine import Position, TradingAgent, floor_qty, qty_string

SYMBOL = "ETHUSDT"
BASE = "ETH"
SPEND = 20.0  # USDT — a tiny order, test money only


async def main() -> None:
    ag = TradingAgent()
    if not ag.configured:
        print("FAIL: BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET missing")
        return

    # start() does exactly this in the server; do the same here so the
    # signed client exists before bootstrap.
    ag.client = engine.TestnetClient(ag.api_key, ag.api_secret)

    await ag._bootstrap()
    print("bootstrap done")
    print("key_ok (signed /api/v3/account accepted):", ag.key_ok)
    usdt = ag.balances.get("USDT", {}).get("free", 0.0)
    print(f"signed account call returned: USDT free = {usdt:.2f}")
    if ag.key_ok is not True:
        print("FAIL: the testnet rejected the API key — not placing orders")
        await ag.public.aclose()
        return

    ticker = await ag.public.get_ticker_price(SYMBOL)
    price = float(ticker["price"])
    print(f"{SYMBOL} live testnet price: {price:.2f}")

    flt = ag.filters[SYMBOL]
    print("exchange filters:", flt)

    qty_dec = floor_qty(SPEND / price, flt["step"])
    if qty_dec <= 0 or float(qty_dec) * price < flt.get("min_notional", 5.0):
        print(f"FAIL: spend {SPEND} USDT is below the exchange minimum")
        return
    qty_str = qty_string(float(qty_dec), flt["step"])
    print(f"placing MARKET BUY {qty_str} {BASE} (~{SPEND} USDT)…")
    order = await ag.client.place_market_order(SYMBOL, "BUY", qty_str)

    executed = float(order.get("executedQty", 0.0))
    quote = float(order.get("cummulativeQuoteQty", 0.0))
    fill_price = quote / executed if executed > 0 else price
    print(f"BUY order {order.get('orderId')}: status={order.get('status')} "
          f"qty={executed} quote={quote:.2f} avg price={fill_price:.2f}")
    if executed <= 0:
        print("FAIL: order did not fill")
        return

    fees = [{"asset": f.get("commissionAsset", ""),
             "amount": float(f.get("commission", 0.0))}
            for f in (order.get("fills", []) or [])
            if float(f.get("commission", 0.0))]
    base_fee = sum(f["amount"] for f in fees if f["asset"] == BASE)
    print("fees:", fees)

    trade = {
        "ts": time.time(), "symbol": SYMBOL, "side": "BUY",
        "qty": executed, "price": fill_price, "quote_qty": quote,
        "fees": fees, "order_id": order.get("orderId"),
        "reason": "manual end-to-end test: real market buy on the testnet "
                  "(test money only)",
        "entry_price": fill_price, "realized_pnl": 0.0, "pnl_pct": 0.0,
    }
    ag.trades.append(trade)
    ag._append_jsonl(ag.trades_file, trade)
    position = Position(symbol=SYMBOL, qty=executed, entry_price=fill_price,
                        opened_at=time.time(), order_id=order.get("orderId"),
                        qty_available=max(0.0, executed - base_fee))
    ag.positions[SYMBOL] = position
    ag._save_state()
    ag._log_decision(SYMBOL, "buy",
                     "manual end-to-end test: market buy "
                     f"{executed} {BASE} for {quote:.2f} USDT",
                     close=price, price=fill_price, order_id=order.get("orderId"),
                     executed_qty=executed, quote_qty=quote)

    await asyncio.sleep(2)
    ticker = await ag.public.get_ticker_price(SYMBOL)
    price = float(ticker["price"])
    print(f"selling back at ~{price:.2f} through the engine exit path…")
    await ag._exit_position(SYMBOL, position,
                            "manual end-to-end test: selling the test buy back "
                            "(test money only)", price)

    print("positions after exit:", list(ag.positions))
    await ag._refresh_account()
    print(f"after round trip: USDT free = "
          f"{ag.balances.get('USDT', {}).get('free', 0.0):.2f}, "
          f"{BASE} free = {ag.balances.get(BASE, {}).get('free', 0.0)}")
    print("DONE: full round trip through the engine worked")


asyncio.run(main())
