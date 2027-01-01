# Crypto Practice Trading Agent

An autonomous crypto trading agent that trades **free test money only** on the
[Binance Spot Testnet](https://testnet.binance.vision) — never real funds.
It watches the market, decides, buys and sells on its own, and shows everything
it is doing on a live one-page dashboard.

Made with [NOVA](https://runnova.ai).

## What it does

- Watches **BTC/USDT** and **ETH/USDT** on 1-minute candles from the Binance
  Spot Testnet, refreshing prices every 10 seconds.
- Strategy: **SMA(9) vs SMA(21) crossover** — buys when the 9-minute average
  crosses above the 21-minute one, closes the position when it crosses below.
- Risk management on every open position: **2% stop loss** and **4% take
  profit**, checked on every price refresh.
- Position sizing: at most **10% of the free USDT balance** per buy, and one
  open position per symbol.
- Logs every decision and trade with its reason, to the dashboard and to
  `state/decisions.jsonl` and `state/trades.jsonl`.
- The dashboard shows balances, open positions, live P&L, price charts with
  both SMAs, the decision feed, and a pause/resume switch.

## Safety

- The engine's target URL is **hard-coded** to
  `https://testnet.binance.vision`: the HTTP client refuses to construct itself
  against any other address, and the server refuses to start if the target is
  anything else. It cannot point at the real-money Binance API.
- API credentials are read from environment variables and never appear in the
  code, the logs, the trade log or the dashboard.
- This is practice software: it trades testnet (fake) balances only, and it is
  not financial advice.

## Setup

1. Sign up at <https://testnet.binance.vision> — you get free testnet API keys
   and a test balance automatically.
2. Set the two environment variables:

   ```bash
   export BINANCE_TESTNET_API_KEY=your_testnet_key
   export BINANCE_TESTNET_API_SECRET=your_testnet_secret
   ```

   Without them the app still runs and streams live testnet prices, but the
   dashboard shows a setup screen instead of a trading agent.

3. Install and start (Python 3.9+; the core of `requirements.txt` is FastAPI,
   Uvicorn and httpx):

   ```bash
   pip install -r requirements.txt
   python main.py   # serves on PORT (default 8000)
   ```

4. Open <http://localhost:8000>.

## HTTP API

| Route         | What it does                                                        |
| ------------- | ------------------------------------------------------------------- |
| `/`           | The dashboard                                                       |
| `/api/state`  | JSON snapshot: balances, positions, P&L, recent decisions            |
| `/api/pause`  | Pause the agent                                                     |
| `/api/resume` | Resume the agent                                                    |
| `/healthz`    | Health check                                                        |

## Project layout

```
main.py            FastAPI app: serves the dashboard, starts and stops the agent
engine.py          The trading agent: testnet client, strategy, risk checks
static/index.html  The dashboard
static/style.css   Dashboard styles
state/             Runtime state and logs (created on first run, git-ignored)
```
