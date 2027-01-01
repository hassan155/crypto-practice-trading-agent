"""Practice Trading Agent — Binance Spot Testnet, test money only.

A FastAPI server that serves a one-page dashboard and runs the trading
engine in the background. It trades ONLY free test money on
https://testnet.binance.vision and never real funds.
"""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import engine
from engine import TESTNET_BASE_URL, TradingAgent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

log = logging.getLogger("server")

# ---------------------------------------------------------------------------
# Safety: refuse to start if the engine target is anything but the testnet.
# ---------------------------------------------------------------------------
if TESTNET_BASE_URL != "https://testnet.binance.vision":
    raise RuntimeError(
        "Refusing to start: the trading target must be "
        "https://testnet.binance.vision (Binance Spot Testnet) and nothing else."
    )

app = FastAPI(title="Practice Trading Agent", version="1.0.0")
agent = TradingAgent()


@app.on_event("startup")
async def _startup() -> None:
    if agent.configured:
        log.info(
            "Binance Spot Testnet API key present — the agent will place market "
            "orders automatically, with no approval needed, on %s only.",
            TESTNET_BASE_URL,
        )
    await agent.start()
    if not agent.configured:
        log.warning(
            "BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET are missing. "
            "The dashboard shows a setup screen instead of the practice balance."
        )


@app.on_event("shutdown")
async def _shutdown() -> None:
    await agent.stop()
    log.info("Agent stopped.")


@app.get("/api/state")
async def api_state() -> JSONResponse:
    snap = agent.snapshot()
    snap["key_present"] = agent.configured
    snap["key_ok"] = agent.key_ok
    return JSONResponse(snap)


@app.post("/api/pause")
async def api_pause() -> JSONResponse:
    agent.set_paused(True)
    snap = agent.snapshot()
    snap["key_present"] = agent.configured
    snap["key_ok"] = agent.key_ok
    return JSONResponse(snap)


@app.post("/api/resume")
async def api_resume() -> JSONResponse:
    agent.set_paused(False)
    snap = agent.snapshot()
    snap["key_present"] = agent.configured
    snap["key_ok"] = agent.key_ok
    return JSONResponse(snap)


@app.get("/healthz")
async def healthz() -> JSONResponse:
    return JSONResponse({"status": "ok", "practice_mode": True,
                         "base_url": TESTNET_BASE_URL})


# The one-page dashboard: a single HTML file with no build step.
INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(INDEX_PATH.read_text(encoding="utf-8"))


# Serve /static/* straight from disk (no reason to change anything here).
app.mount("/static", StaticFiles(directory=str(
    Path(__file__).resolve().parent / "static")), name="static")


# --- local run -------------------------------------------------------------
if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
