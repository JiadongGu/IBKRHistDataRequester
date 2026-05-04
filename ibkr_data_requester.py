"""
IBKR Historical Data Requester
==============================

Fetches 1-second OHLCV + best-bid/ask bars from Interactive Brokers for one or
more US equity symbols across a range of trading days, paced to respect IBKR's
historical-data pacing rules, and writes CSV files matching the platform's
14-column schema.

IBKR pacing rules respected:
  * 1-sec bars: <= 30 minutes (1800 s) per request -> day split into 13 chunks
  * <= 60 requests per rolling 10 minutes (BID_ASK counts as 2)
  * No identical request within 15 seconds
  * <= 6 requests per 2 seconds for same contract/exchange/tick-type
  * <= 50 simultaneous open requests

CSV schema (14 columns):
    timestamp, symbol, open, high, low, close, volume, trade_count,
    last_price, bid, ask, bid_size, ask_size, spread

File layout (relative to the script):
    stock_data/daily/{SYMBOL}/{SYMBOL}_{YYYY-MM-DD}.csv
    stock_data/master/{SYMBOL}_all.csv
    stock_data/checksums.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path
from typing import Iterable

import pandas as pd
import pytz
import yaml
from ib_insync import IB, Stock, util

try:
    import pandas_market_calendars as mcal
    _HAVE_MCAL = True
except ImportError:
    _HAVE_MCAL = False


PST = pytz.timezone("America/Los_Angeles")
ET = pytz.timezone("America/New_York")
UTC = pytz.utc

# Regular trading session in PST
SESSION_OPEN_PST = dtime(6, 30)
SESSION_CLOSE_PST = dtime(13, 0)

# Per-request window: 30 minutes of 1-sec bars = 1800 bars (IBKR cap).
CHUNK_MINUTES = 30
CHUNKS_PER_DAY = 13  # 06:30..13:00 inclusive end -> 6.5h / 0.5h = 13

CSV_COLUMNS = [
    "timestamp", "symbol", "open", "high", "low", "close", "volume",
    "trade_count", "last_price", "bid", "ask", "bid_size", "ask_size", "spread",
]


# ---------------------------------------------------------------------------
# Pacing
# ---------------------------------------------------------------------------

class Pacer:
    """Enforces IBKR historical-data pacing limits.

    BID_ASK requests are counted twice toward the 60/10-min and 6/2-sec rules,
    matching IBKR's accounting.
    """

    WINDOW_10MIN = 600.0
    WINDOW_2SEC = 2.0
    MAX_PER_10MIN = 60
    MAX_PER_2SEC = 6
    IDENTICAL_GUARD_SEC = 15.0

    def __init__(self, base_spacing_sec: float = 11.0):
        self.base_spacing = base_spacing_sec
        self._timeline: deque[tuple[float, int]] = deque()  # (ts, weight)
        self._recent_identical: dict[tuple, float] = {}
        self._last_request_ts: float = 0.0
        self.log = logging.getLogger("Pacer")

    def _prune(self, now: float) -> None:
        cutoff = now - self.WINDOW_10MIN
        while self._timeline and self._timeline[0][0] < cutoff:
            self._timeline.popleft()
        # Drop identical-request guards older than 15s
        stale = [k for k, t in self._recent_identical.items()
                 if now - t > self.IDENTICAL_GUARD_SEC]
        for k in stale:
            del self._recent_identical[k]

    def _weight(self, what_to_show: str) -> int:
        return 2 if what_to_show.upper() == "BID_ASK" else 1

    def wait_for_slot(self, identity: tuple, what_to_show: str) -> None:
        weight = self._weight(what_to_show)
        while True:
            now = time.monotonic()
            self._prune(now)

            # Identical request guard
            last_identical = self._recent_identical.get(identity)
            if last_identical is not None:
                gap = now - last_identical
                if gap < self.IDENTICAL_GUARD_SEC:
                    sleep_for = self.IDENTICAL_GUARD_SEC - gap + 0.1
                    self.log.info("Pacing: identical-request guard, sleeping %.1fs", sleep_for)
                    time.sleep(sleep_for)
                    continue

            # Base spacing between any two requests
            since_last = now - self._last_request_ts
            if since_last < self.base_spacing:
                sleep_for = self.base_spacing - since_last
                time.sleep(sleep_for)
                continue

            # 60 / 10-min weighted limit
            used_10min = sum(w for _, w in self._timeline)
            if used_10min + weight > self.MAX_PER_10MIN:
                # Wait until the oldest entry falls out of the window
                oldest_ts = self._timeline[0][0]
                sleep_for = (oldest_ts + self.WINDOW_10MIN) - now + 0.5
                sleep_for = max(sleep_for, 1.0)
                self.log.info("Pacing: 10-min budget full (%d/%d w=%d); sleeping %.1fs",
                              used_10min, self.MAX_PER_10MIN, weight, sleep_for)
                time.sleep(sleep_for)
                continue

            # 6 / 2-sec weighted burst limit
            cutoff_2s = now - self.WINDOW_2SEC
            used_2s = sum(w for ts, w in self._timeline if ts >= cutoff_2s)
            if used_2s + weight > self.MAX_PER_2SEC:
                time.sleep(0.5)
                continue

            # OK to fire
            self._timeline.append((now, weight))
            self._recent_identical[identity] = now
            self._last_request_ts = now
            return


# ---------------------------------------------------------------------------
# IBKR fetch
# ---------------------------------------------------------------------------

@dataclass
class FetchConfig:
    host: str
    port: int
    client_id: int
    spacing_sec: float
    connect_timeout_sec: float
    sec_type: str
    exchange: str
    primary_exchange: str
    currency: str
    use_rth: bool
    min_valid_rows: int
    output_dir: Path


def load_config(path: Path) -> FetchConfig:
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}. Copy config.example.yaml to config.yaml")
    with open(path) as f:
        raw = yaml.safe_load(f)
    return FetchConfig(
        host=raw["ibkr"]["host"],
        port=int(raw["ibkr"]["port"]),
        client_id=int(raw["ibkr"]["client_id"]),
        spacing_sec=float(raw["ibkr"].get("request_spacing_sec", 11)),
        connect_timeout_sec=float(raw["ibkr"].get("connect_timeout_sec", 30)),
        sec_type=raw["contract"].get("sec_type", "STK"),
        exchange=raw["contract"].get("exchange", "SMART"),
        primary_exchange=raw["contract"].get("primary_exchange", "NASDAQ"),
        currency=raw["contract"].get("currency", "USD"),
        use_rth=bool(raw["defaults"].get("use_rth", True)),
        min_valid_rows=int(raw["defaults"].get("min_valid_rows", 1000)),
        output_dir=Path(raw.get("output_dir", "stock_data")),
    )


def make_contract(cfg: FetchConfig, symbol: str) -> Stock:
    return Stock(symbol, cfg.exchange, cfg.currency, primaryExchange=cfg.primary_exchange)


def chunk_end_times_pst(d: date) -> list[datetime]:
    """13 chunk-end timestamps (PST, tz-aware), 07:00..13:00 in 30-min steps."""
    ends = []
    start_dt = PST.localize(datetime.combine(d, SESSION_OPEN_PST))
    for i in range(1, CHUNKS_PER_DAY + 1):
        ends.append(start_dt + timedelta(minutes=CHUNK_MINUTES * i))
    return ends


def is_trading_day(d: date) -> bool:
    if d.weekday() >= 5:
        return False
    if _HAVE_MCAL:
        nyse = mcal.get_calendar("NYSE")
        sched = nyse.schedule(start_date=d, end_date=d)
        return not sched.empty
    return True  # best effort if calendar lib missing


def request_chunk(ib: IB, contract: Stock, end_dt_pst: datetime,
                  what_to_show: str, use_rth: bool) -> pd.DataFrame:
    """Fetch a single 30-minute window of 1-sec bars ending at end_dt_pst.

    `endDateTime` is sent in UTC (yyyymmdd-HH:MM:SS) per IBKR's preferred form.
    """
    end_utc = end_dt_pst.astimezone(UTC)
    end_str = end_utc.strftime("%Y%m%d-%H:%M:%S")
    bars = ib.reqHistoricalData(
        contract,
        endDateTime=end_str,
        durationStr=f"{CHUNK_MINUTES * 60} S",
        barSizeSetting="1 secs",
        whatToShow=what_to_show,
        useRTH=use_rth,
        formatDate=2,           # epoch UTC
        keepUpToDate=False,
    )
    if not bars:
        return pd.DataFrame()
    df = util.df(bars)
    if df is None or df.empty:
        return pd.DataFrame()
    # ib_insync returns UTC timestamps when formatDate=2
    df["date"] = pd.to_datetime(df["date"], utc=True)
    return df


def fetch_day(ib: IB, pacer: Pacer, contract: Stock, symbol: str,
              d: date, cfg: FetchConfig, log: logging.Logger) -> pd.DataFrame:
    """Fetch one trading day for a symbol; returns a merged DataFrame."""
    trades_frames: list[pd.DataFrame] = []
    bidask_frames: list[pd.DataFrame] = []

    for end_pst in chunk_end_times_pst(d):
        # TRADES
        ident_t = (symbol, "TRADES", end_pst.isoformat())
        pacer.wait_for_slot(ident_t, "TRADES")
        try:
            df_t = request_chunk(ib, contract, end_pst, "TRADES", cfg.use_rth)
        except Exception as exc:
            log.warning("[%s %s] TRADES chunk %s failed: %s", symbol, d, end_pst.time(), exc)
            df_t = pd.DataFrame()
        if not df_t.empty:
            trades_frames.append(df_t)

        # BID_ASK
        ident_b = (symbol, "BID_ASK", end_pst.isoformat())
        pacer.wait_for_slot(ident_b, "BID_ASK")
        try:
            df_b = request_chunk(ib, contract, end_pst, "BID_ASK", cfg.use_rth)
        except Exception as exc:
            log.warning("[%s %s] BID_ASK chunk %s failed: %s", symbol, d, end_pst.time(), exc)
            df_b = pd.DataFrame()
        if not df_b.empty:
            bidask_frames.append(df_b)

    if not trades_frames:
        log.warning("[%s %s] no TRADES data returned", symbol, d)
        return pd.DataFrame()

    trades = pd.concat(trades_frames, ignore_index=True).drop_duplicates("date")
    trades = trades.sort_values("date").reset_index(drop=True)

    if bidask_frames:
        ba = pd.concat(bidask_frames, ignore_index=True).drop_duplicates("date")
        ba = ba.sort_values("date").reset_index(drop=True)
    else:
        ba = pd.DataFrame()

    return merge_to_schema(trades, ba, symbol)


def merge_to_schema(trades: pd.DataFrame, bidask: pd.DataFrame, symbol: str) -> pd.DataFrame:
    """Merge TRADES + BID_ASK frames into the 14-column platform schema.

    For BID_ASK bars from IBKR:
        open  -> bid (period open)
        high  -> ask (period high)  [IBKR encoding for BID_ASK]
        low   -> bid_low            [unused]
        close -> ask_low            [unused]
        volume-> avg bid size  (in lots)
        barCount -> avg ask size (in lots)
    We use the simpler convention: bid=open, ask=high, bid_size/ask_size from
    volume/barCount * 100 (lots -> shares), which is the standard ib_insync
    interpretation of BID_ASK 1-sec bars.
    """
    # Truncate to second precision (already 1-sec bars, but ensure tz->UTC->naive ISO seconds)
    t = trades.copy()
    t["timestamp"] = t["date"].dt.tz_convert(PST).dt.tz_localize(None).dt.strftime("%Y-%m-%dT%H:%M:%S")
    t = t.rename(columns={
        "open": "open", "high": "high", "low": "low", "close": "close",
        "volume": "volume", "barCount": "trade_count", "average": "vwap",
    })
    t["last_price"] = t["close"]
    t["symbol"] = symbol
    t["volume"] = (t["volume"].astype(float) * 100).astype("int64")  # lots -> shares

    if not bidask.empty:
        b = bidask.copy()
        b["timestamp"] = b["date"].dt.tz_convert(PST).dt.tz_localize(None).dt.strftime("%Y-%m-%dT%H:%M:%S")
        b = b.rename(columns={"open": "bid", "high": "ask",
                              "volume": "bid_size_lots", "barCount": "ask_size_lots"})
        b["bid_size"] = (b["bid_size_lots"].astype(float) * 100).astype("int64")
        b["ask_size"] = (b["ask_size_lots"].astype(float) * 100).astype("int64")
        b = b[["timestamp", "bid", "ask", "bid_size", "ask_size"]]
        merged = t.merge(b, on="timestamp", how="left")
    else:
        merged = t.copy()
        merged["bid"] = pd.NA
        merged["ask"] = pd.NA
        merged["bid_size"] = pd.NA
        merged["ask_size"] = pd.NA

    merged["spread"] = merged["ask"].astype("float") - merged["bid"].astype("float")
    out = merged[CSV_COLUMNS].copy()
    # Sort & dedupe
    out = out.drop_duplicates("timestamp").sort_values("timestamp").reset_index(drop=True)
    return out


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def write_daily(df: pd.DataFrame, symbol: str, d: date, base: Path, log: logging.Logger,
                min_rows: int) -> Path | None:
    if df.empty:
        log.warning("[%s %s] empty frame, nothing written", symbol, d)
        return None
    if len(df) < min_rows:
        log.warning("[%s %s] only %d rows (< %d); writing anyway as partial",
                    symbol, d, len(df), min_rows)
    daily_dir = base / "daily" / symbol
    daily_dir.mkdir(parents=True, exist_ok=True)
    path = daily_dir / f"{symbol}_{d.isoformat()}.csv"
    df.to_csv(path, index=False)
    log.info("[%s %s] wrote %d rows -> %s", symbol, d, len(df), path)
    update_checksum(path, base)
    append_master(df, symbol, base)
    return path


def append_master(df: pd.DataFrame, symbol: str, base: Path) -> None:
    master_dir = base / "master"
    master_dir.mkdir(parents=True, exist_ok=True)
    master_path = master_dir / f"{symbol}_all.csv"
    if master_path.exists():
        existing = pd.read_csv(master_path)
        combined = pd.concat([existing, df], ignore_index=True)
        combined = combined.drop_duplicates("timestamp").sort_values("timestamp")
        combined.to_csv(master_path, index=False)
    else:
        df.to_csv(master_path, index=False)


def update_checksum(path: Path, base: Path) -> None:
    cs_path = base / "checksums.json"
    data = {}
    if cs_path.exists():
        try:
            data = json.loads(cs_path.read_text())
        except Exception:
            data = {}
    h = hashlib.md5(path.read_bytes()).hexdigest()
    data[str(path.relative_to(base))] = h
    cs_path.write_text(json.dumps(data, indent=2, sort_keys=True))


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def daterange(start: date, end: date) -> Iterable[date]:
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="IBKR historical 1-sec bar requester")
    p.add_argument("--symbols", required=True, help="Comma-separated tickers (AAPL,MSFT)")
    p.add_argument("--start", required=True, type=parse_date, help="YYYY-MM-DD inclusive")
    p.add_argument("--end", type=parse_date, default=None, help="YYYY-MM-DD inclusive (default: --start)")
    p.add_argument("--config", default="config.yaml", help="Path to YAML config")
    p.add_argument("--skip-existing", action="store_true",
                   help="Skip a (symbol, date) if its daily CSV already exists")
    p.add_argument("--log-level", default="INFO")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    log = logging.getLogger("requester")

    script_dir = Path(__file__).resolve().parent
    cfg_path = (script_dir / args.config) if not Path(args.config).is_absolute() else Path(args.config)
    cfg = load_config(cfg_path)
    out_base = (script_dir / cfg.output_dir).resolve() if not cfg.output_dir.is_absolute() else cfg.output_dir
    out_base.mkdir(parents=True, exist_ok=True)
    log.info("Writing output under %s", out_base)

    end = args.end or args.start
    if end < args.start:
        log.error("end < start")
        return 2
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        log.error("no symbols")
        return 2

    pacer = Pacer(base_spacing_sec=cfg.spacing_sec)

    ib = IB()
    log.info("Connecting to TWS/Gateway at %s:%d clientId=%d", cfg.host, cfg.port, cfg.client_id)
    ib.connect(cfg.host, cfg.port, clientId=cfg.client_id, timeout=cfg.connect_timeout_sec)
    log.info("Connected. Server version=%s", ib.client.serverVersion())

    failures: list[tuple[str, date, str]] = []
    try:
        for symbol in symbols:
            contract = make_contract(cfg, symbol)
            ib.qualifyContracts(contract)
            for d in daterange(args.start, end):
                if not is_trading_day(d):
                    log.info("[%s %s] not a trading day, skipping", symbol, d)
                    continue
                daily_path = out_base / "daily" / symbol / f"{symbol}_{d.isoformat()}.csv"
                if args.skip_existing and daily_path.exists():
                    log.info("[%s %s] exists, skipping", symbol, d)
                    continue
                log.info("[%s %s] fetching...", symbol, d)
                try:
                    df = fetch_day(ib, pacer, contract, symbol, d, cfg, log)
                    write_daily(df, symbol, d, out_base, log, cfg.min_valid_rows)
                except Exception as exc:
                    log.exception("[%s %s] fatal error: %s", symbol, d, exc)
                    failures.append((symbol, d, str(exc)))
    finally:
        ib.disconnect()

    if failures:
        log.error("Completed with %d failures:", len(failures))
        for s, d, e in failures:
            log.error("  %s %s : %s", s, d, e)
        return 1
    log.info("All done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
