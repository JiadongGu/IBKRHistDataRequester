# IBKR Historical Data Requester

Fetches 1-second OHLCV + best-bid/ask bars from Interactive Brokers for one or
more US-equity tickers across a date range, paced to respect IBKR's historical
pacing rules, and writes CSVs in the platform's 14-column schema.

## Output schema

CSV columns (in order):

```
timestamp, symbol, open, high, low, close, volume, trade_count,
last_price, bid, ask, bid_size, ask_size, spread
```

`timestamp` is **second-truncated PST** (`YYYY-MM-DDTHH:MM:SS`, no offset),
matching the platform spec. Files are written under the project directory:

```
stock_data/
├── daily/{SYMBOL}/{SYMBOL}_{YYYY-MM-DD}.csv
├── master/{SYMBOL}_all.csv
└── checksums.json
```

`backup/` and `json/` directories from the platform spec are produced by
downstream tooling; this requester only writes `daily/`, `master/`, and
`checksums.json`.

## IBKR pacing rules respected

| Rule | Source |
|------|--------|
| 1-sec bars: ≤ 1800 s (30 min) per request | TWS API limits |
| ≤ 60 historical requests per rolling 10 min (BID_ASK counts twice) | TWS API limits |
| No identical request within 15 s | TWS API limits |
| ≤ 6 requests per 2 s for same contract+exchange+tick-type | TWS API limits |
| ≤ 50 simultaneous open requests | TWS API limits |

A trading day (06:30–13:00 PST = 23,400 s) is split into **13 × 30-min** chunks.
For each chunk we request `TRADES` and `BID_ASK`, so a full day costs
`13 × (1 + 2) = 39` weighted requests — well under the 60 / 10-min cap.
The default `request_spacing_sec: 11` keeps everything paced and leaves room
for throttling without hitting the identical-request guard.

## Cold-start (zero to first CSV)

These steps assume nothing is installed. Run on the same machine as TWS / IB
Gateway (or a host that can reach it on the network).

### 1. Install Python ≥ 3.10

```bash
python3 --version    # confirm >= 3.10
```

### 2. Install TWS or IB Gateway, log in, and enable the API

1. Download **Trader Workstation (TWS)** or **IB Gateway** from
   `interactivebrokers.com` and log in (paper account is fine for testing).
2. In TWS: **File → Global Configuration → API → Settings**
   (Gateway: **Configure → Settings → API → Settings**) and set:
   - ✅ **Enable ActiveX and Socket Clients**
   - ✅ **Read-Only API** (recommended for data-only work)
   - ❌ **Download open orders on connection** (optional)
   - **Socket port**: `7497` (TWS paper) / `7496` (TWS live)
     / `4002` (Gateway paper) / `4001` (Gateway live)
   - **Master API client ID**: leave blank
   - **Trusted IPs**: add `127.0.0.1` (and any remote host you'll connect from)
3. Subscribe to the relevant **US equities market data** packages
   (`NYSE/AMEX`, `NASDAQ`) in **Account Management → Market Data Subscriptions**.
   Without subscriptions, BID_ASK bars will return empty.

Leave TWS / Gateway running while the requester is fetching.

### 3. Clone & set up the project

```bash
git clone <this-repo-url> IBKRHistDataRequester
cd IBKRHistDataRequester

python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate

pip install -r requirements.txt
cp config.example.yaml config.yaml
```

Edit `config.yaml`:

- Set `ibkr.port` to match TWS/Gateway (paper vs live).
- `ibkr.client_id` can be any unused integer 1–999.
- `contract.primary_exchange` is a tie-breaker SMART routing hint; default
  `NASDAQ` works for AAPL/MSFT/GOOG. Use `NYSE` for tickers like JPM/BAC.

### 4. Sanity check the connection

```bash
python -c "from ib_insync import IB; ib=IB(); ib.connect('127.0.0.1',7497,clientId=99); print('ok',ib.client.serverVersion()); ib.disconnect()"
```

If this fails, fix TWS API settings before continuing.

### 5. Fetch data

Single day, single symbol:

```bash
python ibkr_data_requester.py --symbols AAPL --start 2026-05-01
```

Multi-symbol date range, skipping days already on disk:

```bash
python ibkr_data_requester.py \
    --symbols AAPL,MSFT,NVDA \
    --start 2026-04-20 --end 2026-05-01 \
    --skip-existing
```

The CSVs land in `stock_data/daily/{SYMBOL}/` next to the script. The
`master/{SYMBOL}_all.csv` file is appended/deduped after each daily write,
and `checksums.json` is updated with the MD5 of every daily file.

### 6. (Optional) systemd / Task-Scheduler

To pull yesterday's data each morning, schedule:

```bash
DATE=$(TZ=America/Los_Angeles date -d 'yesterday' +%F)
python /path/to/ibkr_data_requester.py \
    --symbols AAPL,MSFT \
    --start "$DATE" --end "$DATE" --skip-existing
```

## CLI reference

```
--symbols SYMS         Comma-separated tickers (required)
--start YYYY-MM-DD     First day, inclusive (required)
--end   YYYY-MM-DD     Last day,  inclusive (default: --start)
--config PATH          Config file (default: config.yaml next to script)
--skip-existing        Skip (symbol, day) if its daily CSV already exists
--log-level LEVEL      DEBUG/INFO/WARNING (default INFO)
```

## Troubleshooting

| Symptom | Likely cause / fix |
|---------|--------------------|
| `connect timeout` | TWS not running, port wrong, or Trusted IP not set |
| `HMDS query returned no data` | Outside subscription window or non-trading day; check `is_trading_day()` and your market-data subscriptions |
| `pacing violation` warnings | Increase `request_spacing_sec` in `config.yaml` (try 13–15) |
| BID/ASK columns all NaN | Missing top-of-book subscription or used `BID_ASK` outside RTH; ensure `use_rth: true` |
| Daily file shorter than 25k–30k rows | Holiday, half-day session, or low-volume seconds dropped by IBKR — partial days are still written above `min_valid_rows` |

## How a day's worth of requests looks

```
13 chunks × (TRADES + BID_ASK)  = 26 calls / day
weight_per_day                  = 13×(1) + 13×(2) = 39 / 60-per-10-min
elapsed (spacing 11s)           = 26 × 11s ≈ 4m 46s per symbol per day
```

This stays comfortably under all four IBKR pacing caps and never triggers
the 15-second identical-request guard because each chunk's `endDateTime`
is unique.
