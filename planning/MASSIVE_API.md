# Massive API — Stock Price Reference

Reference for retrieving real-time and end-of-day (EOD) stock prices for multiple tickers from the Massive API (formerly Polygon.io). This document covers only what FinAlly needs: watchlist prices, portfolio valuation, and trade fills.

Sources: Massive docs at `https://massive.com/docs/rest/...` (fetched and verified during research), and the installed `massive` Python SDK (v2.2.0, pinned in `backend/uv.lock`).

---

## 1. Basics

| Item | Value |
|---|---|
| Base URL | `https://api.massive.com` |
| Auth | `apiKey` query parameter, **or** `Authorization: Bearer <key>` header |
| Key source | Massive dashboard → API keys (`MASSIVE_API_KEY` in `.env`) |
| Response format | JSON (Arrow is available on some endpoints via `Accept: application/vnd.apache.arrow.file`; not used here) |
| Errors | Invalid/missing key → authorization error (HTTP 401/403). Plan limit exceeded → HTTP 429 |

Raw example (no SDK):

```bash
curl "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,NVDA" \
  -H "Authorization: Bearer $MASSIVE_API_KEY"
```

## 2. Python SDK

Install: the project already depends on `massive>=1.0.0` (resolved to 2.2.0). Import path is `massive`, not `polygon`.

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType

client = RESTClient(api_key="...")   # or reads MASSIVE_API_KEY from the environment
```

`RESTClient` is **synchronous**. In async code (FastAPI, our poller) run calls in a thread:

```python
import asyncio
snapshots = await asyncio.to_thread(
    client.get_snapshot_all,
    market_type=SnapshotMarketType.STOCKS,
    tickers=["AAPL", "MSFT"],
)
```

Every method accepts `raw=True` to return the raw `HTTPResponse` instead of a deserialized object.

---

## 3. Endpoints for Prices

### 3.1 Real-time: Full Market Snapshot (multi-ticker) — **primary endpoint**

One request returns the latest data for many tickers. This is what the poller uses.

- **Path:** `GET /v2/snapshot/locale/us/markets/stocks/tickers`
- **Query params:**
  - `tickers` — optional, case-sensitive, comma-separated (`AAPL,TSLA,GOOG`). Empty = every ticker (10,000+). **Always pass the list.**
  - `include_otc` — optional boolean, default `false`.
- **SDK:** `client.get_snapshot_all(market_type, tickers=[...])` → `list[TickerSnapshot]`

Response (per ticker object; `results` key is unwrapped by the SDK):

| JSON field | SDK attribute | Meaning |
|---|---|---|
| `ticker` | `ticker` | Symbol |
| `lastTrade` | `last_trade` | Most recent trade: `p` price, `s` size, `t` SIP timestamp (ns), `x` exchange. **Only present if the plan includes trades.** |
| `lastQuote` | `last_quote` | Latest NBBO. Only if plan includes quotes. |
| `min` | `min` | Most recent minute bar (`o h l c v vw t`, `accumulated_volume`) |
| `day` | `day` | Today's bar so far (`o h l c v vw`) |
| `prevDay` | `prev_day` | Previous session's bar |
| `todaysChange` | `todays_change` | `price − prevDay.c` |
| `todaysChangePerc` | `todays_change_percent` | Percent change vs previous close |
| `updated` | — | Last update time (integer; verify unit against a live response) |

Example:

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType

client = RESTClient()
snaps = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,
    tickers=["AAPL", "MSFT", "NVDA"],
)
for s in snaps:
    price = s.last_trade.price if s.last_trade else None
    print(s.ticker, price, s.todays_change_percent, s.prev_day.close if s.prev_day else None)
```

Single ticker (same fields, one symbol):

```python
snap = client.get_snapshot_ticker(SnapshotMarketType.STOCKS, "AAPL")
```

Raw REST equivalent:

```bash
curl "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers/AAPL" \
  -H "Authorization: Bearer $MASSIVE_API_KEY"
```

### 3.2 Real-time: Last Trade (single ticker)

- **Path:** `GET /v2/last/trade/{stocksTicker}`
- **SDK:** `client.get_last_trade("AAPL")` → `LastTrade` with `price`, `size`, `sip_timestamp` (ns), `exchange`.
- Used when you need only the last trade for one ticker. For many tickers, use the snapshot (one call instead of N).

```python
trade = client.get_last_trade("AAPL")
print(trade.price, trade.sip_timestamp)   # sip_timestamp is nanoseconds
```

### 3.3 End-of-day: Daily Market Summary (all tickers, one date)

- **Path:** `GET /v2/aggs/grouped/locale/us/market/stocks/{date}`
- **Query params:** `adjusted` (default `true`), `include_otc` (default `false`)
- **SDK:** `client.get_grouped_daily_aggs(date="2026-12-24")` → `list[GroupedDailyAgg]`
- Fields: `T` symbol, `o h l c` OHLC, `v` volume, `vw` VWAP, `n` transactions, `t` timestamp (ms).
- Best for: bulk EOD prices for a whole watchlist or the whole market in one call.

```python
rows = client.get_grouped_daily_aggs("2026-12-24")
closes = {r.ticker: r.close for r in rows if r.ticker in {"AAPL", "MSFT"}}
```

### 3.4 End-of-day: Daily Ticker Summary (one ticker, one date)

- **Path:** `GET /v1/open-close/{stocksTicker}/{date}` (`date` = `YYYY-MM-DD`)
- **SDK:** `client.get_daily_open_close_agg("AAPL", "2026-12-24")` → `DailyOpenCloseAgg`
- Fields: `open`, `high`, `low`, `close`, `volume`, `preMarket`, `afterHours`, `status`, `symbol`, `from`, `otc`.

```python
oc = client.get_daily_open_close_agg("AAPL", "2026-12-24")
print(oc.open, oc.close, oc.after_hours)
```

### 3.5 End-of-day: Previous Day Bar (one ticker)

- **Path:** `GET /v2/aggs/ticker/{stocksTicker}/prev`
- **SDK:** `client.get_previous_close_agg("AAPL")` → `PreviousCloseAgg`
- Fields: `ticker`, `open`, `high`, `low`, `close`, `volume`, `vwap`, `timestamp`.
- This is the "previous close" baseline for day-change calculations.

```python
prev = client.get_previous_close_agg("AAPL")
print(prev.close)
```

---

## 4. Plan Access and Data Freshness

Access differs by plan. **This matters for our design** — the free tier cannot serve the real-time snapshot.

| Endpoint | Basic (free) | Starter | Developer | Advanced | Business |
|---|---|---|---|---|---|
| Full Market Snapshot (`lastTrade`, `day`, `prevDay`) | **Not included** | Included, 15-min delayed | Included, 15-min delayed | Included, real-time | Included, real-time |
| `lastTrade` field inside snapshot | — | Not included | Included (15-min) | Included (real-time) | Included (real-time) |
| Single Last Trade | — | Not included | Included (15-min) | Included (real-time) | Included |
| Daily Market Summary (grouped EOD) | Included, end-of-day | Included, 15-min | Included, 15-min | Included, real-time | Included, real-time |
| Daily Ticker Summary / Previous Day Bar | Included, end-of-day | Included | Included | Included | Included |
| History depth (aggs) | 2 years | 5 years | 10 years | All | All |

Notes from the docs:

- **Snapshot cleared daily.** From 2026-12-06, snapshot data is cleared each day before the overnight session opens at 9:00 PM ET and repopulates as exchanges report. Expect empty or stale snapshot fields outside trading hours.
- **Basic (free) plan has no snapshot.** A free-tier key cannot use the snapshot poller as written. Use the EOD endpoints on Basic, or upgrade.
- **Rate limits: not confirmed.** The research did not find a rate-limit page. The project's earlier planning assumed 5 calls/min on the free tier (poll every 15s). Treat that as unverified until checked on the dashboard against a real key.

---

## 5. Recommended Usage in FinAlly

| Need | Endpoint | Why |
|---|---|---|
| Live watchlist + portfolio prices (paid plan) | Full Market Snapshot, `tickers=` active set | One call for all tickers |
| Price fallback when `lastTrade` is missing | `min.c`, then `day.c`, then `prevDay.c` from the same snapshot | Some plans omit `lastTrade` |
| Session baseline / EOD reference | Previous Day Bar or Grouped Daily | Works on the free tier |
| Historical EOD for a date | Daily Ticker Summary or Grouped Daily | Exact date lookup |

Price-selection rule for a snapshot ticker (recommended):

```python
def pick_price(s) -> float | None:
    """Best available price from a TickerSnapshot, most real-time first."""
    if s.last_trade and s.last_trade.price:
        return s.last_trade.price
    if s.min and s.min.close:
        return s.min.close
    if s.day and s.day.close:
        return s.day.close
    if s.prev_day and s.prev_day.close:
        return s.prev_day.close
    return None
```

Timestamps: snapshot trade timestamps are nanoseconds (`sip_timestamp`); aggregate timestamps are milliseconds (`t`). Divide by `1e9` or `1e3` respectively to get Unix seconds.

### Known issue in the current poller

`backend/app/market/massive_client.py` reads `snap.last_trade.timestamp`. The SDK's `LastTrade` has **no `timestamp` attribute** (only `sip_timestamp`, `participant_timestamp`, `trf_timestamp`). The result is an `AttributeError` for every ticker, which is caught and logged as "Skipping snapshot", so the cache is never updated from Massive. Also, on a plan without `lastTrade`, `snap.last_trade` is `None`, so `.price` fails the same way. Fix: use `pick_price()` above, and `sip_timestamp / 1e9` for the timestamp (or the current time if absent). Covered by `backend/tests/market/test_massive.py`, which currently mocks the snapshot shape and so does not catch this.

---

## 6. Error Handling and Retries

| Condition | HTTP | Handling |
|---|---|---|
| Missing / invalid key | 401 / 403 | Log an error, do not crash; the factory should have chosen the simulator if the key is empty |
| Plan does not include endpoint | 403 | Log once with the endpoint name; fall back to the simulator or EOD endpoints |
| Rate limited | 429 | Back off, keep the last cached prices, retry at the next interval |
| Network / 5xx | — | Keep the cache, retry next cycle |

The SDK raises exceptions from `massive.exceptions`; catch `Exception` at the poller boundary so one bad response does not stop the loop (as the current code does).

## 7. Testing

- Unit tests should mock `RESTClient` responses with the **real** JSON shape, including the case where `lastTrade` is absent.
- Quick manual check with a real key (uses 1 call):

```bash
cd backend
uv run python -c "from massive import RESTClient; print(RESTClient().get_previous_close_agg('AAPL'))"
```

## 8. References

- Full Market Snapshot: https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot
- Single Ticker Snapshot: https://massive.com/docs/rest/stocks/snapshots/single-ticker-snapshot
- Daily Market Summary: https://massive.com/docs/rest/stocks/aggregates/daily-market-summary
- Daily Ticker Summary: https://massive.com/docs/rest/stocks/aggregates/daily-ticker-summary
- Previous Day Bar: https://massive.com/docs/rest/stocks/aggregates/previous-day-bar
- Last Trade: https://massive.com/docs/rest/stocks/trades-quotes/last-trade
- REST quickstart: https://massive.com/docs/rest/quickstart
- Python client: https://github.com/massive-com/client-python
