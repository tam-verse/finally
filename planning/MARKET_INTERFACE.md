# Market Data Interface — Unified Python API

This document defines the single Python interface that the rest of FinAlly uses to get stock prices. The caller never knows or cares whether prices come from Massive or from the simulator.

- **`MASSIVE_API_KEY` set and non-empty** → real prices from the Massive API (`MassiveDataSource`)
- **Otherwise** → built-in GBM simulator (`SimulatorDataSource`)

Source-specific details: `MASSIVE_API.md` (Massive endpoints) and `MARKET_SIMULATOR.md` (simulator). Package location: `backend/app/market/`.

---

## 1. Design

### 1.1 Push into a cache, read from the cache

```
   ┌──────────────────────┐        ┌──────────────────────┐
   │ SimulatorDataSource  │        │ MassiveDataSource    │
   │ (GBM, every 500 ms)  │        │ (REST poll, 15 s)    │
   └──────────┬───────────┘        └──────────┬───────────┘
              └──────────── both write ───────┘
                              ▼
                     ┌──────────────────┐
                     │    PriceCache    │   thread-safe, in-memory, single source of truth
                     └────────┬─────────┘
          reads ──────────────┼──────────────────────┐
             ▼                ▼                      ▼
     SSE /api/stream/prices  Portfolio valuation   Trade execution
```

Why this shape:

- **Producers and consumers are decoupled.** The SSE endpoint, portfolio, and trade code never call a data provider. They read the cache, so adding a provider changes nothing downstream.
- **Every read is instant.** Trades fill from the cache with no network call on the request path, which matters because the Massive poll is slow (seconds).
- **Same code for both sources.** The only difference is who writes to the cache.

### 1.2 Two layers

| Layer | Class | Responsibility |
|---|---|---|
| Read API (what callers use) | `PriceCache` | `get`, `get_price`, `get_all`, `version` |
| Lifecycle API (startup/shutdown, watchlist changes) | `MarketDataSource` (ABC) | `start`, `stop`, `add_ticker`, `remove_ticker`, `get_tickers` |

Factory: `create_market_data_source(price_cache) -> MarketDataSource`.

---

## 2. Public Types

All are exported from `app.market`:

```python
from app.market import (
    PriceUpdate,              # immutable price snapshot
    PriceCache,               # thread-safe latest-price store
    MarketDataSource,         # abstract source interface
    create_market_data_source,
    create_stream_router,     # FastAPI SSE router factory
)
```

### 2.1 `PriceUpdate` (frozen dataclass)

| Field | Type | Notes |
|---|---|---|
| `ticker` | `str` | Uppercase symbol |
| `price` | `float` | Latest price, rounded to 2 dp by the cache |
| `previous_price` | `float` | Price before this update (equals `price` on the first update) |
| `timestamp` | `float` | Unix seconds |

Derived properties: `change`, `change_percent`, `direction` (`"up"`, `"down"`, `"flat"`), and `to_dict()` for JSON.

### 2.2 `PriceCache`

```python
cache = PriceCache()

cache.update(ticker, price, timestamp=None) -> PriceUpdate   # called by sources only
cache.get(ticker)        -> PriceUpdate | None
cache.get_price(ticker)  -> float | None                     # convenience
cache.get_all()          -> dict[str, PriceUpdate]           # shallow copy
cache.remove(ticker)
cache.version            -> int                              # bumps on every update
len(cache), "AAPL" in cache
```

Downstream code (portfolio, trades, chat) should treat the cache as read-only. Only the active data source writes to it.

### 2.3 `MarketDataSource` (abstract)

```python
class MarketDataSource(ABC):
    async def start(self, tickers: list[str]) -> None: ...   # call once
    async def stop(self) -> None: ...                        # idempotent
    async def add_ticker(self, ticker: str) -> None: ...     # no-op if present
    async def remove_ticker(self, ticker: str) -> None: ...  # also removes from cache
    def get_tickers(self) -> list[str]: ...
```

Implementations: `SimulatorDataSource` and `MassiveDataSource`. Callers hold the abstract type only.

---

## 3. Factory and Selection

```python
# backend/app/market/factory.py (current behaviour)
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    return SimulatorDataSource(price_cache=price_cache)
```

Rules:

| `MASSIVE_API_KEY` | Source |
|---|---|
| Unset | Simulator |
| `""` or whitespace | Simulator |
| Any non-empty value | Massive |

The factory returns an **unstarted** source. The caller must call `start()`.

`LLM_MOCK` is separate and does not affect market data.

---

## 4. Application Wiring

### 4.1 Startup and shutdown (FastAPI lifespan)

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.market import PriceCache, create_market_data_source, create_stream_router

DEFAULT_WATCHLIST = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA",
                     "NVDA", "META", "JPM", "V", "NFLX"]

@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    tickers = load_active_tickers_from_db()   # watchlist ∪ held positions
    await source.start(tickers)

    app.state.price_cache = cache
    app.state.market = source
    yield
    await source.stop()

app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(price_cache=...))   # see stream.py
```

The database is initialized before `start()` (PLAN.md section 7).

### 4.2 Reading prices (portfolio, trades, chat)

```python
def portfolio_value(cache: PriceCache, positions: list[Position], cash: float) -> float:
    total = cash
    for p in positions:
        price = cache.get_price(p.ticker)
        if price is None:
            continue          # see §6: callers must handle a missing price
        total += p.quantity * price
    return total
```

### 4.3 Watchlist changes

```python
# POST /api/watchlist {ticker}
await market.add_ticker(ticker)      # starts pricing it (validate first: see §5)

# DELETE /api/watchlist/{ticker}
if not portfolio.holds(ticker):      # held tickers stay in the active set
    await market.remove_ticker(ticker)
```

### 4.4 Trade execution

```python
price = cache.get_price(ticker)
if price is None:
    raise TradeError("No price available for TICKER")   # reject; do not fill
```

Market orders fill at the cached price. There is no order book.

---

## 5. Ticker Validation

Before adding a ticker from a user or LLM request:

- Normalize: `ticker.strip().upper()`, must match `^[A-Z]{1,5}$`.
- The source must be able to price it. With the simulator, every valid symbol is priced (unknown symbols get a random seed price in `$50–$300`). With Massive, validation means a successful price fetch; an unknown symbol simply has no snapshot and should be **rejected** (PLAN.md §10).

Recommended: add `async def validate_ticker(self, ticker: str) -> bool` to `MarketDataSource`. Not implemented yet (see §8).

---

## 6. Contract and Guarantees

| Property | Guarantee |
|---|---|
| Ticker keys | Always uppercase |
| `cache.get()` for a ticker not yet priced | `None`. Callers must handle this. |
| Prices | Positive floats, 2 dp |
| Ordering | Each `update` replaces the previous value; `version` increases on every write |
| Source failure | Source logs and keeps the last cached values. It does not raise into callers. |
| Thread safety | `PriceCache` uses a lock, so SSE and the event loop can read concurrently |
| Stop | After `stop()` the source writes nothing more; the cache keeps its last values |

Important: the Massive poller prices only once per poll, so during a poll interval `previous_price == price` and the direction is `flat`. This is expected (see PLAN.md §6).

---

## 7. Lifecycle Summary

```
create_market_data_source(cache)     → unstarted source
await source.start(active_tickers)   → first price cycle runs now; background task begins
  ...
await source.add_ticker("PYPL")      → priced from the next cycle (simulator: immediately)
await source.remove_ticker("NFLX")   → removed from source and cache
await source.stop()                  → background task cancelled
```

---

## 8. Gaps Between This Design and PLAN.md

These are known differences in the current code (`backend/app/market/`). Resolve them before the rest of the backend depends on these behaviours.

1. **Massive poller crashes on every ticker.** `massive_client.py` reads `snap.last_trade.timestamp`, which does not exist on the SDK model. See `MASSIVE_API.md` §5 for the fix (`pick_price()` plus `sip_timestamp`). This is the highest priority.
2. **No `session_open` in `PriceUpdate`.** PLAN.md §6 requires the cache to hold `session_open` (first price recorded after startup) so the watchlist can show change % since session open. The current `PriceUpdate` has no such field. Add `session_open` to the cache entry, set once on first update.
3. **`remove_ticker` ignores held positions.** PLAN.md §6 says a held ticker keeps being priced after it leaves the watchlist. The source should check the portfolio (or receive the active set) rather than dropping it. Callers currently must avoid calling `remove_ticker` for held tickers (§4.3).
4. **No `validate_ticker`.** See §5.
5. **No end-of-day/historical read.** The live cache covers the current session only. For the previous close or historical EOD, use the Massive EOD endpoints (`MASSIVE_API.md` §3.3–3.5). The simulator would need a matching synthetic previous close. Decide before building the P&L chart baseline.
6. **Massive sync client.** The `RESTClient` is synchronous; the poller correctly runs it with `asyncio.to_thread`. Keep it that way.

---

## 9. Testing the Interface

Tests live in `backend/tests/market/`. The interface contract should be tested through both implementations:

- Factory: env var unset → simulator; set → Massive; whitespace → simulator.
- Both sources: `start` seeds the cache; `add_ticker`/`remove_ticker` update the cache; `stop` is idempotent.
- Massive: mocked `RESTClient` returning the real snapshot shape, including `lastTrade` absent.
- Cache: `version` increments; `get` returns `None` for unknown tickers.

Shared contract tests should run against both `SimulatorDataSource` and `MassiveDataSource` (with a mocked client) using the same test cases.
