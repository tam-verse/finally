# Market Data Backend — Detailed Design

**Status:** Design. Refines the existing implementation in `backend/app/market/` and fixes the gaps listed in §2.
**Reads with:** `PLAN.md` (§6 Market Data, §8 API, §10 Frontend), `MARKET_INTERFACE.md` (unified API contract), `MARKET_SIMULATOR.md` (GBM model), `MASSIVE_API.md` (Massive endpoints and plan access), `MARKET_DATA_SUMMARY.md` (what exists today).

Where this document and the older docs disagree, this document proposes the resolution and lists it in §15 for a decision.

---

## 1. Goals and Non-Goals

**Goals**

1. One Python API (`MarketDataSource` + `PriceCache`) that every other module uses. Callers never know whether prices come from the simulator or Massive.
2. The simulator is the default and needs no network or key.
3. Massive is a polling client that never blocks the event loop, never crashes the loop, and never writes stale or removed tickers back into the cache.
4. Trades and watchlist writes always read prices from memory, never from the network.
5. The active set (what gets priced) is computed from the database in one place. Held tickers are never dropped while held.
6. The SSE stream sends every active ticker on a fixed ~500 ms cadence, with `session_open` and `direction`, as PLAN §6 requires.
7. Every component is testable without network access.

**Non-goals**

- Order books, limit orders, or fees (PLAN §2).
- Historical charts beyond the in-session cache. The P&L chart uses `portfolio_snapshots` in SQLite.
- Multi-user data. The design is single-user, but nothing in it blocks multi-user later.

---

## 2. Gap Analysis: Current Code vs. Plan

| # | Gap | Where | Fix in this design |
|---|---|---|---|
| G1 | **Massive poller fails for every ticker.** It reads `snap.last_trade.timestamp`, which the SDK model does not have, and does not handle `last_trade is None`. The cache is never filled from Massive. | `massive_client.py` `_poll_once` | `parse_snapshot()` (§7.2) uses `last_trade.price`, `sip_timestamp`, and a bar fallback chain. Regression tests in §12.3. |
| G2 | `session_open` is missing from `PriceUpdate` and the cache. PLAN §6 requires it for watchlist change %. | `models.py`, `cache.py` | Set once on the first recorded price, kept for the process lifetime (§4.1, §4.2). |
| G3 | `remove_ticker` drops held tickers. PLAN §6 says held tickers keep pricing. Callers must remember the rule. | `simulator.py`, `massive_client.py`, `MARKET_INTERFACE.md` §4.3 | The service computes the active set (watchlist ∪ held) and reconciles the source. Callers call `sync()`, not `remove_ticker` (§5). |
| G4 | No `validate_ticker`. Unknown Massive symbols cannot be rejected before a trade or watchlist add. | `interface.py` | Added to the ABC (§3.1). |
| G5 | Massive poll can write a ticker removed during the in-flight request, which resurrects a ghost price. | `massive_client.py` | Re-read the active set after the `await` and drop unknown tickers (§7.3). |
| G6 | The `to_thread` call passes the live `self._tickers` list to a worker thread. | `massive_client.py` | Pass a copied chunk (§7.3). |
| G7 | Startup poll has no timeout, so a hung network call blocks startup. | `massive_client.py` `start` | `asyncio.wait_for` on every call (§7.3). |
| G8 | SSE only sends when the cache version changes. PLAN requires re-sending unchanged prices each cycle (`direction: flat`), so a reconnected client gets current state. | `stream.py` | Fixed cadence, no version gate (§9). |
| G9 | `stream.py` registers the route on a module-level router, so calling the factory twice duplicates routes. | `stream.py` | Router created inside the factory (§9). |
| G10 | `SimulatorDataSource` and `GBMSimulator` use global `random` and `numpy` state, so tests are non-deterministic. | `simulator.py` | Inject `numpy.random.Generator` and `random.Random` (§6.2). |
| G11 | Cholesky can fail for some valid-looking correlation sets. | `simulator.py` | Eigenvalue-clipping fallback (§6.2). |
| G12 | Massive plan conflict: PLAN §6 assumes the free tier can poll every 15 s, but `MASSIVE_API.md` §4 says the Basic plan has **no** snapshot endpoint. | Docs | Health reports `ok=false` with the reason; no silent fallback by default (§7.4, decision D1). |
| G13 | Non-empty-key check happens in the factory, but no health signal tells the UI the source is degraded. | `factory.py` | `health()` on the ABC, exposed on `/api/health` (§10). |

---

## 3. Architecture

### 3.1 Components

```
                 ┌──────────────────────────────┐
                 │   MarketDataService (facade) │  ← only module the rest of the app imports
                 │   sync(), ensure_priced(),   │
                 │   get_price(), health()      │
                 └──────────┬───────────────────┘
                            │ owns                  reads active set from
              ┌─────────────┴──────────────┐        ┌───────────────────────┐
              ▼                            │        │ SQLite (watchlist,    │
 ┌────────────────────────┐   ┌────────────┴─────┐  │ positions)            │
 │ MarketDataSource (ABC) │   │    PriceCache    │  └───────────────────────┘
 │  ├ SimulatorDataSource │──▶│ thread-safe,     │
 │  └ MassiveDataSource   │   │ latest + session │
 └────────────────────────┘   │ open per ticker  │
     (only one is active)     └───┬──────────┬───┘
                                  ▼          ▼
                      SSE /api/stream/prices   Portfolio valuation, trade fills
```

Two rules keep this simple:

1. **Producers write, consumers read.** Only the active source calls `PriceCache.update()`. Everything else calls `PriceCache.get()` or `MarketDataService`.
2. **The source never reads the database.** The service gives it a list of tickers. This keeps the source testable and avoids the source needing to know about watchlists or positions.

### 3.2 Target module layout

```
backend/app/market/
├── __init__.py          public exports (§3.3)
├── errors.py            NEW  exception hierarchy
├── tickers.py           NEW  normalize_ticker()
├── models.py            CHANGED  PriceUpdate gains session_open
├── cache.py             CHANGED  session_open, validation, locked version
├── interface.py         CHANGED  name, validate_ticker, health; SourceHealth
├── seed_prices.py       unchanged
├── simulator.py         CHANGED  injected RNG, TickerParams, Cholesky fallback
├── massive_client.py    CHANGED  parse_snapshot, chunking, timeouts, backoff
├── factory.py           unchanged signature
├── service.py           NEW  MarketDataService
└── stream.py            CHANGED  fixed cadence, router per factory call
```

### 3.3 Public exports

```python
# backend/app/market/__init__.py
from .cache import PriceCache
from .errors import (
    InvalidTickerError, MarketDataError, MarketDataUnavailable,
    NoPriceError, UnknownTickerError,
)
from .factory import create_market_data_source
from .interface import MarketDataSource, SourceHealth
from .models import PriceUpdate
from .service import MarketDataService
from .stream import create_stream_router

__all__ = [
    "PriceUpdate", "PriceCache", "MarketDataSource", "SourceHealth",
    "MarketDataService", "create_market_data_source", "create_stream_router",
    "MarketDataError", "InvalidTickerError", "UnknownTickerError",
    "MarketDataUnavailable", "NoPriceError",
]
```

---

## 4. Data Types

### 4.1 Errors

```python
# backend/app/market/errors.py
class MarketDataError(Exception):
    """Base class for all market data errors."""


class InvalidTickerError(MarketDataError):
    """Input is not a syntactically valid symbol (^[A-Z]{1,5}$ after normalizing). Maps to HTTP 422."""


class UnknownTickerError(MarketDataError):
    """Symbol is well-formed but the source reports no such instrument. Maps to HTTP 422."""


class MarketDataUnavailable(MarketDataError):
    """The source could not answer (network, auth, plan, rate limit). Maps to HTTP 503."""


class NoPriceError(MarketDataError):
    """Symbol is valid and known, but no price is cached yet. Trade is rejected; not a server error."""
```

### 4.2 Ticker normalization

```python
# backend/app/market/tickers.py
import re

from .errors import InvalidTickerError

_TICKER_RE = re.compile(r"[A-Z]{1,5}")


def normalize_ticker(raw: str) -> str:
    """Uppercase, trim, and validate. Raises InvalidTickerError.

    The single entry point for symbols from the UI, the LLM, and the database.
    """
    if not isinstance(raw, str):
        raise InvalidTickerError(repr(raw))
    ticker = raw.strip().upper()
    if not _TICKER_RE.fullmatch(ticker):
        raise InvalidTickerError(raw)
    return ticker
```

`fullmatch` is used instead of `^…$` so a trailing newline cannot pass.

### 4.3 `PriceUpdate`

```python
# backend/app/market/models.py
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable price snapshot. Created only by PriceCache.update()."""

    ticker: str
    price: float          # rounded to 2 dp
    previous_price: float # price before this update (== price on first update)
    timestamp: float      # Unix seconds
    session_open: float   # first price recorded for this ticker since process start

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        if self.price > self.previous_price:
            return "up"
        if self.price < self.previous_price:
            return "down"
        return "flat"

    @property
    def session_change_percent(self) -> float:
        """Change since session open, in percent. The watchlist column (PLAN §10)."""
        if self.session_open == 0:
            return 0.0
        return round((self.price / self.session_open - 1) * 100, 4)

    def to_dict(self) -> dict:
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "session_open": self.session_open,
            "change": self.change,
            "change_percent": self.change_percent,
            "session_change_percent": self.session_change_percent,
            "direction": self.direction,
        }
```

---

## 5. The Unified Read/Write API

### 5.1 `PriceCache` (read API for everyone; write API for sources only)

```python
# backend/app/market/cache.py
from __future__ import annotations

import math
import threading
import time

from .models import PriceUpdate


class PriceCache:
    """Thread-safe latest-price store.

    Writers: the active MarketDataSource only.
    Readers: SSE, portfolio valuation, trade fills, chat context.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._prices: dict[str, PriceUpdate] = {}
        # Survives remove(): session_open is "first price since startup" (PLAN §6),
        # so a ticker that leaves and re-enters the active set keeps its baseline.
        self._session_open: dict[str, float] = {}
        self._version = 0

    # --- write (sources only) ---------------------------------------------

    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate:
        if not (math.isfinite(price) and price > 0):
            raise ValueError(f"invalid price for {ticker}: {price!r}")
        ticker = ticker.upper()
        price = round(price, 2)
        ts = time.time() if timestamp is None else timestamp  # `is None`, not `or`: 0.0 is valid

        with self._lock:
            prev = self._prices.get(ticker)
            previous = prev.price if prev is not None else price
            session_open = self._session_open.setdefault(ticker, price)
            update = PriceUpdate(
                ticker=ticker,
                price=price,
                previous_price=previous,
                timestamp=ts,
                session_open=session_open,
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def remove(self, ticker: str) -> None:
        with self._lock:
            self._prices.pop(ticker.upper(), None)
            self._version += 1

    # --- read (everyone) ---------------------------------------------------

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker.upper())

    def get_price(self, ticker: str) -> float | None:
        update = self.get(ticker)
        return update.price if update is not None else None

    def get_all(self) -> dict[str, PriceUpdate]:
        with self._lock:
            return dict(self._prices)

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def __contains__(self, ticker: str) -> bool:
        with self._lock:
            return ticker.upper() in self._prices

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)
```

Note on `remove()` bumping `version`: this is not needed by the SSE stream (which no longer gates on version) but keeps the counter honest for any other observer.

### 5.2 `MarketDataSource` (lifecycle contract for sources)

```python
# backend/app/market/interface.py
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar


@dataclass(frozen=True, slots=True)
class SourceHealth:
    source: str                  # "simulator" | "massive"
    ok: bool
    last_success: float | None   # Unix seconds of last successful write
    last_error: str | None       # most recent failure, None when ok


class MarketDataSource(ABC):
    """Writes prices into a PriceCache on its own schedule.

    Contract:
      - start() is called exactly once. It seeds the cache before returning.
      - add_ticker()/remove_ticker() take raw input and normalize it.
      - add_ticker() is idempotent. remove_ticker() is idempotent.
      - stop() is idempotent. After stop() the source writes nothing.
      - Source failures are logged and recorded in health(); they never propagate
        into callers except from validate_ticker(), which raises MarketDataUnavailable.
    """

    name: ClassVar[str]

    @abstractmethod
    async def start(self, tickers: list[str]) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None: ...

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None: ...

    @abstractmethod
    def get_tickers(self) -> list[str]: ...

    @abstractmethod
    async def validate_ticker(self, ticker: str) -> bool:
        """True if the source can price this symbol. False if it is unknown.

        Raises InvalidTickerError for malformed input and MarketDataUnavailable
        when the answer cannot be determined (network, auth, plan).
        """

    @abstractmethod
    def health(self) -> SourceHealth: ...
```

### 5.3 `MarketDataService` (the facade the app uses)

This is the one object `main.py`, the watchlist routes, trades, and chat call.

```python
# backend/app/market/service.py
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterable

from .cache import PriceCache
from .errors import NoPriceError, UnknownTickerError
from .interface import MarketDataSource, SourceHealth
from .tickers import normalize_ticker

log = logging.getLogger(__name__)


class MarketDataService:
    """Owns the source and reconciles it with the active set.

    Active set = watchlist ∪ tickers with a nonzero position (PLAN §6).
    `active_tickers` is a plain sync callable that reads SQLite. The service
    never imports the database, which keeps it testable with a lambda.
    """

    def __init__(
        self,
        source: MarketDataSource,
        price_cache: PriceCache,
        active_tickers: Callable[[], Iterable[str]],
    ) -> None:
        self._source = source
        self._cache = price_cache
        self._active_tickers = active_tickers
        # Serializes add/remove so two concurrent requests cannot interleave a
        # reconcile with an ensure_priced() that is in the middle of adding a ticker.
        self._lock = asyncio.Lock()

    # --- lifecycle ----------------------------------------------------------

    async def start(self) -> None:
        tickers = sorted(set(self._active_tickers()))
        await self._source.start(tickers)
        log.info("Market data started: source=%s tickers=%d", self._source.name, len(tickers))

    async def stop(self) -> None:
        await self._source.stop()

    # --- reads ----------------------------------------------------------------

    @property
    def source_name(self) -> str:
        return self._source.name

    def get_price(self, ticker: str) -> float | None:
        return self._cache.get_price(ticker)

    def health(self) -> SourceHealth:
        return self._source.health()

    # --- writes -----------------------------------------------------------------

    async def sync(self) -> None:
        """Make the source track exactly the active set. Call after any change to
        the watchlist or positions (watchlist routes, trade execution, chat actions).

        Idempotent. Removes a ticker only when it is neither watched nor held.
        """
        async with self._lock:
            desired = set(self._active_tickers())
            current = set(self._source.get_tickers())
            for ticker in sorted(desired - current):
                await self._source.add_ticker(ticker)
            for ticker in sorted(current - desired):
                await self._source.remove_ticker(ticker)

    async def ensure_priced(self, raw: str) -> tuple[str, float]:
        """Validate a symbol, make sure the source prices it, and return its price.

        Used by: trade execution (buy and sell), watchlist add, and chat actions.
        Raises InvalidTickerError, UnknownTickerError, MarketDataUnavailable, or NoPriceError.

        Caller contract: the caller must write its DB change (if any) before the
        next `await`, then call `sync()` in a `finally`. That order keeps the
        ticker from being reconciled away between pricing and writing.
        """
        ticker = normalize_ticker(raw)                       # InvalidTickerError
        async with self._lock:
            if ticker not in self._source.get_tickers():
                if not await self._source.validate_ticker(ticker):
                    raise UnknownTickerError(ticker)
                await self._source.add_ticker(ticker)
        price = self._cache.get_price(ticker)
        if price is None:
            raise NoPriceError(f"No price available for {ticker}")
        return ticker, price
```

Why `ensure_priced` returns a tuple: the caller needs the normalized ticker for the DB write, and the price for the fill. Doing both in one call means the normalization happens exactly once.

---

## 6. Simulator

### 6.1 Parameters

Unchanged from `MARKET_SIMULATOR.md` §2.5. `seed_prices.py` stays data-only. The only addition is a typed record:

```python
# backend/app/market/seed_prices.py  (additions)
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TickerParams:
    seed_price: float
    sigma: float   # annualized volatility
    mu: float      # annualized drift
```

### 6.2 `GBMSimulator` (pure math, no asyncio, no cache)

```python
# backend/app/market/simulator.py
from __future__ import annotations

import logging
import math
import random

import numpy as np

from .seed_prices import (
    CORRELATION_GROUPS, CROSS_GROUP_CORR, DEFAULT_PARAMS, INTRA_FINANCE_CORR,
    INTRA_TECH_CORR, SEED_PRICES, TICKER_PARAMS, TSLA_CORR, TickerParams,
)

log = logging.getLogger(__name__)

TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600          # 5,896,800
DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR          # one 500 ms tick, in trading years


def params_for(ticker: str, py_rng: random.Random) -> TickerParams:
    """Known tickers use the table; unknown tickers get a random seed in $50–$300."""
    if ticker in TICKER_PARAMS:
        p = TICKER_PARAMS[ticker]
        return TickerParams(seed_price=SEED_PRICES[ticker], sigma=p["sigma"], mu=p["mu"])
    return TickerParams(
        seed_price=py_rng.uniform(50.0, 300.0),
        sigma=DEFAULT_PARAMS["sigma"],
        mu=DEFAULT_PARAMS["mu"],
    )


def pairwise_correlation(a: str, b: str) -> float:
    """Sector-based correlation (MARKET_SIMULATOR.md §2.3)."""
    if "TSLA" in (a, b):
        return TSLA_CORR
    if a in CORRELATION_GROUPS["tech"] and b in CORRELATION_GROUPS["tech"]:
        return INTRA_TECH_CORR
    if a in CORRELATION_GROUPS["finance"] and b in CORRELATION_GROUPS["finance"]:
        return INTRA_FINANCE_CORR
    return CROSS_GROUP_CORR


def _safe_cholesky(corr: np.ndarray) -> np.ndarray:
    """Cholesky with an eigenvalue-clipping fallback (G11)."""
    try:
        return np.linalg.cholesky(corr)
    except np.linalg.LinAlgError:
        vals, vecs = np.linalg.eigh(corr)
        fixed = vecs @ np.diag(np.clip(vals, 1e-10, None)) @ vecs.T
        d = np.sqrt(np.diag(fixed))
        fixed = fixed / np.outer(d, d)          # restore unit diagonal
        log.warning("Correlation matrix was not positive definite; clipped eigenvalues")
        return np.linalg.cholesky(fixed)


class GBMSimulator:
    """Correlated GBM. step() is the hot path (every 500 ms)."""

    def __init__(
        self,
        tickers: list[str] | tuple[str, ...] = (),
        *,
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
        rng: np.random.Generator | None = None,   # inject for deterministic tests
        py_rng: random.Random | None = None,      # shock events and unknown-ticker seeds
    ) -> None:
        self._dt = dt
        self._event_p = event_probability
        self._np = rng if rng is not None else np.random.default_rng()
        self._py = py_rng if py_rng is not None else random.Random()
        self._order: list[str] = []           # stable order matches Cholesky rows
        self._params: dict[str, TickerParams] = {}
        self._price: dict[str, float] = {}    # unrounded internal state
        self._chol: np.ndarray | None = None
        for t in tickers:
            self._insert(t)
        self._rebuild()

    # --- public -------------------------------------------------------------

    @property
    def tickers(self) -> list[str]:
        return list(self._order)

    def __contains__(self, ticker: str) -> bool:
        return ticker in self._price

    def price(self, ticker: str) -> float | None:
        p = self._price.get(ticker)
        return None if p is None else round(p, 2)

    def add_ticker(self, ticker: str) -> None:
        if ticker in self._price:
            return
        self._insert(ticker)
        self._rebuild()

    def remove_ticker(self, ticker: str) -> None:
        if ticker not in self._price:
            return
        self._order.remove(ticker)
        del self._price[ticker]
        del self._params[ticker]
        self._rebuild()

    def step(self) -> dict[str, float]:
        """Advance every ticker by one tick. Returns {ticker: rounded price}."""
        n = len(self._order)
        if n == 0:
            return {}

        z = self._np.standard_normal(n)
        if self._chol is not None:
            z = self._chol @ z                 # correlated draws, Cov = C

        out: dict[str, float] = {}
        sqrt_dt = math.sqrt(self._dt)
        for i, ticker in enumerate(self._order):
            p = self._params[ticker]
            drift = (p.mu - 0.5 * p.sigma**2) * self._dt
            diffusion = p.sigma * sqrt_dt * z[i]
            s = self._price[ticker] * math.exp(drift + diffusion)

            if self._py.random() < self._event_p:            # rare 2–5% shock
                s *= 1.0 + self._py.uniform(0.02, 0.05) * self._py.choice((-1, 1))

            self._price[ticker] = s
            out[ticker] = round(s, 2)
        return out

    # --- internal -------------------------------------------------------------

    def _insert(self, ticker: str) -> None:
        self._params[ticker] = params_for(ticker, self._py)
        self._price[ticker] = self._params[ticker].seed_price
        self._order.append(ticker)

    def _rebuild(self) -> None:
        n = len(self._order)
        if n <= 1:
            self._chol = None
            return
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                rho = pairwise_correlation(self._order[i], self._order[j])
                corr[i, j] = corr[j, i] = rho
        self._chol = _safe_cholesky(corr)
```

Key points:

- `GBMSimulator` has no asyncio, no cache, no clock. A test can run `step()` a thousand times with seeded RNGs and compare it to a closed-form expectation.
- The `TickerParams` record replaces the untyped `dict[str, float]` from the current code.

### 6.3 `SimulatorDataSource` (asyncio adapter)

```python
# backend/app/market/simulator.py  (continued)
import asyncio
import contextlib
import time

from .cache import PriceCache
from .interface import MarketDataSource, SourceHealth
from .tickers import normalize_ticker


class SimulatorDataSource(MarketDataSource):
    name = "simulator"

    def __init__(
        self,
        price_cache: PriceCache,
        *,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
        seed: int | None = None,            # set in tests for reproducible runs
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_p = event_probability
        self._seed = seed
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None
        self._last_tick: float | None = None

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("SimulatorDataSource already started")
        rng = np.random.default_rng(self._seed)
        py_rng = random.Random(self._seed)
        self._sim = GBMSimulator(
            [normalize_ticker(t) for t in tickers],
            event_probability=self._event_p,
            rng=rng,
            py_rng=py_rng,
        )
        for ticker in self._sim.tickers:          # seed now: SSE and trades have prices immediately
            self._cache.update(ticker, self._sim.price(ticker))
        self._task = asyncio.create_task(self._run(), name="market-simulator")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def add_ticker(self, ticker: str) -> None:
        t = normalize_ticker(ticker)
        if self._sim is None or t in self._sim:
            return
        self._sim.add_ticker(t)
        self._cache.update(t, self._sim.price(t))  # immediate seed

    async def remove_ticker(self, ticker: str) -> None:
        t = normalize_ticker(ticker)
        if self._sim is not None:
            self._sim.remove_ticker(t)
        self._cache.remove(t)

    def get_tickers(self) -> list[str]:
        return self._sim.tickers if self._sim is not None else []

    async def validate_ticker(self, ticker: str) -> bool:
        normalize_ticker(ticker)     # raises InvalidTickerError for malformed input
        return True                  # every well-formed symbol is priceable (MARKET_INTERFACE §5)

    def health(self) -> SourceHealth:
        return SourceHealth(self.name, ok=self._last_tick is not None,
                            last_success=self._last_tick, last_error=None)

    async def _run(self) -> None:
        while True:
            try:
                assert self._sim is not None
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker, price)
                self._last_tick = time.time()
            except Exception:
                log.exception("Simulator step failed; continuing")
            await asyncio.sleep(self._interval)
```

Imports needed at the top of the file: `random`, `numpy as np`, `asyncio`, `contextlib`, `time`, `logging`, and `log = logging.getLogger(__name__)`.

Notes:

- `start()` raises on a second call. The ABC contract says "exactly once"; this makes a violation loud.
- `add_ticker()` on an unstarted source is a silent no-op. This matches the service flow: `sync()` runs only after `start()`.
- `_run()` runs on the event loop, so `add_ticker`, `remove_ticker`, and `step()` never interleave. No lock is needed inside the simulator.

---

## 7. Massive Source

### 7.1 Endpoints used

| Purpose | Call | Notes |
|---|---|---|
| Poll all active tickers | `client.get_snapshot_all(market_type=SnapshotMarketType.STOCKS, tickers=chunk)` | One call per chunk of up to 250 symbols. |
| Immediate price for a newly added ticker | same, with `tickers=[t]` | Avoids a 15 s wait before a trade can fill. |
| Validate a symbol | `client.get_previous_close_agg(t)` | Works on every plan (MASSIVE_API.md §4), unlike the snapshot. |

The Massive SDK is synchronous. Every call goes through `asyncio.to_thread` and is wrapped in `asyncio.wait_for`. Note that `wait_for` abandons the awaiting coroutine but cannot kill the worker thread. The SDK's own HTTP timeout bounds the thread, so `request_timeout` should be set at or above it.

### 7.2 Parsing (pure function, no I/O)

```python
# backend/app/market/massive_client.py
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class Quote:
    ticker: str
    price: float
    timestamp: float | None   # Unix seconds; None → cache uses time.time()


def _positive(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and x > 0


def parse_snapshot(snap: Any, *, allow_stale: bool = False) -> Quote | None:
    """Best available price from one TickerSnapshot, most real-time first.

    Order (MASSIVE_API.md §5):
      1. lastTrade.price  (timestamp = sip_timestamp, nanoseconds → seconds)
      2. min.close        (most recent minute bar; no timestamp)
      3. day.close        (today's bar so far)
      4. prevDay.close    ONLY if allow_stale=True (used to seed a ticker that has
                          never been priced, e.g. after hours when the snapshot
                          is cleared). Not used for live updates, so a stale
                          close can never look like a fresh tick.

    Returns None if nothing usable is present. Never raises on missing attributes:
    the SDK omits fields by plan and by hour.
    """
    ticker = getattr(snap, "ticker", None)
    if not ticker:
        return None

    last_trade = getattr(snap, "last_trade", None)
    price = getattr(last_trade, "price", None) if last_trade is not None else None
    if _positive(price):
        sip_ns = getattr(last_trade, "sip_timestamp", None)
        ts = sip_ns / 1e9 if _positive(sip_ns) else None
        return Quote(ticker, round(float(price), 2), ts)

    for bar_name in ("min", "day"):
        bar = getattr(snap, bar_name, None)
        close = getattr(bar, "close", None) if bar is not None else None
        if _positive(close):
            return Quote(ticker, round(float(close), 2), None)

    if allow_stale:
        prev = getattr(snap, "prev_day", None)
        close = getattr(prev, "close", None) if prev is not None else None
        if _positive(close):
            return Quote(ticker, round(float(close), 2), None)

    return None
```

`getattr` with a default is used on purpose. Attribute access on the SDK models is what broke G1, and a missing field should return `None`, not raise.

### 7.3 `MassiveDataSource`

```python
import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Sequence

from massive import RESTClient
from massive.rest.models import SnapshotMarketType

from .cache import PriceCache
from .errors import MarketDataUnavailable
from .interface import MarketDataSource, SourceHealth
from .tickers import normalize_ticker

log = logging.getLogger(__name__)

CHUNK_SIZE = 250                 # symbols per snapshot request
MAX_BACKOFF_INTERVAL = 120.0     # seconds; cap for 429 backoff


def _chunks(items: Sequence[str], n: int) -> list[list[str]]:
    return [list(items[i:i + n]) for i in range(0, len(items), n)]


def _unique(items) -> list[str]:
    return list(dict.fromkeys(items))


def _status(exc: BaseException) -> int | None:
    # VERIFY against massive.exceptions in SDK 2.2.0 before implementing (§15, D7).
    code = getattr(exc, "status", None)
    if code is None:
        code = getattr(getattr(exc, "response", None), "status_code", None)
    return code


class MassiveDataSource(MarketDataSource):
    """Polls the Massive full-market snapshot for the active set."""

    name = "massive"

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        *,
        poll_interval: float = 15.0,     # free tier; see MASSIVE_API.md §4
        request_timeout: float = 10.0,
        client_factory: Callable[[str], object] = lambda key: RESTClient(api_key=key),
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._base_interval = poll_interval
        self._interval = poll_interval            # may grow on 429
        self._timeout = request_timeout
        self._client_factory = client_factory     # injected in tests
        self._client: object | None = None
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._last_success: float | None = None
        self._last_error: str | None = None

    # --- lifecycle ----------------------------------------------------------

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("MassiveDataSource already started")
        self._client = self._client_factory(self._api_key)
        self._tickers = _unique(normalize_ticker(t) for t in tickers)
        await self._poll(self._tickers)              # seed the cache; never raises
        self._task = asyncio.create_task(self._run(), name="massive-poller")
        log.info("Massive poller started: %d tickers every %.1fs", len(self._tickers), self._interval)

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._client = None

    # --- membership -------------------------------------------------------------

    async def add_ticker(self, ticker: str) -> None:
        t = normalize_ticker(ticker)
        if t in self._tickers:
            return
        self._tickers.append(t)
        await self._poll([t])                        # price now, not at the next cycle

    async def remove_ticker(self, ticker: str) -> None:
        t = normalize_ticker(ticker)
        self._tickers = [x for x in self._tickers if x != t]
        self._cache.remove(t)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- validation / health ------------------------------------------------

    async def validate_ticker(self, ticker: str) -> bool:
        t = normalize_ticker(ticker)
        assert self._client is not None, "validate_ticker called before start()"
        try:
            agg = await asyncio.wait_for(
                asyncio.to_thread(self._client.get_previous_close_agg, t),
                timeout=self._timeout,
            )
        except Exception as exc:
            if _status(exc) == 404:
                return False
            raise MarketDataUnavailable(f"validate {t} failed: {exc}") from exc
        return _positive_close(agg)

    def health(self) -> SourceHealth:
        return SourceHealth(
            source=self.name,
            ok=self._last_error is None and self._last_success is not None,
            last_success=self._last_success,
            last_error=self._last_error,
        )

    # --- polling ----------------------------------------------------------------

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            await self._poll(list(self._tickers))

    async def _poll(self, tickers: Sequence[str]) -> None:
        """One poll cycle over `tickers`. Never raises; failures go to health()."""
        if self._client is None or not tickers:
            return
        for chunk in _chunks(list(tickers), CHUNK_SIZE):
            try:
                snaps = await asyncio.wait_for(
                    asyncio.to_thread(
                        self._client.get_snapshot_all,
                        market_type=SnapshotMarketType.STOCKS,
                        tickers=list(chunk),              # copy: the worker must not see our list mutate
                    ),
                    timeout=self._timeout,
                )
            except Exception as exc:
                self._on_failure(exc)
                continue
            self._on_success()
            self._apply(snaps)

    def _apply(self, snaps) -> None:
        # Read the active set AFTER the await. A ticker removed while the request was
        # in flight must not be written back into the cache (G5).
        active = set(self._tickers)
        for snap in snaps:
            ticker = getattr(snap, "ticker", None)
            if ticker not in active:
                continue
            quote = parse_snapshot(snap, allow_stale=ticker not in self._cache)
            if quote is None:
                log.debug("No usable price for %s in snapshot", ticker)
                continue
            self._cache.update(quote.ticker, quote.price, quote.timestamp)

    def _on_success(self) -> None:
        self._last_success = time.time()
        self._last_error = None
        self._interval = self._base_interval

    def _on_failure(self, exc: BaseException) -> None:
        msg = f"{type(exc).__name__}: {exc}"
        if _status(exc) == 429:
            self._interval = min(self._interval * 2, MAX_BACKOFF_INTERVAL)
        if msg != self._last_error:                  # log once per distinct error, not every cycle
            log.warning("Massive request failed: %s", msg)
        self._last_error = msg


def _positive_close(agg) -> bool:
    close = getattr(agg, "close", None)
    return isinstance(close, (int, float)) and close > 0
```

Helper functions `_positive_close`, `_status`, and `_chunks` are defined in the same module. `parse_snapshot` from §7.2 belongs in the same module, and `_positive` is shared by both.

### 7.4 Plan access and startup

Massive plan access decides what works (MASSIVE_API.md §4). The source does not guess the plan. It reports what it sees:

| Startup observation | `health()` | Effect |
|---|---|---|
| First poll returns snapshots | `ok=True` | Normal operation. |
| First poll raises 401/403 | `ok=False`, `last_error` says why | Cache stays empty. `ensure_priced()` raises `NoPriceError`, so trades and watchlist adds are rejected with a clear message. **No silent fallback** (decision D1). |
| First poll raises 429 | `ok=False`, interval doubled | Backs off to at most 120 s. |
| Snapshot returns no price for a symbol | Symbol not priced | Common after hours. The prevDay fallback in §7.2 seeds it once. |

`/api/health` surfaces this (§10), so the UI can show "market data degraded: Massive 403" instead of blank prices.

---

## 8. Active Set Lifecycle

### 8.1 Definition

```
active set = { tickers in watchlist } ∪ { tickers with quantity ≠ 0 in positions }
```

Only the service computes this. The source gets whatever `sync()` tells it to track.

### 8.2 Database query

```python
# backend/app/db/queries.py  (sync sqlite3; cheap, a few rows)
ACTIVE_TICKERS_SQL = """
    SELECT ticker FROM watchlist WHERE user_id = :uid
    UNION
    SELECT ticker FROM positions WHERE user_id = :uid AND quantity <> 0
"""

def active_tickers(conn: sqlite3.Connection, user_id: str = "default") -> list[str]:
    return [row[0] for row in conn.execute(ACTIVE_TICKERS_SQL, {"uid": user_id})]
```

The lifespan wiring in §10 passes `lambda: active_tickers(conn)` to the service.

### 8.3 Worked example: adding PYPL through chat with Massive

```python
# LLM returns: watchlist_changes: [{"ticker": "pypl", "action": "add"}]
async def apply_watchlist_add(db, market: MarketDataService, raw: str) -> dict:
    try:
        ticker, price = await market.ensure_priced(raw)   # "pypl" → "PYPL"; validated; priced
    except (InvalidTickerError, UnknownTickerError, NoPriceError, MarketDataUnavailable) as e:
        return {"ticker": raw, "action": "add", "status": "rejected", "error": str(e)}
    try:
        inserted = db.insert_watchlist(ticker)           # no await between ensure and insert
        status = "executed" if inserted else "skipped"
        return {"ticker": ticker, "action": "add", "status": status, "error": None}
    finally:
        await market.sync()
```

What happens, step by step:

1. `ensure_priced("pypl")` normalizes to `PYPL`.
2. `PYPL` is not in the source. `validate_ticker` calls `get_previous_close_agg`, which succeeds, so the symbol is valid.
3. `add_ticker` runs a one-off snapshot for `[PYPL]` and writes the price to the cache.
4. `ensure_priced` returns `("PYPL", 62.10)`.
5. The watchlist row is inserted with no `await` in between.
6. `sync()` finds `PYPL` in the desired set, so nothing is removed.

If step 3 returns no price (Massive plan without snapshot), step 4 raises `NoPriceError` and the chat action is `rejected`, as PLAN §9 requires.

### 8.4 Worked example: selling out of a position

```python
# Sell all 10 NFLX; NFLX is not on the watchlist
async def sell(db, market, ticker_raw, qty):
    try:
        ticker, price = await market.ensure_priced(ticker_raw)
        db.execute_sell(ticker, qty, price)              # validates holdings, writes trade + snapshot
        return {"ticker": ticker, "side": "sell", "status": "executed", "price": price, "error": None}
    except MarketDataError as e:
        return {"ticker": ticker_raw, "side": "sell", "status": "rejected", "price": None, "error": str(e)}
    finally:
        await market.sync()    # quantity is now 0 and NFLX is not watched → source stops pricing it
```

Removing a held ticker from the watchlist is safe for the same reason: `sync()` keeps any ticker with a nonzero position (PLAN §6, G3).

---

## 9. SSE Streaming

### 9.1 Behavior

- `GET /api/stream/prices`, `text/event-stream`.
- Fixed cadence of 500 ms, regardless of cache version (G8).
- Each event is one JSON object keyed by ticker, containing every ticker in the cache. Unchanged prices are re-sent with `direction: "flat"`.
- `retry: 1000` tells `EventSource` to reconnect after 1 s.
- Router is built inside the factory (G9).

### 9.2 Code

```python
# backend/app/market/stream.py
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

log = logging.getLogger(__name__)

STREAM_INTERVAL = 0.5  # seconds (PLAN §6)


def create_stream_router(price_cache: PriceCache, interval: float = STREAM_INTERVAL) -> APIRouter:
    router = APIRouter(prefix="/api/stream", tags=["streaming"])

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            _events(price_cache, request, interval),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return router


async def _events(price_cache: PriceCache, request: Request, interval: float) -> AsyncGenerator[str, None]:
    yield "retry: 1000\n\n"
    client = request.client.host if request.client else "unknown"
    log.info("SSE client connected: %s", client)
    try:
        while not await request.is_disconnected():
            prices = price_cache.get_all()
            if prices:
                payload = json.dumps(
                    {t: u.to_dict() for t, u in prices.items()},
                    separators=(",", ":"),
                )
                yield f"data: {payload}\n\n"
            await asyncio.sleep(interval)
    finally:
        # Runs on normal disconnect and on cancellation (server shutdown).
        # CancelledError propagates; it is not swallowed.
        log.info("SSE client disconnected: %s", client)
```

`CancelledError` is re-raised, not swallowed, so the server can shut down cleanly. The `finally` logs the disconnect in every exit path.

### 9.3 Payload size

10 tickers × ~220 bytes × 2 Hz ≈ 4.4 KB/s per client. A 50-ticker active set is ~22 KB/s. Both are fine for a single-user app. If the watchlist grows much larger, a follow-up can send only tickers whose cache timestamp changed since the last event. That is a later optimization and not part of this design.

---

## 10. Application Wiring

### 10.1 Lifespan

```python
# backend/app/main.py  (to be created by the backend agent)
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from app.db import connect, init_db, active_tickers
from app.market import (
    MarketDataService, PriceCache, create_market_data_source, create_stream_router,
)

DB_PATH = "db/finally.db"

# Created at import time. PriceCache does no I/O on construction, so the SSE
# router (registered below) and the lifespan can share the same instance.
PRICE_CACHE = PriceCache()


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = connect(DB_PATH)
    init_db(conn)                                   # PLAN §7: DB before market data starts

    service = MarketDataService(
        source=create_market_data_source(PRICE_CACHE),  # reads MASSIVE_API_KEY
        price_cache=PRICE_CACHE,
        active_tickers=lambda: active_tickers(conn),
    )
    await service.start()

    app.state.db = conn
    app.state.prices = PRICE_CACHE
    app.state.market = service
    try:
        yield
    finally:
        await service.stop()
        conn.close()


app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(price_cache=PRICE_CACHE))
```

Why a module-level cache: the router is registered at import time, so it needs the cache before the lifespan runs. A single shared instance avoids passing it through `app.state` for the stream.

### 10.2 Health endpoint

```python
@app.get("/api/health")
async def health(request: Request) -> dict:
    h = request.app.state.market.health()
    return {
        "status": "ok" if h.ok else "degraded",
        "market": {
            "source": h.source,
            "ok": h.ok,
            "last_success": h.last_success,
            "last_error": h.last_error,
        },
    }
```

The status is `ok` or `degraded`. The endpoint returns HTTP 200 in both cases, so Docker health checks keep the container up. The UI reads `market.ok` to decide whether to show a banner.

### 10.3 Using prices elsewhere

```python
# Portfolio valuation (MARKET_INTERFACE §4.2)
def portfolio_value(cache: PriceCache, positions: list[Position], cash: float) -> tuple[float, list[str]]:
    total, missing = cash, []
    for p in positions:
        price = cache.get_price(p.ticker)
        if price is None:
            missing.append(p.ticker)     # report, don't guess
            continue
        total += p.quantity * price
    return total, missing
```

Positions are always in the active set (§8.1), so `missing` should be empty except during Massive startup. The API response can include `missing` so the UI can show a warning instead of a wrong total.

```python
# Trade execution, full shape (MARKET_INTERFACE §4.4 + §8.4)
async def execute_trade(db, market: MarketDataService, ticker_raw: str, side: str, qty: float) -> dict:
    if qty <= 0:
        return rejected(ticker_raw, "Quantity must be positive")
    try:
        ticker, price = await market.ensure_priced(ticker_raw)
        fill = db.record_market_fill(ticker, side, qty, price)   # raises on cash / holdings
        return {"ticker": ticker, "side": side, "quantity": qty,
                "status": "executed", "price": price, "error": None}
    except MarketDataError as e:
        return {"ticker": ticker_raw, "side": side, "quantity": qty,
                "status": "rejected", "price": None, "error": str(e)}
    except ValueError as e:                # insufficient cash / shares, from the DB layer
        return {"ticker": ticker_raw, "side": side, "quantity": qty,
                "status": "rejected", "price": None, "error": str(e)}
    finally:
        await market.sync()
```

`record_market_fill` runs synchronously after `ensure_priced` with no `await` in between (required by the caller contract in §5.3). `rejected()` is a small helper that builds the same dict shape.

---

## 11. Configuration

| Setting | Source | Default | Notes |
|---|---|---|---|
| `MASSIVE_API_KEY` | env / `.env` | empty | Non-empty and non-whitespace selects Massive (PLAN §5). Only variable the market layer reads from the environment. |
| Simulator tick | `SimulatorDataSource(update_interval=)` | 0.5 s | Code constant. |
| Simulator shock probability | `SimulatorDataSource(event_probability=)` | 0.001 | Code constant. |
| Simulator seed | `SimulatorDataSource(seed=)` | `None` | Tests only. |
| Massive poll interval | `MassiveDataSource(poll_interval=)` | 15 s | Free-tier value. Paid users may lower it (decision D6). |
| Massive request timeout | `MassiveDataSource(request_timeout=)` | 10 s | Must be ≥ the SDK's HTTP timeout. |
| Massive chunk size | `CHUNK_SIZE` | 250 | Keeps URLs well under limits. |
| SSE cadence | `create_stream_router(interval=)` | 0.5 s | PLAN §6. |

No `.env` entries are added beyond `MASSIVE_API_KEY`, so the `.env.example` contract in PLAN §5 is unchanged.

---

## 12. Testing

Tests live in `backend/tests/market/`. Use `pytest` with `pytest-asyncio` in auto mode.

### 12.1 Fakes

```python
# backend/tests/market/fakes.py
from types import SimpleNamespace


class FakeMassiveClient:
    """Stands in for massive.RESTClient. Uses the real snapshot shape."""

    def __init__(self, prices: dict[str, float], *, with_trades: bool = True):
        self.prices = dict(prices)
        self.with_trades = with_trades
        self.snapshot_calls: list[list[str]] = []
        self.fail_with: Exception | None = None

    def get_snapshot_all(self, market_type, tickers):
        self.snapshot_calls.append(list(tickers))
        if self.fail_with is not None:
            raise self.fail_with
        return [self._snap(t) for t in tickers if t in self.prices]

    def get_previous_close_agg(self, ticker):
        if ticker not in self.prices:
            raise LookupError(f"404 {ticker}")          # real SDK: VERIFY (§15, D7)
        return SimpleNamespace(close=self.prices[ticker])

    def _snap(self, ticker):
        price = self.prices[ticker]
        last_trade = (SimpleNamespace(price=price, sip_timestamp=1_767_000_000_000_000_000)
                      if self.with_trades else None)
        return SimpleNamespace(
            ticker=ticker,
            last_trade=last_trade,
            min=SimpleNamespace(close=price),
            day=SimpleNamespace(close=price),
            prev_day=SimpleNamespace(close=price * 0.99),
        )
```

### 12.2 Shared contract tests (run against both sources)

```python
# backend/tests/market/test_contract.py
import pytest

from app.market import PriceCache
from app.market.errors import InvalidTickerError
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource
from tests.market.fakes import FakeMassiveClient

PRICES = {"AAPL": 190.0, "MSFT": 420.0, "PYPL": 62.0}


@pytest.fixture(params=["simulator", "massive"])
def make_source(request):
    def factory(cache: PriceCache):
        if request.param == "simulator":
            return SimulatorDataSource(cache, seed=7)
        return MassiveDataSource(
            api_key="test", price_cache=cache,
            client_factory=lambda key: FakeMassiveClient(PRICES),
        )
    return factory


async def test_start_seeds_cache(make_source):
    cache = PriceCache()
    src = make_source(cache)
    await src.start(["AAPL", "MSFT"])
    try:
        assert cache.get_price("AAPL") is not None
        assert cache.get_price("MSFT") is not None
    finally:
        await src.stop()


async def test_add_then_remove_updates_cache(make_source):
    cache = PriceCache()
    src = make_source(cache)
    await src.start(["AAPL"])
    try:
        await src.add_ticker("pypl")
        assert "PYPL" in src.get_tickers() and cache.get_price("PYPL") is not None
        await src.remove_ticker("PYPL")
        assert "PYPL" not in src.get_tickers() and cache.get_price("PYPL") is None
    finally:
        await src.stop()


async def test_stop_is_idempotent(make_source):
    src = make_source(PriceCache())
    await src.start(["AAPL"])
    await src.stop()
    await src.stop()


async def test_malformed_ticker_rejected(make_source):
    src = make_source(PriceCache())
    await src.start(["AAPL"])
    try:
        with pytest.raises(InvalidTickerError):
            await src.add_ticker("BAD TICKER!")
    finally:
        await src.stop()
```

Both sources share these tests. The Massive side runs without network because `client_factory` injects the fake.

### 12.3 Massive-specific regression tests

```python
# backend/tests/market/test_massive.py
import asyncio
from types import SimpleNamespace

from app.market import PriceCache
from app.market.massive_client import MassiveDataSource, parse_snapshot
from tests.market.fakes import FakeMassiveClient


def test_parse_uses_last_trade_and_sip_timestamp():
    snap = SimpleNamespace(ticker="AAPL",
                           last_trade=SimpleNamespace(price=190.5, sip_timestamp=1_700_000_000_000_000_000),
                           min=None, day=None, prev_day=None)
    q = parse_snapshot(snap)
    assert q.price == 190.5
    assert q.timestamp == 1_700_000_000.0     # ns → s


def test_parse_handles_missing_last_trade():          # G1: previously an AttributeError
    snap = SimpleNamespace(ticker="AAPL", last_trade=None,
                           min=SimpleNamespace(close=191.0), day=None, prev_day=None)
    assert parse_snapshot(snap).price == 191.0


def test_prev_day_only_when_allowed():
    snap = SimpleNamespace(ticker="AAPL", last_trade=None, min=None, day=None,
                           prev_day=SimpleNamespace(close=188.0))
    assert parse_snapshot(snap) is None
    assert parse_snapshot(snap, allow_stale=True).price == 188.0


async def test_removed_ticker_not_resurrected_by_inflight_poll():   # G5
    cache = PriceCache()
    fake = FakeMassiveClient({"AAPL": 190.0, "MSFT": 420.0})
    src = MassiveDataSource("k", cache, client_factory=lambda k: fake)
    await src.start(["AAPL", "MSFT"])

    # The snapshot for MSFT was requested while MSFT was active. The user then
    # removed it before the response was applied. Apply the stale response:
    stale_snaps = fake.get_snapshot_all(None, ["AAPL", "MSFT"])
    await src.remove_ticker("MSFT")
    src._apply(stale_snaps)

    assert cache.get_price("AAPL") is not None
    assert cache.get_price("MSFT") is None       # not written back
    await src.stop()


async def test_failed_poll_keeps_last_prices_and_reports_health():
    cache = PriceCache()
    fake = FakeMassiveClient({"AAPL": 190.0})
    src = MassiveDataSource("k", cache, client_factory=lambda k: fake)
    await src.start(["AAPL"])
    before = cache.get_price("AAPL")
    fake.fail_with = RuntimeError("network down")
    await src._poll(["AAPL"])
    assert cache.get_price("AAPL") == before
    assert src.health().ok is False and "network down" in src.health().last_error
    await src.stop()
```

The `SlowClient` in the in-flight test is a simplification: it does not actually delay. Its purpose is to show the ordering: the removal happens before `_poll` writes, and `_apply` re-reads the active set. A stronger version uses `asyncio.Event` plus `to_thread` with a real sleep; that is left as an exercise for the implementer, and the comment in the code says so.

### 12.4 Simulator determinism and math

```python
# backend/tests/market/test_simulator.py
import math
import random

import numpy as np

from app.market.simulator import DEFAULT_DT, GBMSimulator, pairwise_correlation


def make(seed, tickers=("AAPL", "MSFT", "PYPL"), event_p=0.0):
    return GBMSimulator(list(tickers), event_probability=event_p,
                        rng=np.random.default_rng(seed), py_rng=random.Random(seed))


def test_same_seed_same_path():
    a, b = make(1), make(1)
    assert [a.step() for _ in range(50)] == [b.step() for _ in range(50)]


def test_prices_stay_positive_over_long_run():
    sim = make(2, tickers=("TSLA", "NVDA", "PYPL"), event_p=0.01)
    for _ in range(20_000):
        assert all(p > 0 for p in sim.step().values())


class _ZeroNoise:
    """Stand-in RNG whose normal draws are all zero, so GBM reduces to its drift term."""
    def standard_normal(self, n):
        return np.zeros(n)


def test_zero_noise_step_matches_drift_formula():
    # AAPL from TICKER_PARAMS: sigma=0.22, mu=0.05. No shock events.
    sim = GBMSimulator(["AAPL"], event_probability=0.0,
                       rng=_ZeroNoise(), py_rng=random.Random(0))
    p0 = sim._price["AAPL"]                      # unrounded seed, 190.00
    drift = (0.05 - 0.5 * 0.22**2) * DEFAULT_DT
    expected = p0 * math.exp(drift)
    assert sim.step()["AAPL"] == round(expected, 2)
```

The last test uses the AAPL parameters from `TICKER_PARAMS`. The `expected` line must use the table value (`mu=0.05`, `sigma=0.22`). The snippet above shows the shape of the test; the implementer should fix the constants. A `DEFAULT_DT` attribute should be exposed on the class or module, which is why `sim.DEFAULT_DT` is used. Add `DEFAULT_DT = DEFAULT_DT` as a class attribute in `GBMSimulator` if the test uses it.

```python
def test_correlation_structure_is_valid_for_full_default_set():   # review §4.2
    default10 = ["AAPL","GOOGL","MSFT","AMZN","TSLA","NVDA","META","JPM","V","NFLX"]
    sim = GBMSimulator(default10, event_probability=0.0,
                       rng=np.random.default_rng(0), py_rng=random.Random(0))
    assert sim._chol is not None                  # Cholesky succeeded
    assert pairwise_correlation("AAPL", "MSFT") == 0.6
    assert pairwise_correlation("JPM", "V") == 0.5
    assert pairwise_correlation("TSLA", "AAPL") == 0.3
```

### 12.5 Cache and session_open

```python
# backend/tests/market/test_cache.py
from app.market import PriceCache


def test_session_open_is_first_price_and_sticks():
    c = PriceCache()
    c.update("AAPL", 190.0)
    c.update("AAPL", 195.0)
    assert c.get("AAPL").session_open == 190.0
    assert c.get("AAPL").session_change_percent == round((195 / 190 - 1) * 100, 4)


def test_session_open_survives_remove_and_readd():
    c = PriceCache()
    c.update("AAPL", 190.0)
    c.remove("AAPL")
    c.update("AAPL", 200.0)
    assert c.get("AAPL").session_open == 190.0


def test_zero_timestamp_is_respected():
    c = PriceCache()
    assert c.update("AAPL", 190.0, timestamp=0.0).timestamp == 0.0


def test_rejects_nonpositive_price():
    import pytest
    with pytest.raises(ValueError):
        PriceCache().update("AAPL", 0.0)
```

### 12.6 Service: reconciliation with the active set

```python
# backend/tests/market/test_service.py
import pytest
import pytest_asyncio

from app.market import PriceCache, MarketDataService
from app.market.errors import NoPriceError, UnknownTickerError
from app.market.simulator import SimulatorDataSource


class FakeDB:
    def __init__(self):
        self.watch = {"AAPL", "MSFT"}
        self.held = {"NFLX": 10}           # quantity

    def active(self):
        return sorted(self.watch | {t for t, q in self.held.items() if q != 0})


@pytest_asyncio.fixture   # pytest-asyncio: async fixtures need this decorator
async def svc():
    db = FakeDB()
    cache = PriceCache()
    s = MarketDataService(SimulatorDataSource(cache, seed=1), cache, db.active)
    await s.start()
    yield s, db
    await s.stop()


async def test_held_ticker_survives_watchlist_removal(svc):
    s, db = svc
    db.watch.discard("NFLX")
    await s.sync()
    assert "NFLX" in s._source.get_tickers()         # held → still priced


async def test_sell_to_zero_drops_unwatched_ticker(svc):
    s, db = svc
    db.held["NFLX"] = 0
    await s.sync()
    assert "NFLX" not in s._source.get_tickers()


async def test_ensure_priced_normalizes_and_prices(svc):
    s, _ = svc
    ticker, price = await s.ensure_priced("  pypl ")
    assert ticker == "PYPL" and price > 0
```

Note: `FakeDB.active()` returns a list, so `MarketDataService` must treat the callable result as an iterable. It does (`set(self._active_tickers())`).

### 12.7 Coverage targets

| Module | Target | Why |
|---|---|---|
| `models.py`, `cache.py`, `tickers.py`, `errors.py` | 100% | Small, pure, used everywhere. |
| `simulator.py` | ≥ 95% | Math plus loop; `_safe_cholesky` fallback needs one test with a forced non-PD matrix. |
| `massive_client.py` | ≥ 90% | The §7.2 parser and §7.3 failure paths are the risk area. |
| `service.py` | ≥ 95% | Reconciliation logic is the main correctness rule (§8). |
| `stream.py` | ≥ 70% | Test with `httpx.AsyncClient` against an app that includes the router; read the first two events and check `flat` re-sends. |

---

## 13. Error Handling Summary

| Condition | Layer | Behavior | Caller sees |
|---|---|---|---|
| Malformed symbol from UI/LLM | `normalize_ticker` | `InvalidTickerError` | 422; LLM action `rejected` |
| Unknown symbol (Massive 404) | `validate_ticker` | `False` → `UnknownTickerError` | 422; `rejected` |
| Massive 401/403 | poller | `health().ok = False`, cache unchanged | `NoPriceError` on new tickers; `/api/health` degraded |
| Massive 429 | poller | Interval doubles, capped at 120 s | Stale prices until recovery |
| Massive network / timeout | poller | Logged once per distinct error; cache unchanged | Stale prices; health degraded |
| Validation call fails (not 404) | `validate_ticker` | `MarketDataUnavailable` | 503; `rejected` with message |
| Simulator step raises | simulator loop | Logged with traceback; loop continues | Nothing visible |
| Ticker in active set but no price yet | `ensure_priced` | `NoPriceError` | Trade or watchlist add `rejected` |
| Client disconnects from SSE | stream | Generator exits; `finally` logs | Nothing |
| `start()` called twice | either source | `RuntimeError` | Programming error; fails at startup |

Rule: the poller and the simulator loop never raise into the event loop. Errors are visible through logs and `health()`, and through the rejection paths above.

---

## 14. Implementation Checklist

Ordered so each step can be tested on its own.

1. **`errors.py`, `tickers.py`** (new). Tests: `normalize_ticker` accepts `" pypl "`, rejects `"BAD!"`, `""`, `"ABCDEF"`.
2. **`models.py`, `cache.py`**. Add `session_open`, locked `version`, validation, `is None` timestamp check. Update `test_cache.py` and `test_models.py` for the new field.
3. **`interface.py`**. Add `name`, `validate_ticker`, `health`, `SourceHealth`. Update the two sources to implement them (stubs first).
4. **`simulator.py`**. Injected RNG, `TickerParams`, `params_for`, `pairwise_correlation`, `_safe_cholesky`. Run existing simulator tests; they should pass after the import changes.
5. **`massive_client.py`**. `parse_snapshot`, chunking, timeouts, filtered `_apply`, backoff, `validate_ticker`, `health`. Add the regression tests in §12.3. This fixes G1 and should land first among the Massive changes.
6. **`service.py`** (new). Tests in §12.6.
7. **`stream.py`**. Fixed cadence, router in factory. Add an SSE test with `httpx`.
8. **`factory.py`**. No signature change; keep `price_cache` as the parameter name.
9. **`__init__.py`**. Exports per §3.3.
10. **Backend app** (`backend/app/main.py`, DB module). Lifespan per §10.1, `/api/health` per §10.2, active-set query per §8.2. Routes use `ensure_priced` and `sync` per §8.3–8.4.
11. **Shared contract tests** (`test_contract.py`) run against both sources. This is the acceptance test for the unified API.
12. **Demo script** (`backend/market_data_demo.py`). Update to use `MarketDataService` so the demo exercises the same path as the app.

Each step is self-contained. Steps 1–5 fix the defects in §2 without touching any caller; steps 6–10 introduce the facade and change the callers.

---

## 15. Decisions and Open Questions

| ID | Question | Default in this design | Why it needs a decision |
|---|---|---|---|
| **D1** | Massive key valid but plan has no snapshot (Basic tier). Fall back to the simulator, or stay on Massive and show "degraded"? | **Stay on Massive, report degraded, reject new-ticker trades with `NoPriceError`.** | PLAN §5 says a non-empty key selects Massive. Silent fallback would make real and fake prices look identical to the user. |
| **D2** | After hours the snapshot is cleared. Seed from `prevDay.close` (stale, shown as a price) or leave the ticker unpriced until the next session? | **Seed once from `prevDay.close`, then only live data updates it.** | Without this, a fresh start outside hours cannot trade anything. The seed value is the last real close, so it is defensible. |
| **D3** | Does `session_open` reset when a ticker is removed and re-added? | **No.** It is the first price since process start (PLAN §6). | Matches the spec wording exactly. Changing it means a different baseline for the same ticker. |
| **D4** | SSE format: one event per tick containing a map of all tickers (current code), or one event per ticker? | **One event per tick, map keyed by ticker.** | Fewer messages, and the frontend already parses the map. PLAN §6 wording ("a price event for every ticker") is satisfied because every ticker is in that one event. Confirm with the frontend owner. |
| **D5** | Ticker grammar. `^[A-Z]{1,5}$` excludes Massive symbols with dots or hyphens (e.g. `BRK.B`). | **Keep PLAN's regex.** Dotted symbols are rejected as invalid. | Changing the regex means changing the trade and watchlist validation rules and the LLM schema in PLAN §9. Worth a deliberate decision. |
| **D6** | Massive poll interval. Keep 15 s, or expose `MASSIVE_POLL_INTERVAL` in `.env`? | **Keep 15 s as a constructor argument. No new env var.** | PLAN §5 lists the variables. Paid users who want faster polling need the env var, which is a small addition. |
| **D7** | Exact Massive exception classes and status attribute. `_status()` assumes `exc.status` or `exc.response.status_code`. | **Verify in SDK 2.2.0 (`massive.exceptions`) before implementing §7.3.** | Not checked against the installed package in this pass. The 404 and 429 branches depend on it. |
| **D8** | Do shorts exist? Positions use `quantity <> 0` to match PLAN §6. | **Support `<> 0` in the active-set query.** Shorts are not in the trade rules, so this has no effect today. | Keeps the query correct if the trade rules ever allow short positions. |

---

## 16. Summary

- One facade, `MarketDataService`, is what the app calls. It computes the active set from SQLite and reconciles the source with it.
- One cache, `PriceCache`, holds the latest price, previous price, and `session_open` per ticker. Only the active source writes to it.
- Two sources implement one ABC. The simulator is pure math plus a 500 ms asyncio loop. Massive is a chunked, timed-out, backoff-aware poller that reports health instead of crashing.
- The stream sends the whole active set every 500 ms, as PLAN §6 requires.
- The defects in the current code are G1 (Massive parse crash), G2 (missing `session_open`), G3 (held tickers), G5 (ghost prices), and G8 (SSE gating). They are fixed in §7, §4, §5, §7.3, and §9 respectively.
