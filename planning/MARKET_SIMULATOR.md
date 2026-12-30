# Market Simulator — Approach and Code Structure

The simulator generates realistic-looking stock prices with no network access and no API key. It is the default data source (used whenever `MASSIVE_API_KEY` is unset). It must look and feel like a live market: smooth correlated drift, occasional sharp moves, and prices that start from realistic levels.

The public contract is the `MarketDataSource` interface in `MARKET_INTERFACE.md`. This document covers how prices are generated.

Code: `backend/app/market/simulator.py` (math and loop) and `backend/app/market/seed_prices.py` (starting prices and parameters).

---

## 1. Approach at a Glance

| Aspect | Choice |
|---|---|
| Price model | Geometric Brownian Motion (GBM), one process per ticker |
| Cross-ticker behaviour | Correlated shocks via Cholesky decomposition of a sector correlation matrix |
| Drama | Rare random jump events (±2–5%) |
| Tick interval | 0.5 s (`update_interval`) |
| Starting prices | Hand-set realistic seeds for the default 10 tickers |
| Unknown tickers | Random seed in `$50–$300`, default parameters |
| Runtime | In-process asyncio task; no threads, no external dependencies |
| Dependencies | `numpy` only |

---

## 2. The Model

### 2.1 Geometric Brownian Motion

Each ticker's price follows GBM:

```
S(t + Δt) = S(t) · exp( (μ − σ²/2)·Δt  +  σ·√Δt·Z )
```

| Symbol | Meaning |
|---|---|
| `S(t)` | Current price |
| `μ` (mu) | Annualized drift, the expected return (e.g. 0.05 = 5%/year) |
| `σ` (sigma) | Annualized volatility (e.g. 0.25 = 25%/year) |
| `Δt` | Time step as a fraction of a trading year |
| `Z` | Standard normal draw, correlated across tickers (§2.3) |

Why GBM:

- Prices stay positive (exponential), which real prices do.
- Percent moves are roughly normal, which matches real daily returns.
- Two parameters per ticker give each stock a distinct personality.

### 2.2 Time step

The simulator ticks every 0.5 s. `Δt` is that interval as a fraction of a trading year:

```
TRADING_SECONDS_PER_YEAR = 252 days × 6.5 h × 3600 s = 5,896,800
DEFAULT_DT               = 0.5 / 5,896,800 ≈ 8.48e-8
```

Per tick, a ticker moves by a sub-cent-to-few-cents amount. Over minutes these accumulate into visible trends. For a stock with σ = 0.25, one tick moves the price by about `σ·√Δt ≈ 0.0073%`; per second that is about `0.01%`.

Expected annual movement check: a stock with σ = 0.25 over one trading year moves about ±25%, which is the intended scale.

### 2.3 Correlated moves

Stocks in the same sector should move together. The simulator draws one independent normal vector `z` per tick and mixes it through the Cholesky factor `L` of the correlation matrix `C`:

```
C = L · Lᵀ          (Cholesky, computed once per change in the ticker set)
Z = L · z           (z ~ N(0, I), so Cov(Z) = C)
```

Pairwise correlation rules (`GBMSimulator._pairwise_correlation`):

| Pair | ρ | Rationale |
|---|---|---|
| Both in `tech` (AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX) | 0.6 | Tech moves together |
| Both in `finance` (JPM, V) | 0.5 | Banks/payments move together |
| TSLA with anything | 0.3 | TSLA "does its own thing" |
| Any other pair, including unknown tickers | 0.3 | Cross-sector baseline |

The matrix is at most ~50 × 50, so rebuilding it on every add/remove (O(n²)) is cheap.

### 2.4 Random events

Every tick, each ticker independently has a 0.1% chance of a sudden shock:

- Magnitude: uniform in `[2%, 5%]`
- Sign: random (up or down)
- Applied multiplicatively after the GBM step

At 10 tickers and 2 ticks/s, that is about one event every 50 seconds across the watchlist, which gives the demo visible drama without making prices unrealistic.

### 2.5 Per-ticker parameters

From `seed_prices.py`:

| Ticker | Seed price | σ (vol) | μ (drift) | Character |
|---|---|---|---|---|
| AAPL | 190 | 0.22 | 0.05 | Steady large cap |
| GOOGL | 175 | 0.25 | 0.05 | |
| MSFT | 420 | 0.20 | 0.05 | Lowest-vol tech |
| AMZN | 185 | 0.28 | 0.05 | |
| TSLA | 250 | 0.50 | 0.03 | High vol, weaker drift |
| NVDA | 800 | 0.40 | 0.08 | High vol, strong drift |
| META | 500 | 0.30 | 0.05 | |
| JPM | 195 | 0.18 | 0.04 | Low vol bank |
| V | 280 | 0.17 | 0.04 | Low vol payments |
| NFLX | 600 | 0.35 | 0.05 | |

Unknown tickers use `DEFAULT_PARAMS = {sigma: 0.25, mu: 0.05}`.

---

## 3. Code Structure

```
backend/app/market/
├── seed_prices.py      Data only: SEED_PRICES, TICKER_PARAMS, DEFAULT_PARAMS,
│                       CORRELATION_GROUPS, correlation constants
├── simulator.py
│   ├── GBMSimulator          Pure math. No asyncio, no cache. Testable in isolation.
│   └── SimulatorDataSource   MarketDataSource adapter: asyncio loop + PriceCache writes
└── interface.py / cache.py   (shared; see MARKET_INTERFACE.md)
```

The split is deliberate: `GBMSimulator` knows nothing about time or the cache, so it can be unit-tested deterministically; `SimulatorDataSource` owns the loop.

### 3.1 `GBMSimulator` (pure math)

```python
class GBMSimulator:
    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR

    def __init__(self, tickers: list[str], dt: float = DEFAULT_DT,
                 event_probability: float = 0.001): ...

    def step(self) -> dict[str, float]:          # advance all tickers one tick
    def add_ticker(self, ticker: str) -> None:   # rebuilds Cholesky
    def remove_ticker(self, ticker: str) -> None # rebuilds Cholesky
    def get_price(self, ticker: str) -> float | None
    def get_tickers(self) -> list[str]
```

Internal state, per ticker: current price (unrounded float), params dict. Shared: the Cholesky factor (`None` when fewer than two tickers).

`step()` algorithm:

```python
z_indep = np.random.standard_normal(n)          # one draw per ticker
z_corr  = L @ z_indep                           # correlate (identity if n < 2)
for i, ticker in enumerate(tickers):
    drift     = (mu - 0.5 * sigma**2) * dt
    diffusion = sigma * sqrt(dt) * z_corr[i]
    price    *= exp(drift + diffusion)
    if random() < event_probability:            # rare jump
        price *= 1 + uniform(0.02, 0.05) * choice([-1, 1])
    result[ticker] = round(price, 2)            # rounding only in the output
return result
```

Design notes:

- Internal prices stay unrounded so tiny moves accumulate without rounding drift. Only the returned values are rounded to cents.
- `step()` is the hot path (every 0.5 s); it does one matrix-vector multiply and one loop over tickers.

### 3.2 `SimulatorDataSource` (async adapter)

```python
class SimulatorDataSource(MarketDataSource):
    def __init__(self, price_cache, update_interval=0.5, event_probability=0.001): ...
    async def start(self, tickers):   # create GBMSimulator, seed cache, start loop task
    async def stop(self):             # cancel loop task (idempotent)
    async def add_ticker(self, t):    # sim.add_ticker + immediate cache seed
    async def remove_ticker(self, t): # sim.remove_ticker + cache.remove
    def get_tickers(self) -> list[str]
    async def _run_loop(self):        # while True: step → cache.update each → sleep(0.5)
```

Behaviours worth knowing:

- **Immediate seeding.** `start()` and `add_ticker()` write the starting price to the cache straight away, so the UI and trades have a price without waiting for the first tick.
- **Errors do not stop the loop.** `_run_loop` catches and logs exceptions from `step()`, then keeps going.
- **Cancellation.** `stop()` cancels the task and awaits it, swallowing `CancelledError`.

### 3.3 Timing diagram

```
t=0.0s  start(): GBMSimulator built, cache seeded with SEED_PRICES
t=0.5s  loop: step() → 10 prices → cache.update ×10 → cache.version++
t=1.0s  loop: step() → ...
        SSE reader (every 0.5 s) sees version change → sends all prices
```

The SSE layer polls the cache version; the simulator does not push to clients directly.

---

## 4. Configuration

| Setting | Default | Where | Change when |
|---|---|---|---|
| Tick interval | 0.5 s | `SimulatorDataSource(update_interval=)` | Faster demos or lower CPU |
| Event probability | 0.001 per tick per ticker | `event_probability=` | More or less drama |
| Per-ticker σ, μ | table §2.5 | `seed_prices.py` | Adding tickers, tuning personality |
| Seed prices | table §2.5 | `seed_prices.py` | Prices drift too far from real-world levels |
| Correlations | 0.6 / 0.5 / 0.3 | `seed_prices.py` constants | Changing sector behaviour |

No environment variable controls the simulator. It is selected only by the absence of `MASSIVE_API_KEY`.

---

## 5. Extending: Adding a Ticker

Any valid symbol works without code changes:

1. `add_ticker("PYPL")` → not in `SEED_PRICES`, so the seed is `uniform(50, 300)`.
2. Params fall back to `DEFAULT_PARAMS`.
3. Correlation falls back to `CROSS_GROUP_CORR` (0.3) against every other ticker.
4. The Cholesky factor is rebuilt.

To give a new ticker realistic behaviour, add it to `SEED_PRICES`, `TICKER_PARAMS`, and (if it belongs to a sector) `CORRELATION_GROUPS` in `seed_prices.py`.

---

## 6. Limitations (by design)

- **Not a market model.** There is no mean reversion, volatility clustering, volume, or order book. That is intentional: it is a demo generator, not a pricing engine.
- **No end-of-day history.** The simulator starts from seed prices at process start. It has no previous-close or history data, so features that need an EOD baseline (day change, P&L baseline) must be computed from `session_open` (see `MARKET_INTERFACE.md` §8). This is different from Massive, which provides real history.
- **Prices reset on restart.** Restarting the backend restarts prices from the seeds. Portfolio values are stored in SQLite and are unaffected, but the market level jumps back. Acceptable for a demo.
- **Not reproducible by default.** The simulator uses the global `numpy` and `random` generators. For deterministic tests, seed them (`np.random.seed(...)`, `random.seed(...)`) or inject a `GBMSimulator` with fixed inputs.
- **Event size is uniform, not fat-tailed.** Real jumps are rarer and larger; this is tuned for visual effect.

---

## 7. Testing

Existing tests live in `backend/tests/market/test_simulator.py` and `test_simulator_source.py` (per `MARKET_DATA_SUMMARY.md`).

What to verify:

| Area | Check |
|---|---|
| Math | Prices stay positive; a single step with `Z = 0` and no event equals `S·exp((μ−σ²/2)Δt)` |
| Correlation | Cholesky product `L·Lᵀ` reproduces the intended matrix; sample correlation of many steps is close to ρ |
| Events | With `event_probability=1.0`, every tick includes a jump of 2–5% |
| Seeds | Default tickers start at `SEED_PRICES` values |
| Membership | `add_ticker`/`remove_ticker` are idempotent; Cholesky rebuilt; `n < 2` has no factor |
| Source | `start` seeds cache; loop writes each tick; `stop` cancels cleanly; exceptions in `step` do not kill the loop |

Demo: `cd backend && uv run market_data_demo.py` shows the live dashboard with simulated prices.
