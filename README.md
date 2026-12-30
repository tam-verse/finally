# FinAlly — AI Trading Workstation

A Bloomberg-style trading terminal with a simulated $10,000 portfolio, live streaming prices, and an AI chat assistant that can analyze holdings and execute trades in natural language.

Built as the capstone project for an agentic AI coding course, entirely by coding agents coordinating through files in `planning/`.

## Status

| Component | State |
|---|---|
| Market data (simulator + Massive poller, SSE stream) | Done |
| Portfolio, watchlist, chat, database | To do |
| Next.js frontend | To do |
| Dockerfile and start/stop scripts | To do |

See `planning/PLAN.md` for the full specification and `planning/MARKET_DATA_SUMMARY.md` for the completed market data work.

## Architecture

Single container, single port (8000):

- **Frontend**: Next.js + TypeScript + Tailwind, static export served by FastAPI
- **Backend**: FastAPI managed with `uv`
- **Database**: SQLite at `db/finally.db` (volume-mounted)
- **Streaming**: Server-Sent Events at `/api/stream/prices`
- **AI**: LiteLLM → OpenRouter (Cerebras inference), structured JSON output
- **Market data**: built-in GBM simulator by default; Massive (Polygon.io) REST API if `MASSIVE_API_KEY` is set

## Configuration

Create a `.env` file in the project root:

```bash
OPENROUTER_API_KEY=your-key-here   # required for chat
MASSIVE_API_KEY=                   # optional; empty = simulator
LLM_MOCK=false                     # true = deterministic mock LLM replies
```

## Backend Development

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
cd backend
uv sync --dev          # install dependencies
uv run pytest          # run tests
uv run pytest --cov=app
uv run ruff check . && uv run ruff format .
uv run python market_data_demo.py   # live terminal demo of the simulator
```

## Project Layout

```
backend/    FastAPI app (market data in app/market/, tests in tests/)
frontend/   Next.js app (to come)
planning/   PLAN.md and agent reference docs
scripts/    Start/stop scripts (to come)
test/       Playwright E2E tests (to come)
db/         Runtime SQLite volume mount
```

## License

See [LICENSE](LICENSE).
