# Review findings

## [P2] The watchlist baseline is not the market session open

[`planning/PLAN.md:170`](/Users/thameemunmd/code/learn/ai/ai-coder/finally/planning/PLAN.md:170) defines `session_open` as the first price recorded after backend startup, while [`planning/PLAN.md:384`](/Users/thameemunmd/code/learn/ai/ai-coder/finally/planning/PLAN.md:384) labels the resulting percentage as change “since session open.” If the app starts mid-session or outside market hours, this value is only the price at process startup (and may be stale for Massive), so the watchlist’s session-change label is misleading. Use an actual market-session baseline for both sources, or label the metric as change since backend startup.
