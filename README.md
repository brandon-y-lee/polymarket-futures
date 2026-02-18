# Polymarket Book Recorder (Paper-Only Infra)

Rust workspace for Polymarket CLOB market-data ingestion, local order book building, NDJSON recording, and deterministic replay.

## Safety

This project is **market data only**.
It does **not** implement order placement, signing, auth, or user-channel trading actions.

## Workspace Crates

- `crates/pm_ws`: WebSocket client + tolerant parser for `market` channel (`book`, `price_change`)
- `crates/orderbook`: In-memory L2 order book math (best bid/ask, spread, midpoint, microprice, imbalance, depth)
- `crates/recorder`: NDJSON event model + writer
- `crates/replay`: Deterministic replay harness
- `crates/app`: `pm_book_recorder` CLI (`record`, `replay`, `stats`)

## Polymarket Endpoint

Default WS URL:

- `wss://ws-subscriptions-clob.polymarket.com/ws/market`

Reference:

- [Polymarket CLOB WebSocket Overview](https://docs.polymarket.com/developers/CLOB/websocket/wss-overview)

## Config

`record` accepts CLI flags and env vars:

- `--ws-url` or `PM_WS_URL`
- `--yes-token` or `YES_TOKEN_ID`
- `--no-token` or `NO_TOKEN_ID`
- `--out` or `OUT_FILE`
- `--gamma-url` or `GAMMA_API_URL` (default `https://gamma-api.polymarket.com`)
- `--market-slug` or `MARKET_SLUG` (exact slug match)
- `--market-query` or `MARKET_QUERY` (slug/question contains match)
- `--resolver-refresh-secs` or `RESOLVER_REFRESH_SECS` (default `30`)
- `--resolver-limit` or `RESOLVER_LIMIT` (default `200`)

## Commands

```bash
cargo run -p app --bin pm_book_recorder -- record \
  --ws-url wss://ws-subscriptions-clob.polymarket.com/ws/market \
  --yes-token <YES_TOKEN_ID> \
  --no-token <NO_TOKEN_ID> \
  --out logs/session.ndjson
```

```bash
cargo run -p app --bin pm_book_recorder -- record \
  --ws-url wss://ws-subscriptions-clob.polymarket.com/ws/market \
  --market-query "ethereum 15m" \
  --out logs/session.ndjson
```

```bash
cargo run -p app --bin pm_book_recorder -- replay \
  --in logs/session.ndjson \
  --out logs/replay_metrics.ndjson
```

```bash
cargo run -p app --bin pm_book_recorder -- stats \
  --in logs/session.ndjson
```

## Token IDs

Token IDs can be provided manually, or resolved automatically from Gamma:

- Automatic mode resolves active YES/NO token IDs before connect.
- While recording, a periodic resolver refresh rolls subscriptions when token IDs change.
- Recorder emits `market_resolved` and `market_rolled` events for auditability.

## Deterministic Replay

Replay prefers decoded `book_snapshot_applied` / `book_delta_applied` events when present, and falls back to parsing raw WS lines if decoded events are absent.

## Tests

Fixture:

- `tests/fixtures/sample_log.ndjson`

Covers:

- Snapshot + delta best bid/ask reconstruction
- Replay metric parity against recorded metric events
- Orderbook math unit tests

## TODO

- Expand parser coverage if Polymarket market payload schema adds new variants/field names.
- Add optional explicit heartbeat handling once/if documented for this channel.
