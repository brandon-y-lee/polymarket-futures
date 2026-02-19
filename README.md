# Polymarket Book Recorder (Market-Data Only)

Rust workspace for Polymarket CLOB market-data ingestion, ETH reference feed ingestion, NDJSON recording, and deterministic replay.

## Safety

This project is **market data only**.
It does **not** implement order placement, signing, auth-required private feeds, or user-channel trading actions.

## Workspace Crates

- `crates/pm_ws`: Polymarket CLOB market websocket client + tolerant parser (`book`, `price_change`)
- `crates/rtds_ws`: Polymarket RTDS websocket client for crypto prices (`ethusdt`)
- `crates/coinbase_ws`: Coinbase Exchange websocket client for public ticker (`ETH-USD`)
- `crates/orderbook`: In-memory L2 order book math
- `crates/refdata`: Deterministic reference-price store + derived features
- `crates/recorder`: NDJSON event model + single-writer event bus
- `crates/replay`: Deterministic replay + optional `--verify-ref`
- `crates/app`: `pm_book_recorder` CLI

## Endpoints

### Polymarket CLOB (book)

- `wss://ws-subscriptions-clob.polymarket.com/ws/market`

### Polymarket RTDS (crypto prices)

- Endpoint: `wss://ws-live-data.polymarket.com`
- Subscribe payload (Binance source, ETHUSDT):

```json
{
  "action": "subscribe",
  "subscriptions": [
    { "topic": "crypto_prices", "type": "update", "filters": "ethusdt" }
  ]
}
```

References:
- [RTDS Overview](https://docs.polymarket.com/developers/RTDS/RTDS-overview)
- [RTDS Crypto Prices](https://docs.polymarket.com/developers/RTDS/RTDS-crypto-prices)

### Coinbase Exchange WebSocket (public)

- Endpoint: `wss://ws-feed.exchange.coinbase.com`
- Subscribe payload (`ticker` on `ETH-USD`):

```json
{
  "type": "subscribe",
  "product_ids": ["ETH-USD"],
  "channels": ["ticker"]
}
```

References:
- [WebSocket Overview](https://docs.cdp.coinbase.com/exchange/websocket-feed/overview)
- [Channels](https://docs.cdp.coinbase.com/exchange/websocket-feed/channels)

## Event Recording Architecture

- Producers (CLOB + RTDS + Coinbase) emit `EventNoSeq` into one tokio `mpsc` bus.
- A single recorder-writer task assigns one global monotonic `seq` and writes NDJSON.
- Raw JSON is always recorded (`*_message_raw`) even when decoding fails.

## Commands

### Record (CLOB + optional RTDS/Coinbase)

```bash
cargo run -p app --bin pm_book_recorder -- record \
  --clob-ws-url wss://ws-subscriptions-clob.polymarket.com/ws/market \
  --yes-token <YES_TOKEN_ID> \
  --no-token <NO_TOKEN_ID> \
  --out logs/combined.ndjson \
  --enable-rtds \
  --rtds-url wss://ws-live-data.polymarket.com \
  --rtds-topic crypto_prices \
  --rtds-filter ethusdt \
  --enable-coinbase \
  --coinbase-url wss://ws-feed.exchange.coinbase.com \
  --coinbase-products ETH-USD \
  --coinbase-channels ticker
```

### RTDS smoke test

```bash
cargo run -p app --bin pm_book_recorder -- rtds-smoke --seconds 10
```

### Coinbase smoke test

```bash
cargo run -p app --bin pm_book_recorder -- coinbase-smoke --seconds 10
```

### Replay

```bash
cargo run -p app --bin pm_book_recorder -- replay \
  --in logs/combined.ndjson \
  --out logs/replay_metrics.ndjson \
  --verify-ref
```

`--verify-ref` recomputes reference derived events from `RefPriceTick` and checks recorded `RefLatency` / `RefFeatures` deterministically.

### Stats

```bash
cargo run -p app --bin pm_book_recorder -- stats --in logs/combined.ndjson
```

Reports:
- counts per event type
- last reference tick per source
- median/p95 source delay per source (`rtds_binance`, `coinbase_ws_feed`)

## Deterministic Replay

Replay never uses wall-clock time for reference checks. All computations come from log timestamps (`payload_ts_ms`, `ts_recv_ms`).

## Environment

See `.env.example` for all supported env vars.

## Latency Note

Observed feed delays can shift materially with hosting location (for example NY vs Chicago). Use `RefLatency` distributions (median/p95) to measure the environment you are actually running in.
