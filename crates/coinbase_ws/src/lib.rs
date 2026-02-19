use std::cmp;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use url::Url;

#[derive(Clone, Debug)]
pub struct CoinbaseWSConfig {
    pub url: String,
    pub product_ids: Vec<String>,
    pub channels: Vec<String>,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub idle_ping_interval: Duration,
}

impl CoinbaseWSConfig {
    pub fn new(url: impl Into<String>, product_ids: Vec<String>, channels: Vec<String>) -> Self {
        Self {
            url: url.into(),
            product_ids,
            channels,
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            idle_ping_interval: Duration::from_secs(15),
        }
    }
}

#[derive(Clone, Debug)]
pub struct CoinbaseWSClient {
    config: CoinbaseWSConfig,
}

impl CoinbaseWSClient {
    pub fn new(config: CoinbaseWSConfig) -> Self {
        Self { config }
    }

    pub async fn run(self, tx: mpsc::Sender<ClientEvent>) -> Result<()> {
        let url = normalize_ws_url(&self.config.url)?;
        let mut backoff = self.config.min_backoff;
        let mut reconnect_attempt: u32 = 0;

        loop {
            let connect_result = connect_async(url.as_str()).await;
            let (mut ws, _) = match connect_result {
                Ok(tuple) => tuple,
                Err(err) => {
                    if tx
                        .send(ClientEvent::Disconnected {
                            ts_recv_ms: now_ms(),
                            reason: format!("connect failed: {err}"),
                        })
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                    tokio::time::sleep(with_jitter(backoff, reconnect_attempt)).await;
                    backoff = cmp::min(backoff * 2, self.config.max_backoff);
                    reconnect_attempt = reconnect_attempt.saturating_add(1);
                    continue;
                }
            };

            let now = now_ms();
            if reconnect_attempt > 0 {
                if tx
                    .send(ClientEvent::Reconnected {
                        ts_recv_ms: now,
                        attempt: reconnect_attempt,
                    })
                    .await
                    .is_err()
                {
                    return Ok(());
                }
            }
            if tx
                .send(ClientEvent::Connected {
                    ts_recv_ms: now,
                    url: url.to_string(),
                })
                .await
                .is_err()
            {
                return Ok(());
            }

            backoff = self.config.min_backoff;

            let subscribe_msg = serde_json::json!({
                "type": "subscribe",
                "product_ids": self.config.product_ids,
                "channels": self.config.channels,
            });

            if let Err(err) = ws.send(Message::Text(subscribe_msg.to_string())).await {
                if tx
                    .send(ClientEvent::Error {
                        ts_recv_ms: now_ms(),
                        error: format!("failed to send subscribe: {err}"),
                    })
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                tokio::time::sleep(with_jitter(backoff, reconnect_attempt)).await;
                backoff = cmp::min(backoff * 2, self.config.max_backoff);
                reconnect_attempt = reconnect_attempt.saturating_add(1);
                continue;
            }

            let disconnect_reason = loop {
                let frame_result =
                    tokio::time::timeout(self.config.idle_ping_interval, ws.next()).await;
                let maybe_frame = match frame_result {
                    Ok(frame) => frame,
                    Err(_) => {
                        if let Err(err) = ws.send(Message::Ping(Vec::new())).await {
                            break format!("ping failed: {err}");
                        }
                        continue;
                    }
                };

                let Some(frame) = maybe_frame else {
                    break "stream ended".to_string();
                };

                match frame {
                    Ok(Message::Text(text)) => {
                        if tx
                            .send(ClientEvent::MessageRaw {
                                ts_recv_ms: now_ms(),
                                text_json: text.clone(),
                            })
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }

                        match parse_coinbase_message(&text) {
                            ParsedCoinbaseMessage::Ticker(tick) => {
                                if tx
                                    .send(ClientEvent::Tick {
                                        ts_recv_ms: now_ms(),
                                        tick,
                                    })
                                    .await
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            }
                            ParsedCoinbaseMessage::InvalidJson(error)
                            | ParsedCoinbaseMessage::Malformed(error) => {
                                if tx
                                    .send(ClientEvent::Error {
                                        ts_recv_ms: now_ms(),
                                        error,
                                    })
                                    .await
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            }
                            ParsedCoinbaseMessage::Other => {}
                        }
                    }
                    Ok(Message::Binary(bytes)) => {
                        let text = String::from_utf8_lossy(&bytes).to_string();
                        if tx
                            .send(ClientEvent::MessageRaw {
                                ts_recv_ms: now_ms(),
                                text_json: text.clone(),
                            })
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                        if let ParsedCoinbaseMessage::Ticker(tick) = parse_coinbase_message(&text) {
                            if tx
                                .send(ClientEvent::Tick {
                                    ts_recv_ms: now_ms(),
                                    tick,
                                })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        if let Err(err) = ws.send(Message::Pong(payload)).await {
                            break format!("pong failed: {err}");
                        }
                    }
                    Ok(Message::Pong(_)) => {}
                    Ok(Message::Close(frame)) => {
                        break format!("server closed socket: {frame:?}");
                    }
                    Ok(Message::Frame(_)) => {}
                    Err(err) => {
                        break format!("read error: {err}");
                    }
                }
            };

            if tx
                .send(ClientEvent::Disconnected {
                    ts_recv_ms: now_ms(),
                    reason: disconnect_reason,
                })
                .await
                .is_err()
            {
                return Ok(());
            }

            tokio::time::sleep(with_jitter(backoff, reconnect_attempt)).await;
            backoff = cmp::min(backoff * 2, self.config.max_backoff);
            reconnect_attempt = reconnect_attempt.saturating_add(1);
        }
    }
}

#[derive(Clone, Debug)]
pub enum ClientEvent {
    Connected {
        ts_recv_ms: i64,
        url: String,
    },
    Disconnected {
        ts_recv_ms: i64,
        reason: String,
    },
    Reconnected {
        ts_recv_ms: i64,
        attempt: u32,
    },
    Error {
        ts_recv_ms: i64,
        error: String,
    },
    MessageRaw {
        ts_recv_ms: i64,
        text_json: String,
    },
    Tick {
        ts_recv_ms: i64,
        tick: CoinbaseTickerTick,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct CoinbaseTickerTick {
    pub source: &'static str,
    pub symbol: String,
    pub payload_ts_ms: i64,
    pub value: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ParsedCoinbaseMessage {
    Ticker(CoinbaseTickerTick),
    Other,
    InvalidJson(String),
    Malformed(String),
}

pub fn parse_coinbase_message(text: &str) -> ParsedCoinbaseMessage {
    let value: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(err) => return ParsedCoinbaseMessage::InvalidJson(err.to_string()),
    };

    let Some(root) = value.as_object() else {
        return ParsedCoinbaseMessage::Other;
    };

    let msg_type = root.get("type").and_then(Value::as_str).unwrap_or_default();
    if msg_type != "ticker" {
        return ParsedCoinbaseMessage::Other;
    }

    let symbol = root
        .get("product_id")
        .and_then(Value::as_str)
        .unwrap_or("ETH-USD")
        .to_string();

    let Some(price) = root.get("price").and_then(f64_from_value) else {
        return ParsedCoinbaseMessage::Malformed("missing price".to_string());
    };
    let Some(time_str) = root.get("time").and_then(Value::as_str) else {
        return ParsedCoinbaseMessage::Malformed("missing time".to_string());
    };

    let payload_ts_ms = match parse_rfc3339_ms(time_str) {
        Ok(ts) => ts,
        Err(err) => return ParsedCoinbaseMessage::Malformed(err),
    };

    ParsedCoinbaseMessage::Ticker(CoinbaseTickerTick {
        source: "coinbase_ws_feed",
        symbol,
        payload_ts_ms,
        value: price,
    })
}

fn parse_rfc3339_ms(raw: &str) -> std::result::Result<i64, String> {
    let parsed = OffsetDateTime::parse(raw, &Rfc3339)
        .map_err(|err| format!("invalid RFC3339 timestamp: {err}"))?;
    let millis = parsed.unix_timestamp_nanos() / 1_000_000;
    i64::try_from(millis).map_err(|_| "timestamp out of range for i64".to_string())
}

fn f64_from_value(value: &Value) -> Option<f64> {
    if let Some(v) = value.as_f64() {
        return Some(v);
    }
    if let Some(v) = value.as_str() {
        return v.parse::<f64>().ok();
    }
    None
}

#[derive(Debug, Error)]
enum CoinbaseWSError {
    #[error("invalid ws-url: {0}")]
    InvalidWsUrl(String),
    #[error("ws-url must start with ws:// or wss://")]
    InvalidWsScheme,
}

fn normalize_ws_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| CoinbaseWSError::InvalidWsUrl(raw.to_string()))?;
    if !url.scheme().starts_with("ws") {
        return Err(CoinbaseWSError::InvalidWsScheme.into());
    }
    Ok(url)
}

fn with_jitter(base: Duration, attempt: u32) -> Duration {
    let jitter_ms = ((attempt as u64).wrapping_mul(173) % 250) + 1;
    base.saturating_add(Duration::from_millis(jitter_ms))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{parse_coinbase_message, ParsedCoinbaseMessage};

    #[test]
    fn parses_ticker_message() {
        let raw = r#"{"type":"ticker","product_id":"ETH-USD","price":"2848.55","best_bid":"2848.54","best_ask":"2848.56","time":"2026-02-18T22:31:52.283754Z","sequence":123}"#;
        let parsed = parse_coinbase_message(raw);

        match parsed {
            ParsedCoinbaseMessage::Ticker(tick) => {
                assert_eq!(tick.symbol, "ETH-USD");
                assert!((tick.value - 2848.55).abs() < 1e-9);
                assert!(tick.payload_ts_ms > 0);
            }
            other => panic!("unexpected parse result: {other:?}"),
        }
    }
}
