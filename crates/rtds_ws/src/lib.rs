use std::cmp;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use url::Url;

#[derive(Clone, Debug)]
pub struct RTDSConfig {
    pub url: String,
    pub topic: String,
    pub filter: String,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub idle_ping_interval: Duration,
}

impl RTDSConfig {
    pub fn new(
        url: impl Into<String>,
        topic: impl Into<String>,
        filter: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            topic: topic.into(),
            filter: filter.into(),
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            idle_ping_interval: Duration::from_secs(15),
        }
    }
}

#[derive(Clone, Debug)]
pub struct RTDSClient {
    config: RTDSConfig,
}

impl RTDSClient {
    pub fn new(config: RTDSConfig) -> Self {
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
                "action": "subscribe",
                "subscriptions": [{
                    "topic": self.config.topic,
                    "type": "update",
                    "filters": self.config.filter,
                }]
            });

            if let Err(err) = ws.send(Message::Text(subscribe_msg.to_string())).await {
                if tx
                    .send(ClientEvent::Error {
                        ts_recv_ms: now_ms(),
                        error: format!("failed to send subscription: {err}"),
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
                    Ok(next_frame) => next_frame,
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

                        match parse_rtds_message(&text) {
                            ParsedRTDSMessage::Tick(tick) => {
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
                            ParsedRTDSMessage::InvalidJson(error)
                            | ParsedRTDSMessage::Malformed(error) => {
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
                            ParsedRTDSMessage::Other => {}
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
                        if let ParsedRTDSMessage::Tick(tick) = parse_rtds_message(&text) {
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
    Connected { ts_recv_ms: i64, url: String },
    Disconnected { ts_recv_ms: i64, reason: String },
    Reconnected { ts_recv_ms: i64, attempt: u32 },
    Error { ts_recv_ms: i64, error: String },
    MessageRaw { ts_recv_ms: i64, text_json: String },
    Tick { ts_recv_ms: i64, tick: RTDSTick },
}

#[derive(Clone, Debug, PartialEq)]
pub struct RTDSTick {
    pub source: &'static str,
    pub symbol: String,
    pub payload_ts_ms: i64,
    pub value: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ParsedRTDSMessage {
    Tick(RTDSTick),
    Other,
    InvalidJson(String),
    Malformed(String),
}

pub fn parse_rtds_message(text: &str) -> ParsedRTDSMessage {
    let value: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(err) => return ParsedRTDSMessage::InvalidJson(err.to_string()),
    };

    let Some(root) = value.as_object() else {
        return ParsedRTDSMessage::Other;
    };

    let payload = root.get("payload").unwrap_or(&value);
    let payload_obj = match payload.as_object() {
        Some(obj) => obj,
        None => return ParsedRTDSMessage::Other,
    };

    let symbol = payload_obj
        .get("symbol")
        .and_then(string_from_value)
        .or_else(|| root.get("symbol").and_then(string_from_value))
        .unwrap_or("ethusdt")
        .to_ascii_lowercase();

    if symbol != "ethusdt" {
        return ParsedRTDSMessage::Other;
    }

    let timestamp_raw = payload_obj
        .get("timestamp")
        .and_then(i64_from_value)
        .or_else(|| root.get("timestamp").and_then(i64_from_value));

    let Some(timestamp_raw) = timestamp_raw else {
        return ParsedRTDSMessage::Malformed("missing timestamp".to_string());
    };

    let value_raw = payload_obj
        .get("value")
        .and_then(f64_from_value)
        .or_else(|| root.get("value").and_then(f64_from_value));

    let Some(price) = value_raw else {
        return ParsedRTDSMessage::Malformed("missing value".to_string());
    };

    ParsedRTDSMessage::Tick(RTDSTick {
        source: "rtds_binance",
        symbol,
        payload_ts_ms: normalize_timestamp_ms(timestamp_raw),
        value: price,
    })
}

fn normalize_timestamp_ms(raw: i64) -> i64 {
    if raw.abs() < 1_000_000_000_000 {
        raw.saturating_mul(1_000)
    } else {
        raw
    }
}

fn i64_from_value(value: &Value) -> Option<i64> {
    if let Some(v) = value.as_i64() {
        return Some(v);
    }
    if let Some(v) = value.as_u64() {
        return i64::try_from(v).ok();
    }
    if let Some(v) = value.as_f64() {
        return Some(v as i64);
    }
    if let Some(v) = value.as_str() {
        return v.parse::<i64>().ok();
    }
    None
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

fn string_from_value(value: &Value) -> Option<&str> {
    value.as_str()
}

#[derive(Debug, Error)]
enum RTDSError {
    #[error("invalid ws-url: {0}")]
    InvalidWsUrl(String),
    #[error("ws-url must start with ws:// or wss://")]
    InvalidWsScheme,
}

fn normalize_ws_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| RTDSError::InvalidWsUrl(raw.to_string()))?;
    if !url.scheme().starts_with("ws") {
        return Err(RTDSError::InvalidWsScheme.into());
    }
    Ok(url)
}

fn with_jitter(base: Duration, attempt: u32) -> Duration {
    let jitter_ms = ((attempt as u64).wrapping_mul(137) % 250) + 1;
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
    use super::{parse_rtds_message, ParsedRTDSMessage};

    #[test]
    fn parses_tick_with_ms_timestamp() {
        let raw = r#"{"topic":"crypto_prices","payload":{"symbol":"ethusdt","timestamp":1739979289123,"value":"2850.12"}}"#;
        let parsed = parse_rtds_message(raw);

        match parsed {
            ParsedRTDSMessage::Tick(tick) => {
                assert_eq!(tick.symbol, "ethusdt");
                assert_eq!(tick.payload_ts_ms, 1_739_979_289_123);
                assert!((tick.value - 2850.12).abs() < 1e-9);
            }
            other => panic!("unexpected parse result: {other:?}"),
        }
    }

    #[test]
    fn parses_tick_with_seconds_timestamp() {
        let raw = r#"{"payload":{"symbol":"ethusdt","timestamp":"1739979289","value":2849.75}}"#;
        let parsed = parse_rtds_message(raw);

        match parsed {
            ParsedRTDSMessage::Tick(tick) => {
                assert_eq!(tick.payload_ts_ms, 1_739_979_289_000);
                assert!((tick.value - 2849.75).abs() < 1e-9);
            }
            other => panic!("unexpected parse result: {other:?}"),
        }
    }
}
