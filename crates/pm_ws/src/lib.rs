use std::cmp;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use orderbook::{BookDeltaBatch, BookSnapshot, Delta, Level, Side};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, warn};
use url::Url;

#[derive(Clone, Debug)]
pub struct PolymarketWsConfig {
    pub ws_url: String,
    pub asset_ids: Vec<String>,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

impl PolymarketWsConfig {
    pub fn new(ws_url: impl Into<String>, asset_ids: Vec<String>) -> Self {
        Self {
            ws_url: ws_url.into(),
            asset_ids,
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PolymarketWSClient {
    config: PolymarketWsConfig,
}

#[derive(Debug, Error)]
enum WsClientError {
    #[error("invalid ws-url: {0}")]
    InvalidWsUrl(String),
    #[error("ws-url must start with ws:// or wss://")]
    InvalidWsScheme,
}

impl PolymarketWSClient {
    pub fn new(config: PolymarketWsConfig) -> Self {
        Self { config }
    }

    pub async fn run(self, tx: mpsc::Sender<ClientEvent>) -> Result<()> {
        let url = normalize_ws_url(&self.config.ws_url)?;
        let mut backoff = self.config.min_backoff;

        loop {
            let connection_attempt = connect_async(url.as_str()).await;
            let (mut ws, _) = match connection_attempt {
                Ok(tuple) => tuple,
                Err(err) => {
                    let disconnected = ClientEvent::Disconnected {
                        ts_ms: now_ms(),
                        reason: format!("connect failed: {err}"),
                    };
                    if tx.send(disconnected).await.is_err() {
                        return Ok(());
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = cmp::min(backoff * 2, self.config.max_backoff);
                    continue;
                }
            };

            if tx
                .send(ClientEvent::Connected {
                    ts_ms: now_ms(),
                    url: url.to_string(),
                })
                .await
                .is_err()
            {
                return Ok(());
            }

            backoff = self.config.min_backoff;

            let subscription = serde_json::json!({
                "assets_ids": self.config.asset_ids,
                "type": "market",
                "operation": "subscribe"
            });
            if let Err(err) = ws.send(Message::Text(subscription.to_string())).await {
                if tx
                    .send(ClientEvent::Disconnected {
                        ts_ms: now_ms(),
                        reason: format!("failed to send market subscription: {err}"),
                    })
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                tokio::time::sleep(backoff).await;
                backoff = cmp::min(backoff * 2, self.config.max_backoff);
                continue;
            }

            let mut disconnect_reason = "socket closed".to_string();
            while let Some(frame_result) = ws.next().await {
                match frame_result {
                    Ok(Message::Text(text)) => {
                        let parsed = parse_market_message(&text);
                        if tx
                            .send(ClientEvent::Message {
                                ts_ms: now_ms(),
                                raw_text: text,
                                parsed,
                            })
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                    }
                    Ok(Message::Binary(bytes)) => {
                        let text = String::from_utf8_lossy(&bytes).to_string();
                        let parsed = parse_market_message(&text);
                        if tx
                            .send(ClientEvent::Message {
                                ts_ms: now_ms(),
                                raw_text: text,
                                parsed,
                            })
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                    }
                    Ok(Message::Ping(payload)) => {
                        debug!(len = payload.len(), "received ping");
                    }
                    Ok(Message::Pong(payload)) => {
                        debug!(len = payload.len(), "received pong");
                    }
                    Ok(Message::Close(frame)) => {
                        disconnect_reason = format!("server closed socket: {frame:?}");
                        break;
                    }
                    Ok(Message::Frame(_)) => {}
                    Err(err) => {
                        disconnect_reason = format!("read error: {err}");
                        break;
                    }
                }
            }

            if tx
                .send(ClientEvent::Disconnected {
                    ts_ms: now_ms(),
                    reason: disconnect_reason,
                })
                .await
                .is_err()
            {
                return Ok(());
            }

            tokio::time::sleep(backoff).await;
            backoff = cmp::min(backoff * 2, self.config.max_backoff);
        }
    }
}

#[derive(Clone, Debug)]
pub enum ClientEvent {
    Connected {
        ts_ms: u64,
        url: String,
    },
    Disconnected {
        ts_ms: u64,
        reason: String,
    },
    Message {
        ts_ms: u64,
        raw_text: String,
        parsed: ParsedMarketMessage,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct MarketBookMessage {
    pub event_type: String,
    pub asset_id: String,
    pub timestamp: Option<String>,
    pub sequence: Option<u64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct MarketPriceChangeItem {
    pub asset_id: String,
    pub side: String,
    pub price: Decimal,
    pub size: Decimal,
    pub sequence: Option<u64>,
    #[serde(flatten)]
    pub raw: HashMap<String, Value>,
}

#[derive(Clone, Debug)]
pub enum ParsedMarketMessage {
    BookSnapshot {
        typed: MarketBookMessage,
        snapshot: BookSnapshot,
    },
    BookDeltas {
        typed: Vec<MarketPriceChangeItem>,
        deltas: Vec<BookDeltaBatch>,
    },
    Unknown {
        raw: Value,
    },
    InvalidJson {
        error: String,
    },
}

pub fn parse_market_message(text: &str) -> ParsedMarketMessage {
    let value: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(err) => {
            return ParsedMarketMessage::InvalidJson {
                error: err.to_string(),
            }
        }
    };

    if let Some(snapshot) = parse_book_snapshot(&value) {
        return snapshot;
    }

    if let Some(deltas) = parse_price_changes(&value) {
        return deltas;
    }

    ParsedMarketMessage::Unknown { raw: value }
}

fn parse_book_snapshot(value: &Value) -> Option<ParsedMarketMessage> {
    let object = value.as_object()?;
    let event_type = object
        .get("event_type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if event_type != "book" {
        return None;
    }

    let asset_id = value_text(object, &["asset_id", "token_id", "asset"])?.to_string();
    let bids = parse_levels(object.get("bids")?)?;
    let asks = parse_levels(object.get("asks")?)?;
    let sequence = parse_sequence(value);
    let typed = MarketBookMessage {
        event_type: event_type.to_string(),
        asset_id: asset_id.clone(),
        timestamp: value_text(object, &["timestamp"]).map(ToString::to_string),
        sequence,
        bids: bids.clone(),
        asks: asks.clone(),
        raw: flatten_unknown_keys(object),
    };

    let snapshot = BookSnapshot {
        token_id: asset_id,
        bids,
        asks,
        sequence,
    };

    Some(ParsedMarketMessage::BookSnapshot { typed, snapshot })
}

fn parse_price_changes(value: &Value) -> Option<ParsedMarketMessage> {
    let object = value.as_object()?;
    let event_type = object.get("event_type").and_then(Value::as_str)?;
    if event_type != "price_change" {
        return None;
    }

    let changes = object
        .get("price_changes")
        .or_else(|| object.get("changes"))?
        .as_array()?;

    let mut typed = Vec::new();
    let mut by_token: BTreeMap<String, Vec<Delta>> = BTreeMap::new();
    let mut token_seq: BTreeMap<String, Option<u64>> = BTreeMap::new();

    for change in changes {
        if let Some((item, delta)) = parse_single_change(change) {
            token_seq
                .entry(item.asset_id.clone())
                .or_insert(item.sequence);
            by_token
                .entry(item.asset_id.clone())
                .or_default()
                .push(delta);
            typed.push(item);
        }
    }

    if by_token.is_empty() {
        return Some(ParsedMarketMessage::Unknown { raw: value.clone() });
    }

    let deltas = by_token
        .into_iter()
        .map(|(token_id, deltas)| BookDeltaBatch {
            token_id: token_id.clone(),
            deltas,
            sequence: token_seq.remove(&token_id).unwrap_or(None),
        })
        .collect();

    Some(ParsedMarketMessage::BookDeltas { typed, deltas })
}

fn parse_single_change(change: &Value) -> Option<(MarketPriceChangeItem, Delta)> {
    let object = change.as_object()?;

    let asset_id = value_text(object, &["asset_id", "token_id", "asset"])?.to_string();
    let side_text = value_text(object, &["side"]).unwrap_or("BID");
    let side = parse_side(side_text)?;
    let price = value_decimal(object, &["price"])?;
    let size =
        value_decimal(object, &["size", "new_size", "quantity", "qty"]).unwrap_or(Decimal::ZERO);
    let sequence = value_u64(object, &["sequence", "seq"]);

    let item = MarketPriceChangeItem {
        asset_id,
        side: side_text.to_string(),
        price,
        size,
        sequence,
        raw: flatten_unknown_keys(object),
    };

    let delta = Delta { side, price, size };

    Some((item, delta))
}

fn parse_levels(value: &Value) -> Option<Vec<Level>> {
    let arr = value.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for level in arr {
        let parsed = match level {
            Value::Object(map) => {
                let price = value_decimal(map, &["price", "p"]);
                let size = value_decimal(map, &["size", "s", "qty", "quantity"]);
                match (price, size) {
                    (Some(price), Some(size)) => Some(Level { price, size }),
                    _ => None,
                }
            }
            Value::Array(parts) => {
                if parts.len() < 2 {
                    None
                } else {
                    match (decimal_from_value(&parts[0]), decimal_from_value(&parts[1])) {
                        (Some(price), Some(size)) => Some(Level { price, size }),
                        _ => None,
                    }
                }
            }
            _ => None,
        };
        if let Some(level) = parsed {
            out.push(level);
        }
    }
    Some(out)
}

fn flatten_unknown_keys(map: &Map<String, Value>) -> HashMap<String, Value> {
    map.iter()
        .filter_map(|(k, v)| {
            let known = matches!(
                k.as_str(),
                "event_type"
                    | "asset_id"
                    | "token_id"
                    | "asset"
                    | "timestamp"
                    | "sequence"
                    | "seq"
                    | "bids"
                    | "asks"
                    | "price_changes"
                    | "changes"
                    | "price"
                    | "size"
                    | "new_size"
                    | "quantity"
                    | "qty"
                    | "side"
            );
            if known {
                None
            } else {
                Some((k.clone(), v.clone()))
            }
        })
        .collect()
}

fn value_text<'a>(map: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(value) = map.get(*key) {
            if let Some(s) = value.as_str() {
                return Some(s);
            }
        }
    }
    None
}

fn value_decimal(map: &Map<String, Value>, keys: &[&str]) -> Option<Decimal> {
    for key in keys {
        if let Some(value) = map.get(*key) {
            if let Some(parsed) = decimal_from_value(value) {
                return Some(parsed);
            }
        }
    }
    None
}

fn value_u64(map: &Map<String, Value>, keys: &[&str]) -> Option<u64> {
    for key in keys {
        if let Some(value) = map.get(*key) {
            if let Some(seq) = value.as_u64() {
                return Some(seq);
            }
            if let Some(s) = value.as_str() {
                if let Ok(seq) = s.parse::<u64>() {
                    return Some(seq);
                }
            }
        }
    }
    None
}

fn decimal_from_value(value: &Value) -> Option<Decimal> {
    if let Some(s) = value.as_str() {
        return s.parse::<Decimal>().ok();
    }
    if let Some(n) = value.as_f64() {
        return n.to_string().parse::<Decimal>().ok();
    }
    None
}

fn parse_side(side: &str) -> Option<Side> {
    let normalized = side.to_ascii_uppercase();
    if normalized == "BUY" || normalized == "BID" {
        return Some(Side::Bid);
    }
    if normalized == "SELL" || normalized == "ASK" {
        return Some(Side::Ask);
    }

    warn!(side, "unknown side in price_change payload");
    None
}

fn parse_sequence(value: &Value) -> Option<u64> {
    let object = value.as_object()?;
    value_u64(object, &["sequence", "seq", "offset", "version"])
}

fn normalize_ws_url(raw: &str) -> Result<Url> {
    let mut url = Url::parse(raw).map_err(|_| WsClientError::InvalidWsUrl(raw.to_string()))?;
    match url.path() {
        "" | "/" => url.set_path("/ws/market"),
        "/ws" => url.set_path("/ws/market"),
        _ => {}
    }

    if !url.scheme().starts_with("ws") {
        return Err(WsClientError::InvalidWsScheme.into());
    }

    Ok(url)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use crate::{parse_market_message, ParsedMarketMessage};

    #[test]
    fn parses_book_message() {
        let raw = r#"{
            "event_type":"book",
            "asset_id":"yes",
            "sequence":3,
            "bids":[{"price":"0.44","size":"100"}],
            "asks":[{"price":"0.45","size":"80"}]
        }"#;

        match parse_market_message(raw) {
            ParsedMarketMessage::BookSnapshot { snapshot, .. } => {
                assert_eq!(snapshot.token_id, "yes");
                assert_eq!(snapshot.bids.len(), 1);
                assert_eq!(snapshot.asks.len(), 1);
                assert_eq!(snapshot.sequence, Some(3));
            }
            other => panic!("unexpected parse result: {other:?}"),
        }
    }

    #[test]
    fn parses_price_change_message() {
        let raw = r#"{
            "event_type":"price_change",
            "price_changes":[
                {"asset_id":"yes","side":"BUY","price":"0.44","size":"90","sequence":4},
                {"asset_id":"yes","side":"SELL","price":"0.45","size":"70","sequence":4}
            ]
        }"#;

        match parse_market_message(raw) {
            ParsedMarketMessage::BookDeltas { deltas, typed } => {
                assert_eq!(typed.len(), 2);
                assert_eq!(deltas.len(), 1);
                assert_eq!(deltas[0].token_id, "yes");
                assert_eq!(deltas[0].deltas.len(), 2);
                assert_eq!(deltas[0].sequence, Some(4));
            }
            other => panic!("unexpected parse result: {other:?}"),
        }
    }
}
