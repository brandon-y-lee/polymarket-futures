use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, Context, Result};
use orderbook::{BookDeltaBatch, BookSnapshot, DepthTopN, Level};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    WsConnected {
        seq: u64,
        ts: u64,
    },
    WsDisconnected {
        seq: u64,
        ts: u64,
        reason: String,
    },
    WsMessageRaw {
        seq: u64,
        ts: u64,
        text_json: String,
    },
    MarketResolved {
        seq: u64,
        ts: u64,
        source: String,
        market_id: Option<String>,
        market_slug: Option<String>,
        question: Option<String>,
        yes_token_id: String,
        no_token_id: String,
    },
    MarketRolled {
        seq: u64,
        ts: u64,
        reason: String,
        prev_market_slug: Option<String>,
        next_market_slug: Option<String>,
        prev_yes_token_id: String,
        prev_no_token_id: String,
        yes_token_id: String,
        no_token_id: String,
    },
    BookSnapshotApplied {
        seq: u64,
        ts: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        snapshot: BookSnapshot,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    BookDeltaApplied {
        seq: u64,
        ts: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        delta: BookDeltaBatch,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    Metrics {
        seq: u64,
        ts: u64,
        token_id: String,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
        midpoint: Option<Decimal>,
        spread: Option<Decimal>,
        microprice: Option<Decimal>,
        imbalance: Option<Decimal>,
        depth_top_5: DepthTopN,
    },
    Warning {
        seq: u64,
        ts: u64,
        token_id: Option<String>,
        message: String,
    },
    #[serde(rename = "rtds_connected")]
    RTDSConnected {
        seq: u64,
        ts_recv_ms: i64,
        url: String,
    },
    #[serde(rename = "rtds_disconnected")]
    RTDSDisconnected {
        seq: u64,
        ts_recv_ms: i64,
        reason: String,
    },
    #[serde(rename = "rtds_reconnected")]
    RTDSReconnected {
        seq: u64,
        ts_recv_ms: i64,
        attempt: u32,
    },
    #[serde(rename = "rtds_error")]
    RTDSError {
        seq: u64,
        ts_recv_ms: i64,
        error: String,
    },
    #[serde(rename = "rtds_message_raw")]
    RTDSMessageRaw {
        seq: u64,
        ts_recv_ms: i64,
        text_json: String,
    },
    CoinbaseConnected {
        seq: u64,
        ts_recv_ms: i64,
        url: String,
    },
    CoinbaseDisconnected {
        seq: u64,
        ts_recv_ms: i64,
        reason: String,
    },
    CoinbaseReconnected {
        seq: u64,
        ts_recv_ms: i64,
        attempt: u32,
    },
    CoinbaseError {
        seq: u64,
        ts_recv_ms: i64,
        error: String,
    },
    CoinbaseMessageRaw {
        seq: u64,
        ts_recv_ms: i64,
        text_json: String,
    },
    RefPriceTick {
        seq: u64,
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        payload_ts_ms: i64,
        value: f64,
    },
    RefLatency {
        seq: u64,
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        source_delay_ms: i64,
    },
    RefFeatures {
        seq: u64,
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        ret_1s: Option<f64>,
        ret_5s: Option<f64>,
        ewma_ret: Option<f64>,
        rv_10s: Option<f64>,
    },
}

#[derive(Clone, Debug)]
pub enum EventNoSeq {
    WsConnected {
        ts: u64,
    },
    WsDisconnected {
        ts: u64,
        reason: String,
    },
    WsMessageRaw {
        ts: u64,
        text_json: String,
    },
    MarketResolved {
        ts: u64,
        source: String,
        market_id: Option<String>,
        market_slug: Option<String>,
        question: Option<String>,
        yes_token_id: String,
        no_token_id: String,
    },
    MarketRolled {
        ts: u64,
        reason: String,
        prev_market_slug: Option<String>,
        next_market_slug: Option<String>,
        prev_yes_token_id: String,
        prev_no_token_id: String,
        yes_token_id: String,
        no_token_id: String,
    },
    BookSnapshotApplied {
        ts: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        snapshot: BookSnapshot,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    BookDeltaApplied {
        ts: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        delta: BookDeltaBatch,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    Metrics {
        ts: u64,
        token_id: String,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
        midpoint: Option<Decimal>,
        spread: Option<Decimal>,
        microprice: Option<Decimal>,
        imbalance: Option<Decimal>,
        depth_top_5: DepthTopN,
    },
    Warning {
        ts: u64,
        token_id: Option<String>,
        message: String,
    },
    RTDSConnected {
        ts_recv_ms: i64,
        url: String,
    },
    RTDSDisconnected {
        ts_recv_ms: i64,
        reason: String,
    },
    RTDSReconnected {
        ts_recv_ms: i64,
        attempt: u32,
    },
    RTDSError {
        ts_recv_ms: i64,
        error: String,
    },
    RTDSMessageRaw {
        ts_recv_ms: i64,
        text_json: String,
    },
    CoinbaseConnected {
        ts_recv_ms: i64,
        url: String,
    },
    CoinbaseDisconnected {
        ts_recv_ms: i64,
        reason: String,
    },
    CoinbaseReconnected {
        ts_recv_ms: i64,
        attempt: u32,
    },
    CoinbaseError {
        ts_recv_ms: i64,
        error: String,
    },
    CoinbaseMessageRaw {
        ts_recv_ms: i64,
        text_json: String,
    },
    RefPriceTick {
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        payload_ts_ms: i64,
        value: f64,
    },
    RefLatency {
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        source_delay_ms: i64,
    },
    RefFeatures {
        ts_recv_ms: i64,
        source: String,
        symbol: String,
        ret_1s: Option<f64>,
        ret_5s: Option<f64>,
        ewma_ret: Option<f64>,
        rv_10s: Option<f64>,
    },
}

impl EventNoSeq {
    pub fn into_event(self, seq: u64) -> Event {
        match self {
            EventNoSeq::WsConnected { ts } => Event::WsConnected { seq, ts },
            EventNoSeq::WsDisconnected { ts, reason } => Event::WsDisconnected { seq, ts, reason },
            EventNoSeq::WsMessageRaw { ts, text_json } => {
                Event::WsMessageRaw { seq, ts, text_json }
            }
            EventNoSeq::MarketResolved {
                ts,
                source,
                market_id,
                market_slug,
                question,
                yes_token_id,
                no_token_id,
            } => Event::MarketResolved {
                seq,
                ts,
                source,
                market_id,
                market_slug,
                question,
                yes_token_id,
                no_token_id,
            },
            EventNoSeq::MarketRolled {
                ts,
                reason,
                prev_market_slug,
                next_market_slug,
                prev_yes_token_id,
                prev_no_token_id,
                yes_token_id,
                no_token_id,
            } => Event::MarketRolled {
                seq,
                ts,
                reason,
                prev_market_slug,
                next_market_slug,
                prev_yes_token_id,
                prev_no_token_id,
                yes_token_id,
                no_token_id,
            },
            EventNoSeq::BookSnapshotApplied {
                ts,
                metrics_seq,
                token_id,
                source_sequence,
                snapshot,
                best_bid,
                best_ask,
            } => Event::BookSnapshotApplied {
                seq,
                ts,
                metrics_seq,
                token_id,
                source_sequence,
                snapshot,
                best_bid,
                best_ask,
            },
            EventNoSeq::BookDeltaApplied {
                ts,
                metrics_seq,
                token_id,
                source_sequence,
                delta,
                best_bid,
                best_ask,
            } => Event::BookDeltaApplied {
                seq,
                ts,
                metrics_seq,
                token_id,
                source_sequence,
                delta,
                best_bid,
                best_ask,
            },
            EventNoSeq::Metrics {
                ts,
                token_id,
                best_bid,
                best_ask,
                midpoint,
                spread,
                microprice,
                imbalance,
                depth_top_5,
            } => Event::Metrics {
                seq,
                ts,
                token_id,
                best_bid,
                best_ask,
                midpoint,
                spread,
                microprice,
                imbalance,
                depth_top_5,
            },
            EventNoSeq::Warning {
                ts,
                token_id,
                message,
            } => Event::Warning {
                seq,
                ts,
                token_id,
                message,
            },
            EventNoSeq::RTDSConnected { ts_recv_ms, url } => Event::RTDSConnected {
                seq,
                ts_recv_ms,
                url,
            },
            EventNoSeq::RTDSDisconnected { ts_recv_ms, reason } => Event::RTDSDisconnected {
                seq,
                ts_recv_ms,
                reason,
            },
            EventNoSeq::RTDSReconnected {
                ts_recv_ms,
                attempt,
            } => Event::RTDSReconnected {
                seq,
                ts_recv_ms,
                attempt,
            },
            EventNoSeq::RTDSError { ts_recv_ms, error } => Event::RTDSError {
                seq,
                ts_recv_ms,
                error,
            },
            EventNoSeq::RTDSMessageRaw {
                ts_recv_ms,
                text_json,
            } => Event::RTDSMessageRaw {
                seq,
                ts_recv_ms,
                text_json,
            },
            EventNoSeq::CoinbaseConnected { ts_recv_ms, url } => Event::CoinbaseConnected {
                seq,
                ts_recv_ms,
                url,
            },
            EventNoSeq::CoinbaseDisconnected { ts_recv_ms, reason } => {
                Event::CoinbaseDisconnected {
                    seq,
                    ts_recv_ms,
                    reason,
                }
            }
            EventNoSeq::CoinbaseReconnected {
                ts_recv_ms,
                attempt,
            } => Event::CoinbaseReconnected {
                seq,
                ts_recv_ms,
                attempt,
            },
            EventNoSeq::CoinbaseError { ts_recv_ms, error } => Event::CoinbaseError {
                seq,
                ts_recv_ms,
                error,
            },
            EventNoSeq::CoinbaseMessageRaw {
                ts_recv_ms,
                text_json,
            } => Event::CoinbaseMessageRaw {
                seq,
                ts_recv_ms,
                text_json,
            },
            EventNoSeq::RefPriceTick {
                ts_recv_ms,
                source,
                symbol,
                payload_ts_ms,
                value,
            } => Event::RefPriceTick {
                seq,
                ts_recv_ms,
                source,
                symbol,
                payload_ts_ms,
                value,
            },
            EventNoSeq::RefLatency {
                ts_recv_ms,
                source,
                symbol,
                source_delay_ms,
            } => Event::RefLatency {
                seq,
                ts_recv_ms,
                source,
                symbol,
                source_delay_ms,
            },
            EventNoSeq::RefFeatures {
                ts_recv_ms,
                source,
                symbol,
                ret_1s,
                ret_5s,
                ewma_ret,
                rv_10s,
            } => Event::RefFeatures {
                seq,
                ts_recv_ms,
                source,
                symbol,
                ret_1s,
                ret_5s,
                ewma_ret,
                rv_10s,
            },
        }
    }
}

pub struct Recorder {
    writer: BufWriter<File>,
    flush_every: usize,
    pending_since_flush: usize,
}

impl Recorder {
    pub fn new(path: impl AsRef<Path>, flush_every: usize) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path.as_ref())
            .with_context(|| format!("failed to open output file: {}", path.as_ref().display()))?;
        Ok(Self {
            writer: BufWriter::new(file),
            flush_every: flush_every.max(1),
            pending_since_flush: 0,
        })
    }

    pub fn write_event(&mut self, event: &Event) -> Result<()> {
        write_event_line(&mut self.writer, event)?;
        self.pending_since_flush += 1;
        if self.pending_since_flush >= self.flush_every {
            self.flush()?;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.writer.flush().context("failed to flush recorder")?;
        self.pending_since_flush = 0;
        Ok(())
    }
}

pub struct RecorderWriter {
    sender: mpsc::Sender<EventNoSeq>,
    join_handle: JoinHandle<Result<()>>,
}

impl RecorderWriter {
    pub fn spawn(path: impl AsRef<Path>, flush_every: usize, capacity: usize) -> Result<Self> {
        let path: PathBuf = path.as_ref().to_path_buf();
        let (sender, mut receiver) = mpsc::channel::<EventNoSeq>(capacity.max(1));

        let join_handle = tokio::spawn(async move {
            let mut recorder = Recorder::new(&path, flush_every)?;
            let mut seq_counter: u64 = 0;

            while let Some(event_no_seq) = receiver.recv().await {
                seq_counter += 1;
                let event = event_no_seq.into_event(seq_counter);
                recorder.write_event(&event)?;
            }

            recorder.flush()?;
            Ok(())
        });

        Ok(Self {
            sender,
            join_handle,
        })
    }

    pub fn sender(&self) -> mpsc::Sender<EventNoSeq> {
        self.sender.clone()
    }

    pub async fn shutdown(self) -> Result<()> {
        drop(self.sender);
        self.join_handle
            .await
            .map_err(|err| anyhow!("recorder writer task join error: {err}"))??;
        Ok(())
    }
}

pub fn write_event_line<W: Write>(writer: &mut W, event: &Event) -> Result<()> {
    serde_json::to_writer(&mut *writer, event).context("failed to serialize event")?;
    writer.write_all(b"\n").context("failed to write newline")?;
    Ok(())
}

pub fn read_events(path: impl AsRef<Path>) -> Result<Vec<Event>> {
    let file = File::open(path.as_ref())
        .with_context(|| format!("failed to open input file: {}", path.as_ref().display()))?;
    let reader = BufReader::new(file);
    let mut events = Vec::new();

    for (idx, line) in reader.lines().enumerate() {
        let line = line.with_context(|| format!("failed reading line {}", idx + 1))?;
        if line.trim().is_empty() {
            continue;
        }
        let event = serde_json::from_str::<Event>(&line)
            .with_context(|| format!("invalid event JSON on line {}", idx + 1))?;
        events.push(event);
    }

    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::{read_events, Event, EventNoSeq, Recorder, RecorderWriter};
    use anyhow::Result;
    use tempfile::NamedTempFile;

    #[test]
    fn recorder_writes_and_reads_events() -> Result<()> {
        let out = NamedTempFile::new()?;
        let path = out.path().to_path_buf();

        {
            let mut recorder = Recorder::new(&path, 1)?;
            recorder.write_event(&Event::WsConnected { seq: 1, ts: 1 })?;
            recorder.write_event(&Event::WsDisconnected {
                seq: 2,
                ts: 2,
                reason: "test".to_string(),
            })?;
            recorder.flush()?;
        }

        let events = read_events(&path)?;
        assert_eq!(events.len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn recorder_writer_assigns_monotonic_sequence() -> Result<()> {
        let out = NamedTempFile::new()?;
        let path = out.path().to_path_buf();
        let writer = RecorderWriter::spawn(&path, 1, 16)?;
        let tx = writer.sender();

        tx.send(EventNoSeq::WsConnected { ts: 10 }).await?;
        tx.send(EventNoSeq::Warning {
            ts: 11,
            token_id: None,
            message: "warn".to_string(),
        })
        .await?;
        drop(tx);
        writer.shutdown().await?;

        let events = read_events(&path)?;
        assert_eq!(events.len(), 2);

        match &events[0] {
            Event::WsConnected { seq, .. } => assert_eq!(*seq, 1),
            other => panic!("unexpected event: {other:?}"),
        }
        match &events[1] {
            Event::Warning { seq, .. } => assert_eq!(*seq, 2),
            other => panic!("unexpected event: {other:?}"),
        }

        Ok(())
    }
}
