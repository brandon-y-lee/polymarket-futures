use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result};
use orderbook::{BookDeltaBatch, BookSnapshot, DepthTopN, Level};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    WsConnected {
        ts: u64,
    },
    WsDisconnected {
        ts: u64,
        reason: String,
    },
    WsMessageRaw {
        ts: u64,
        seq: u64,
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
        seq: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        snapshot: BookSnapshot,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    BookDeltaApplied {
        ts: u64,
        seq: u64,
        metrics_seq: Option<u64>,
        token_id: String,
        source_sequence: Option<u64>,
        delta: BookDeltaBatch,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    },
    Metrics {
        ts: u64,
        seq: u64,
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
        seq: Option<u64>,
        token_id: Option<String>,
        message: String,
    },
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
    use super::{read_events, Event, Recorder};
    use anyhow::Result;
    use tempfile::NamedTempFile;

    #[test]
    fn recorder_writes_and_reads_events() -> Result<()> {
        let out = NamedTempFile::new()?;
        let path = out.path().to_path_buf();

        {
            let mut recorder = Recorder::new(&path, 1)?;
            recorder.write_event(&Event::WsConnected { ts: 1 })?;
            recorder.write_event(&Event::WsDisconnected {
                ts: 2,
                reason: "test".to_string(),
            })?;
            recorder.flush()?;
        }

        let events = read_events(&path)?;
        assert_eq!(events.len(), 2);

        Ok(())
    }
}
