use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::BufWriter;
use std::path::Path;

use anyhow::{Context, Result};
use orderbook::OrderBook;
use recorder::{read_events, write_event_line, Event};

#[derive(Clone, Debug, Default)]
pub struct ReplayStats {
    pub input_events: usize,
    pub snapshot_events: usize,
    pub delta_events: usize,
    pub metric_events_emitted: usize,
    pub warnings_seen: usize,
}

#[derive(Clone, Debug)]
pub struct ReplayResult {
    pub stats: ReplayStats,
    pub metrics: Vec<Event>,
}

pub fn replay_file<PIn: AsRef<Path>, POut: AsRef<Path>>(
    input: PIn,
    output_metrics: Option<POut>,
) -> Result<ReplayResult> {
    let events = read_events(&input)?;
    let mut stats = ReplayStats {
        input_events: events.len(),
        ..Default::default()
    };

    let has_decoded_book_events = events.iter().any(|event| {
        matches!(
            event,
            Event::BookSnapshotApplied { .. } | Event::BookDeltaApplied { .. }
        )
    });

    let mut books: HashMap<String, OrderBook> = HashMap::new();
    let mut emitted_metrics = Vec::new();

    for event in &events {
        match event {
            Event::BookSnapshotApplied {
                ts,
                seq,
                metrics_seq,
                token_id,
                snapshot,
                ..
            } => {
                stats.snapshot_events += 1;
                let book = books
                    .entry(token_id.clone())
                    .or_insert_with(|| OrderBook::new(token_id.clone()));
                book.apply_snapshot(snapshot);
                emitted_metrics.push(make_metrics_event(
                    *ts,
                    (*metrics_seq).unwrap_or(*seq),
                    token_id,
                    book,
                ));
            }
            Event::BookDeltaApplied {
                ts,
                seq,
                metrics_seq,
                token_id,
                delta,
                ..
            } => {
                stats.delta_events += 1;
                let book = books
                    .entry(token_id.clone())
                    .or_insert_with(|| OrderBook::new(token_id.clone()));
                book.apply_delta(delta);
                emitted_metrics.push(make_metrics_event(
                    *ts,
                    (*metrics_seq).unwrap_or(*seq),
                    token_id,
                    book,
                ));
            }
            Event::WsMessageRaw { ts, seq, text_json } if !has_decoded_book_events => {
                if let Some(metric) = apply_raw_market_message(*ts, *seq, text_json, &mut books) {
                    emitted_metrics.extend(metric);
                }
            }
            Event::Warning { .. } => {
                stats.warnings_seen += 1;
            }
            _ => {}
        }
    }

    stats.metric_events_emitted = emitted_metrics.len();

    if let Some(path) = output_metrics {
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path.as_ref())
            .with_context(|| {
                format!("failed to open replay output: {}", path.as_ref().display())
            })?;
        let mut writer = BufWriter::new(file);
        for event in &emitted_metrics {
            write_event_line(&mut writer, event)?;
        }
    }

    Ok(ReplayResult {
        stats,
        metrics: emitted_metrics,
    })
}

fn apply_raw_market_message(
    ts: u64,
    seq: u64,
    text_json: &str,
    books: &mut HashMap<String, OrderBook>,
) -> Option<Vec<Event>> {
    let parsed = pm_ws::parse_market_message(text_json);
    match parsed {
        pm_ws::ParsedMarketMessage::BookSnapshot { snapshot, .. } => {
            let token_id = snapshot.token_id.clone();
            let book = books
                .entry(token_id.clone())
                .or_insert_with(|| OrderBook::new(token_id.clone()));
            book.apply_snapshot(&snapshot);
            Some(vec![make_metrics_event(ts, seq, &token_id, book)])
        }
        pm_ws::ParsedMarketMessage::BookDeltas { deltas, .. } => {
            let mut metrics = Vec::new();
            for batch in deltas {
                let token_id = batch.token_id.clone();
                let book = books
                    .entry(token_id.clone())
                    .or_insert_with(|| OrderBook::new(token_id.clone()));
                book.apply_delta(&batch);
                metrics.push(make_metrics_event(ts, seq, &token_id, book));
            }
            Some(metrics)
        }
        _ => None,
    }
}

fn make_metrics_event(ts: u64, seq: u64, token_id: &str, book: &OrderBook) -> Event {
    Event::Metrics {
        ts,
        seq,
        token_id: token_id.to_string(),
        best_bid: book.best_bid(),
        best_ask: book.best_ask(),
        midpoint: book.midpoint(),
        spread: book.spread(),
        microprice: book.microprice(),
        imbalance: book.imbalance(5),
        depth_top_5: book.depth_top_n(5),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use anyhow::Result;
    use recorder::{read_events, Event};
    use rust_decimal::Decimal;

    use crate::replay_file;

    fn fixture_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/sample_log.ndjson")
    }

    fn approx_eq_decimal(a: Option<Decimal>, b: Option<Decimal>) -> bool {
        match (a, b) {
            (Some(x), Some(y)) => {
                let dx = x.to_string().parse::<f64>().unwrap_or(0.0);
                let dy = y.to_string().parse::<f64>().unwrap_or(0.0);
                (dx - dy).abs() < 1e-12
            }
            (None, None) => true,
            _ => false,
        }
    }

    #[test]
    fn replay_reconstructs_expected_best_bid_ask_sequence() -> Result<()> {
        let result = replay_file(fixture_path(), None::<&str>)?;

        let mut yes_metrics = result.metrics.iter().filter_map(|event| match event {
            Event::Metrics {
                token_id,
                best_bid,
                best_ask,
                ..
            } if token_id == "yes_token" => Some((best_bid.clone(), best_ask.clone())),
            _ => None,
        });

        let first = yes_metrics.next().expect("first yes metric");
        assert_eq!(first.0.expect("bid").price.to_string(), "0.44");
        assert_eq!(first.1.expect("ask").price.to_string(), "0.46");

        let second = yes_metrics.next().expect("second yes metric");
        assert_eq!(second.0.expect("bid").price.to_string(), "0.45");
        assert_eq!(second.1.expect("ask").price.to_string(), "0.46");

        Ok(())
    }

    #[test]
    fn replay_metrics_match_recorded_metrics_from_fixture() -> Result<()> {
        let fixture_events = read_events(fixture_path())?;
        let recorded_metrics: Vec<Event> = fixture_events
            .into_iter()
            .filter(|event| matches!(event, Event::Metrics { .. }))
            .collect();

        let replayed = replay_file(fixture_path(), None::<&str>)?;
        assert_eq!(replayed.metrics.len(), recorded_metrics.len());

        for (replayed_event, recorded_event) in replayed.metrics.iter().zip(recorded_metrics.iter())
        {
            match (replayed_event, recorded_event) {
                (
                    Event::Metrics {
                        seq: seq_a,
                        token_id: token_a,
                        midpoint: midpoint_a,
                        spread: spread_a,
                        microprice: microprice_a,
                        imbalance: imbalance_a,
                        ..
                    },
                    Event::Metrics {
                        seq: seq_b,
                        token_id: token_b,
                        midpoint: midpoint_b,
                        spread: spread_b,
                        microprice: microprice_b,
                        imbalance: imbalance_b,
                        ..
                    },
                ) => {
                    assert_eq!(seq_a, seq_b);
                    assert_eq!(token_a, token_b);
                    assert!(approx_eq_decimal(*midpoint_a, *midpoint_b));
                    assert!(approx_eq_decimal(*spread_a, *spread_b));
                    assert!(approx_eq_decimal(*microprice_a, *microprice_b));
                    assert!(approx_eq_decimal(*imbalance_a, *imbalance_b));
                }
                _ => panic!("expected metrics events"),
            }
        }

        Ok(())
    }
}
