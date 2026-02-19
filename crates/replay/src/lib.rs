use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io::BufWriter;
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use orderbook::OrderBook;
use recorder::{read_events, write_event_line, Event};
use refdata::{RefPriceStore, RefPriceTick};

#[derive(Clone, Debug, Default)]
pub struct ReplayStats {
    pub input_events: usize,
    pub snapshot_events: usize,
    pub delta_events: usize,
    pub metric_events_emitted: usize,
    pub warnings_seen: usize,
    pub ref_ticks_seen: usize,
    pub ref_latency_verified: usize,
    pub ref_features_verified: usize,
}

#[derive(Clone, Debug)]
pub struct ReplayResult {
    pub stats: ReplayStats,
    pub metrics: Vec<Event>,
    pub last_ref_prices: HashMap<(String, String), f64>,
}

pub fn replay_file<PIn: AsRef<Path>, POut: AsRef<Path>>(
    input: PIn,
    output_metrics: Option<POut>,
) -> Result<ReplayResult> {
    replay_file_with_options(input, output_metrics, false)
}

pub fn replay_file_with_options<PIn: AsRef<Path>, POut: AsRef<Path>>(
    input: PIn,
    output_metrics: Option<POut>,
    verify_ref: bool,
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

    let has_ref_latency_events = events
        .iter()
        .any(|event| matches!(event, Event::RefLatency { .. }));
    let has_ref_features_events = events
        .iter()
        .any(|event| matches!(event, Event::RefFeatures { .. }));

    let mut books: HashMap<String, OrderBook> = HashMap::new();
    let mut emitted_metrics = Vec::new();

    let mut ref_store = RefPriceStore::default();
    let mut expected_latency: HashMap<(String, String, i64), VecDeque<refdata::RefLatency>> =
        HashMap::new();
    let mut expected_features: HashMap<(String, String, i64), VecDeque<refdata::RefFeatures>> =
        HashMap::new();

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
            Event::RefPriceTick {
                ts_recv_ms,
                source,
                symbol,
                payload_ts_ms,
                value,
                ..
            } => {
                stats.ref_ticks_seen += 1;
                let tick = RefPriceTick {
                    ts_recv_ms: *ts_recv_ms,
                    source: source.clone(),
                    symbol: symbol.clone(),
                    payload_ts_ms: *payload_ts_ms,
                    value: *value,
                };
                let derived = ref_store.on_tick(&tick);
                let key = (source.clone(), symbol.clone(), *ts_recv_ms);

                expected_latency
                    .entry(key.clone())
                    .or_default()
                    .push_back(derived.latency);
                expected_features
                    .entry(key)
                    .or_default()
                    .push_back(derived.features);
            }
            Event::RefLatency {
                ts_recv_ms,
                source,
                symbol,
                source_delay_ms,
                ..
            } if verify_ref && has_ref_latency_events => {
                let key = (source.clone(), symbol.clone(), *ts_recv_ms);
                let Some(queue) = expected_latency.get_mut(&key) else {
                    return Err(anyhow!(
                        "verify-ref failed: no expected latency for {source}/{symbol} at {ts_recv_ms}"
                    ));
                };
                let Some(expected) = queue.pop_front() else {
                    return Err(anyhow!(
                        "verify-ref failed: missing expected latency queue entry for {source}/{symbol} at {ts_recv_ms}"
                    ));
                };
                if expected.source_delay_ms != *source_delay_ms {
                    return Err(anyhow!(
                        "verify-ref failed: latency mismatch for {source}/{symbol} at {ts_recv_ms}: expected {}, got {}",
                        expected.source_delay_ms,
                        source_delay_ms
                    ));
                }
                stats.ref_latency_verified += 1;
            }
            Event::RefFeatures {
                ts_recv_ms,
                source,
                symbol,
                ret_1s,
                ret_5s,
                ewma_ret,
                rv_10s,
                ..
            } if verify_ref && has_ref_features_events => {
                let key = (source.clone(), symbol.clone(), *ts_recv_ms);
                let Some(queue) = expected_features.get_mut(&key) else {
                    return Err(anyhow!(
                        "verify-ref failed: no expected features for {source}/{symbol} at {ts_recv_ms}"
                    ));
                };
                let Some(expected) = queue.pop_front() else {
                    return Err(anyhow!(
                        "verify-ref failed: missing expected features queue entry for {source}/{symbol} at {ts_recv_ms}"
                    ));
                };

                if !opt_f64_eq(expected.ret_1s, *ret_1s, 1e-10)
                    || !opt_f64_eq(expected.ret_5s, *ret_5s, 1e-10)
                    || !opt_f64_eq(expected.ewma_ret, *ewma_ret, 1e-10)
                    || !opt_f64_eq(expected.rv_10s, *rv_10s, 1e-10)
                {
                    return Err(anyhow!(
                        "verify-ref failed: feature mismatch for {source}/{symbol} at {ts_recv_ms}"
                    ));
                }
                stats.ref_features_verified += 1;
            }
            Event::Warning { .. } => {
                stats.warnings_seen += 1;
            }
            _ => {}
        }
    }

    if verify_ref && has_ref_latency_events {
        let leftovers = expected_latency.values().map(|q| q.len()).sum::<usize>();
        if leftovers > 0 {
            return Err(anyhow!(
                "verify-ref failed: {leftovers} expected latency events were never matched"
            ));
        }
    }

    if verify_ref && has_ref_features_events {
        let leftovers = expected_features.values().map(|q| q.len()).sum::<usize>();
        if leftovers > 0 {
            return Err(anyhow!(
                "verify-ref failed: {leftovers} expected feature events were never matched"
            ));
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
        last_ref_prices: ref_store.last_prices().clone(),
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
        seq,
        ts,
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

fn opt_f64_eq(lhs: Option<f64>, rhs: Option<f64>, eps: f64) -> bool {
    match (lhs, rhs) {
        (Some(a), Some(b)) => (a - b).abs() <= eps,
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use anyhow::Result;
    use recorder::{read_events, Event};
    use rust_decimal::Decimal;

    use crate::{replay_file, replay_file_with_options};

    fn fixture_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/sample_log.ndjson")
    }

    fn combined_fixture_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/combined.ndjson")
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

    #[test]
    fn replay_verify_ref_passes_on_combined_fixture() -> Result<()> {
        let replayed = replay_file_with_options(combined_fixture_path(), None::<&str>, true)?;
        assert!(replayed
            .last_ref_prices
            .contains_key(&("rtds_binance".to_string(), "ethusdt".to_string())));
        assert!(replayed
            .last_ref_prices
            .contains_key(&("coinbase_ws_feed".to_string(), "ETH-USD".to_string())));
        Ok(())
    }
}
