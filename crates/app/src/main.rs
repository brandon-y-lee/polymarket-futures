mod market_resolver;

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use clap::{Args, Parser, Subcommand};
use market_resolver::{MarketResolver, ResolvedMarket, ResolverConfig};
use orderbook::{BookDeltaBatch, BookSnapshot, OrderBook};
use recorder::{read_events, Event, Recorder};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "pm_book_recorder",
    version,
    about = "Polymarket CLOB market data recorder/replayer"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Record(RecordArgs),
    Replay(ReplayArgs),
    Stats(StatsArgs),
}

#[derive(Debug, Args)]
struct RecordArgs {
    #[arg(long, env = "PM_WS_URL")]
    ws_url: Option<String>,

    #[arg(long, env = "YES_TOKEN_ID")]
    yes_token: Option<String>,

    #[arg(long, env = "NO_TOKEN_ID")]
    no_token: Option<String>,

    #[arg(long, env = "OUT_FILE")]
    out: Option<PathBuf>,

    #[arg(long, env = "GAMMA_API_URL")]
    gamma_url: Option<String>,

    #[arg(long, env = "MARKET_SLUG")]
    market_slug: Option<String>,

    #[arg(long, env = "MARKET_QUERY")]
    market_query: Option<String>,

    #[arg(long, env = "RESOLVER_REFRESH_SECS")]
    resolver_refresh_secs: Option<u64>,

    #[arg(long, env = "RESOLVER_LIMIT")]
    resolver_limit: Option<usize>,
}

#[derive(Debug, Args)]
struct ReplayArgs {
    #[arg(long = "in")]
    input: PathBuf,

    #[arg(long = "out")]
    out: PathBuf,
}

#[derive(Debug, Args)]
struct StatsArgs {
    #[arg(long = "in")]
    input: PathBuf,
}

#[derive(Debug, Default, Deserialize)]
struct EnvSettings {
    pm_ws_url: Option<String>,
    yes_token_id: Option<String>,
    no_token_id: Option<String>,
    out_file: Option<String>,
    gamma_api_url: Option<String>,
    market_slug: Option<String>,
    market_query: Option<String>,
    resolver_refresh_secs: Option<u64>,
    resolver_limit: Option<usize>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Record(args) => record_cmd(args).await,
        Commands::Replay(args) => replay_cmd(args),
        Commands::Stats(args) => stats_cmd(args),
    }
}

async fn record_cmd(args: RecordArgs) -> Result<()> {
    let settings = load_env_settings()?;

    let ws_url = args
        .ws_url
        .or(settings.pm_ws_url)
        .unwrap_or_else(|| "wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string());
    let out = args
        .out
        .or_else(|| settings.out_file.map(PathBuf::from))
        .ok_or_else(|| anyhow!("missing output file (--out or OUT_FILE)"))?;

    let gamma_url = args
        .gamma_url
        .or(settings.gamma_api_url)
        .unwrap_or_else(|| "https://gamma-api.polymarket.com".to_string());
    let market_slug = args.market_slug.or(settings.market_slug);
    let market_query = args.market_query.or(settings.market_query);
    let resolver_refresh_secs = args
        .resolver_refresh_secs
        .or(settings.resolver_refresh_secs)
        .unwrap_or(30)
        .max(5);
    let resolver_limit = args
        .resolver_limit
        .or(settings.resolver_limit)
        .unwrap_or(200)
        .max(1);

    let yes_token = args.yes_token.or(settings.yes_token_id);
    let no_token = args.no_token.or(settings.no_token_id);

    let mut recorder = Recorder::new(&out, 64)?;
    let mut seq_counter: u64 = 0;

    let resolver = if market_slug.is_some() || market_query.is_some() {
        Some(MarketResolver::new(ResolverConfig {
            gamma_url,
            market_slug,
            market_query,
            limit: resolver_limit,
        })?)
    } else {
        None
    };

    let mut current_market = if let Some(resolver) = &resolver {
        let resolved = resolver
            .resolve()
            .await
            .context("failed to resolve initial market tokens")?;
        recorder.write_event(&Event::MarketResolved {
            ts: now_ms(),
            source: "gamma_resolver".to_string(),
            market_id: resolved.market_id.clone(),
            market_slug: resolved.slug.clone(),
            question: resolved.question.clone(),
            yes_token_id: resolved.yes_token_id.clone(),
            no_token_id: resolved.no_token_id.clone(),
        })?;
        resolved
    } else {
        let yes = yes_token
            .ok_or_else(|| anyhow!("missing yes token id (--yes-token or YES_TOKEN_ID)"))?;
        let no =
            no_token.ok_or_else(|| anyhow!("missing no token id (--no-token or NO_TOKEN_ID)"))?;

        let resolved = ResolvedMarket {
            market_id: None,
            slug: None,
            question: Some("manual-static-market".to_string()),
            yes_token_id: yes,
            no_token_id: no,
            end_date: None,
        };
        recorder.write_event(&Event::MarketResolved {
            ts: now_ms(),
            source: "manual_tokens".to_string(),
            market_id: resolved.market_id.clone(),
            market_slug: resolved.slug.clone(),
            question: resolved.question.clone(),
            yes_token_id: resolved.yes_token_id.clone(),
            no_token_id: resolved.no_token_id.clone(),
        })?;
        resolved
    };

    info!(
        ws_url = %ws_url,
        yes_token = %current_market.yes_token_id,
        no_token = %current_market.no_token_id,
        out = %out.display(),
        "starting recorder"
    );

    let (tx, mut rx) = mpsc::channel(1024);
    let mut ws_task = spawn_ws_client(&ws_url, &current_market, tx.clone());

    let mut books: HashMap<String, OrderBook> = HashMap::new();
    let mut last_source_sequences: HashMap<String, u64> = HashMap::new();

    let mut refresh_ticker = resolver
        .as_ref()
        .map(|_| tokio::time::interval(Duration::from_secs(resolver_refresh_secs)));
    if let Some(ticker) = &mut refresh_ticker {
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticker.tick().await;
    }

    loop {
        if resolver.is_some() {
            tokio::select! {
                maybe_event = rx.recv() => {
                    if !handle_client_event(
                        maybe_event,
                        &mut books,
                        &mut last_source_sequences,
                        &mut seq_counter,
                        &mut recorder,
                    )? {
                        break;
                    }
                }
                _ = refresh_ticker.as_mut().expect("ticker exists").tick() => {
                    if let Some(resolver) = &resolver {
                        match resolver.resolve().await {
                            Ok(next_market) => {
                                if current_market.token_pair_changed(&next_market) {
                                    let ts = now_ms();
                                    recorder.write_event(&Event::MarketRolled {
                                        ts,
                                        reason: "token ids changed".to_string(),
                                        prev_market_slug: current_market.slug.clone(),
                                        next_market_slug: next_market.slug.clone(),
                                        prev_yes_token_id: current_market.yes_token_id.clone(),
                                        prev_no_token_id: current_market.no_token_id.clone(),
                                        yes_token_id: next_market.yes_token_id.clone(),
                                        no_token_id: next_market.no_token_id.clone(),
                                    })?;
                                    recorder.write_event(&Event::WsDisconnected {
                                        ts,
                                        reason: "market roll token refresh".to_string(),
                                    })?;

                                    books.clear();
                                    last_source_sequences.clear();
                                    ws_task.abort();

                                    current_market = next_market;
                                    recorder.write_event(&Event::MarketResolved {
                                        ts,
                                        source: "gamma_resolver_roll".to_string(),
                                        market_id: current_market.market_id.clone(),
                                        market_slug: current_market.slug.clone(),
                                        question: current_market.question.clone(),
                                        yes_token_id: current_market.yes_token_id.clone(),
                                        no_token_id: current_market.no_token_id.clone(),
                                    })?;

                                    ws_task = spawn_ws_client(&ws_url, &current_market, tx.clone());
                                }
                            }
                            Err(err) => {
                                let warning_seq = next_seq(&mut seq_counter);
                                recorder.write_event(&Event::Warning {
                                    ts: now_ms(),
                                    seq: Some(warning_seq),
                                    token_id: None,
                                    message: format!("resolver refresh failed: {err}"),
                                })?;
                            }
                        }
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    info!("received ctrl-c, shutting down recorder");
                    break;
                }
            }
        } else {
            tokio::select! {
                maybe_event = rx.recv() => {
                    if !handle_client_event(
                        maybe_event,
                        &mut books,
                        &mut last_source_sequences,
                        &mut seq_counter,
                        &mut recorder,
                    )? {
                        break;
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    info!("received ctrl-c, shutting down recorder");
                    break;
                }
            }
        }
    }

    recorder.flush()?;
    ws_task.abort();

    Ok(())
}

fn handle_client_event(
    maybe_event: Option<pm_ws::ClientEvent>,
    books: &mut HashMap<String, OrderBook>,
    last_source_sequences: &mut HashMap<String, u64>,
    seq_counter: &mut u64,
    recorder: &mut Recorder,
) -> Result<bool> {
    let Some(event) = maybe_event else {
        return Ok(false);
    };

    match event {
        pm_ws::ClientEvent::Connected { ts_ms, .. } => {
            recorder.write_event(&Event::WsConnected { ts: ts_ms })?;
        }
        pm_ws::ClientEvent::Disconnected { ts_ms, reason } => {
            recorder.write_event(&Event::WsDisconnected { ts: ts_ms, reason })?;
            books.clear();
            last_source_sequences.clear();
        }
        pm_ws::ClientEvent::Message {
            ts_ms,
            raw_text,
            parsed,
        } => {
            let raw_seq = next_seq(seq_counter);
            recorder.write_event(&Event::WsMessageRaw {
                ts: ts_ms,
                seq: raw_seq,
                text_json: raw_text,
            })?;

            match parsed {
                pm_ws::ParsedMarketMessage::BookSnapshot { snapshot, .. } => {
                    process_snapshot(
                        ts_ms,
                        snapshot,
                        books,
                        last_source_sequences,
                        seq_counter,
                        recorder,
                    )?;
                }
                pm_ws::ParsedMarketMessage::BookDeltas { deltas, .. } => {
                    for delta in deltas {
                        process_delta(
                            ts_ms,
                            delta,
                            books,
                            last_source_sequences,
                            seq_counter,
                            recorder,
                        )?;
                    }
                }
                pm_ws::ParsedMarketMessage::InvalidJson { error } => {
                    let warning_seq = next_seq(seq_counter);
                    recorder.write_event(&Event::Warning {
                        ts: ts_ms,
                        seq: Some(warning_seq),
                        token_id: None,
                        message: format!("invalid json payload: {error}"),
                    })?;
                }
                pm_ws::ParsedMarketMessage::Unknown { .. } => {}
            }
        }
    }

    Ok(true)
}

fn spawn_ws_client(
    ws_url: &str,
    market: &ResolvedMarket,
    tx: mpsc::Sender<pm_ws::ClientEvent>,
) -> tokio::task::JoinHandle<()> {
    let client = pm_ws::PolymarketWSClient::new(pm_ws::PolymarketWsConfig::new(
        ws_url.to_string(),
        vec![market.yes_token_id.clone(), market.no_token_id.clone()],
    ));

    tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "ws client exited with error");
        }
    })
}

fn process_snapshot(
    ts_ms: u64,
    snapshot: BookSnapshot,
    books: &mut HashMap<String, OrderBook>,
    last_source_sequences: &mut HashMap<String, u64>,
    seq_counter: &mut u64,
    recorder: &mut Recorder,
) -> Result<()> {
    if let Some(source_seq) = snapshot.sequence {
        last_source_sequences.insert(snapshot.token_id.clone(), source_seq);
    }

    let token_id = snapshot.token_id.clone();
    let book = books
        .entry(token_id.clone())
        .or_insert_with(|| OrderBook::new(token_id.clone()));
    book.apply_snapshot(&snapshot);

    let apply_seq = next_seq(seq_counter);
    let metrics_seq = next_seq(seq_counter);
    recorder.write_event(&Event::BookSnapshotApplied {
        ts: ts_ms,
        seq: apply_seq,
        metrics_seq: Some(metrics_seq),
        token_id: token_id.clone(),
        source_sequence: snapshot.sequence,
        snapshot,
        best_bid: book.best_bid(),
        best_ask: book.best_ask(),
    })?;

    recorder.write_event(&make_metrics_event(ts_ms, metrics_seq, &token_id, book))?;
    Ok(())
}

fn process_delta(
    ts_ms: u64,
    delta: BookDeltaBatch,
    books: &mut HashMap<String, OrderBook>,
    last_source_sequences: &mut HashMap<String, u64>,
    seq_counter: &mut u64,
    recorder: &mut Recorder,
) -> Result<()> {
    maybe_warn_out_of_order(
        ts_ms,
        &delta.token_id,
        delta.sequence,
        last_source_sequences,
        seq_counter,
        recorder,
    )?;

    let token_id = delta.token_id.clone();
    let book = books
        .entry(token_id.clone())
        .or_insert_with(|| OrderBook::new(token_id.clone()));
    book.apply_delta(&delta);

    let apply_seq = next_seq(seq_counter);
    let metrics_seq = next_seq(seq_counter);
    recorder.write_event(&Event::BookDeltaApplied {
        ts: ts_ms,
        seq: apply_seq,
        metrics_seq: Some(metrics_seq),
        token_id: token_id.clone(),
        source_sequence: delta.sequence,
        delta,
        best_bid: book.best_bid(),
        best_ask: book.best_ask(),
    })?;

    recorder.write_event(&make_metrics_event(ts_ms, metrics_seq, &token_id, book))?;
    Ok(())
}

fn maybe_warn_out_of_order(
    ts_ms: u64,
    token_id: &str,
    maybe_sequence: Option<u64>,
    last_source_sequences: &mut HashMap<String, u64>,
    seq_counter: &mut u64,
    recorder: &mut Recorder,
) -> Result<()> {
    let Some(sequence) = maybe_sequence else {
        return Ok(());
    };

    if let Some(prev) = last_source_sequences.get(token_id).copied() {
        if sequence <= prev {
            warn!(token_id, sequence, prev, "out-of-order source sequence");
            let warning_seq = next_seq(seq_counter);
            recorder.write_event(&Event::Warning {
                ts: ts_ms,
                seq: Some(warning_seq),
                token_id: Some(token_id.to_string()),
                message: format!(
                    "out-of-order source sequence: current={sequence}, previous={prev}"
                ),
            })?;
        }
    }

    last_source_sequences.insert(token_id.to_string(), sequence);
    Ok(())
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

fn next_seq(counter: &mut u64) -> u64 {
    *counter += 1;
    *counter
}

fn replay_cmd(args: ReplayArgs) -> Result<()> {
    let result = replay::replay_file(&args.input, Some(&args.out))
        .with_context(|| format!("failed to replay {}", args.input.display()))?;

    println!("replay complete");
    println!("input_events={}", result.stats.input_events);
    println!("snapshot_events={}", result.stats.snapshot_events);
    println!("delta_events={}", result.stats.delta_events);
    println!(
        "metric_events_emitted={}",
        result.stats.metric_events_emitted
    );
    Ok(())
}

fn stats_cmd(args: StatsArgs) -> Result<()> {
    let events = read_events(&args.input)?;

    let mut ws_messages = 0usize;
    let mut reconnects = 0usize;
    let mut market_rolls = 0usize;
    let mut spread_sum = Decimal::ZERO;
    let mut spread_count = 0usize;

    for event in &events {
        match event {
            Event::WsMessageRaw { .. } => ws_messages += 1,
            Event::WsDisconnected { .. } => reconnects += 1,
            Event::MarketRolled { .. } => market_rolls += 1,
            Event::Metrics {
                spread: Some(spread),
                ..
            } => {
                spread_sum += *spread;
                spread_count += 1;
            }
            _ => {}
        }
    }

    let avg_spread = if spread_count > 0 {
        Some(spread_sum / Decimal::from(spread_count as u64))
    } else {
        None
    };

    println!("input_file={}", args.input.display());
    println!("events_total={}", events.len());
    println!("ws_messages={ws_messages}");
    println!("reconnects={reconnects}");
    println!("market_rolls={market_rolls}");
    println!(
        "avg_spread={}",
        avg_spread
            .map(|v| v.to_string())
            .unwrap_or_else(|| "n/a".to_string())
    );

    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

fn load_env_settings() -> Result<EnvSettings> {
    let _ = dotenvy::dotenv();
    let cfg = config::Config::builder()
        .add_source(config::Environment::default())
        .build()
        .context("failed to load environment")?;

    cfg.try_deserialize::<EnvSettings>()
        .map_err(|err| anyhow!("failed to parse environment settings: {err}"))
}
