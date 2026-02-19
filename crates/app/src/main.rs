mod market_resolver;

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use clap::{Args, Parser, Subcommand};
use market_resolver::{MarketResolver, ResolvedMarket, ResolverConfig};
use orderbook::{BookDeltaBatch, BookSnapshot, OrderBook};
use recorder::{read_events, Event, EventNoSeq, RecorderWriter};
use refdata::{RefPriceStore, RefPriceTick};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "pm_book_recorder",
    version,
    about = "Polymarket CLOB + reference feed market data recorder/replayer"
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
    RtdsSmoke(RtdsSmokeArgs),
    CoinbaseSmoke(CoinbaseSmokeArgs),
}

#[derive(Debug, Args)]
struct RecordArgs {
    #[arg(long = "clob-ws-url", alias = "ws-url", env = "PM_WS_URL")]
    clob_ws_url: Option<String>,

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

    #[arg(long, env = "ENABLE_RTDS", default_value_t = false)]
    enable_rtds: bool,

    #[arg(long, env = "RTDS_URL")]
    rtds_url: Option<String>,

    #[arg(long, env = "RTDS_TOPIC")]
    rtds_topic: Option<String>,

    #[arg(long, env = "RTDS_FILTER")]
    rtds_filter: Option<String>,

    #[arg(long, env = "ENABLE_COINBASE", default_value_t = false)]
    enable_coinbase: bool,

    #[arg(long, env = "COINBASE_URL")]
    coinbase_url: Option<String>,

    #[arg(long, env = "COINBASE_PRODUCTS", value_delimiter = ',')]
    coinbase_products: Vec<String>,

    #[arg(long, env = "COINBASE_CHANNELS", value_delimiter = ',')]
    coinbase_channels: Vec<String>,
}

#[derive(Debug, Args)]
struct ReplayArgs {
    #[arg(long = "in")]
    input: PathBuf,

    #[arg(long = "out")]
    out: Option<PathBuf>,

    #[arg(long, default_value_t = false)]
    verify_ref: bool,
}

#[derive(Debug, Args)]
struct StatsArgs {
    #[arg(long = "in")]
    input: PathBuf,
}

#[derive(Debug, Args)]
struct RtdsSmokeArgs {
    #[arg(long, default_value_t = 10)]
    seconds: u64,

    #[arg(long, default_value = "wss://ws-live-data.polymarket.com")]
    rtds_url: String,

    #[arg(long, default_value = "crypto_prices")]
    rtds_topic: String,

    #[arg(long, default_value = "ethusdt")]
    rtds_filter: String,
}

#[derive(Debug, Args)]
struct CoinbaseSmokeArgs {
    #[arg(long, default_value_t = 10)]
    seconds: u64,

    #[arg(long, default_value = "wss://ws-feed.exchange.coinbase.com")]
    coinbase_url: String,

    #[arg(long, value_delimiter = ',', default_values_t = vec!["ETH-USD".to_string()])]
    coinbase_products: Vec<String>,

    #[arg(long, value_delimiter = ',', default_values_t = vec!["ticker".to_string()])]
    coinbase_channels: Vec<String>,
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
    enable_rtds: Option<bool>,
    rtds_url: Option<String>,
    rtds_topic: Option<String>,
    rtds_filter: Option<String>,
    enable_coinbase: Option<bool>,
    coinbase_url: Option<String>,
    coinbase_products: Option<String>,
    coinbase_channels: Option<String>,
}

#[derive(Debug)]
enum FeedEvent {
    CLOB(pm_ws::ClientEvent),
    RTDS(rtds_ws::ClientEvent),
    Coinbase(coinbase_ws::ClientEvent),
}

struct WSHandle {
    ws_handle: JoinHandle<()>,
    relay_handle: JoinHandle<()>,
}

impl WSHandle {
    fn abort(self) {
        self.ws_handle.abort();
        self.relay_handle.abort();
    }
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
        Commands::RtdsSmoke(args) => rtds_smoke_cmd(args).await,
        Commands::CoinbaseSmoke(args) => coinbase_smoke_cmd(args).await,
    }
}

async fn record_cmd(args: RecordArgs) -> Result<()> {
    let settings = load_env_settings()?;

    let clob_ws_url = args
        .clob_ws_url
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

    let enable_rtds = args.enable_rtds || settings.enable_rtds.unwrap_or(false);
    let rtds_url = args
        .rtds_url
        .or(settings.rtds_url)
        .unwrap_or_else(|| "wss://ws-live-data.polymarket.com".to_string());
    let rtds_topic = args
        .rtds_topic
        .or(settings.rtds_topic)
        .unwrap_or_else(|| "crypto_prices".to_string());
    let rtds_filter = args
        .rtds_filter
        .or(settings.rtds_filter)
        .unwrap_or_else(|| "ethusdt".to_string());

    let enable_coinbase = args.enable_coinbase || settings.enable_coinbase.unwrap_or(false);
    let coinbase_url = args
        .coinbase_url
        .or(settings.coinbase_url)
        .unwrap_or_else(|| "wss://ws-feed.exchange.coinbase.com".to_string());
    let coinbase_products = if !args.coinbase_products.is_empty() {
        args.coinbase_products
    } else {
        parse_csv_or_default(settings.coinbase_products, &["ETH-USD"])
    };
    let coinbase_channels = if !args.coinbase_channels.is_empty() {
        args.coinbase_channels
    } else {
        parse_csv_or_default(settings.coinbase_channels, &["ticker"])
    };

    let yes_token = args.yes_token.or(settings.yes_token_id);
    let no_token = args.no_token.or(settings.no_token_id);

    let recorder_writer = RecorderWriter::spawn(&out, 64, 8192)?;
    let bus_tx = recorder_writer.sender();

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
        emit_event(
            &bus_tx,
            EventNoSeq::MarketResolved {
                ts: now_ms(),
                source: "gamma_resolver".to_string(),
                market_id: resolved.market_id.clone(),
                market_slug: resolved.slug.clone(),
                question: resolved.question.clone(),
                yes_token_id: resolved.yes_token_id.clone(),
                no_token_id: resolved.no_token_id.clone(),
            },
        )
        .await?;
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
        emit_event(
            &bus_tx,
            EventNoSeq::MarketResolved {
                ts: now_ms(),
                source: "manual_tokens".to_string(),
                market_id: resolved.market_id.clone(),
                market_slug: resolved.slug.clone(),
                question: resolved.question.clone(),
                yes_token_id: resolved.yes_token_id.clone(),
                no_token_id: resolved.no_token_id.clone(),
            },
        )
        .await?;
        resolved
    };

    info!(
        clob_ws_url = %clob_ws_url,
        yes_token = %current_market.yes_token_id,
        no_token = %current_market.no_token_id,
        out = %out.display(),
        enable_rtds,
        enable_coinbase,
        "starting recorder"
    );

    let (feed_tx, mut feed_rx) = mpsc::channel::<FeedEvent>(4096);
    let mut clob_handle = spawn_clob_pipeline(&clob_ws_url, &current_market, feed_tx.clone());

    let mut extra_handles: Vec<WSHandle> = Vec::new();

    if enable_rtds {
        let cfg = rtds_ws::RTDSConfig::new(&rtds_url, &rtds_topic, &rtds_filter);
        extra_handles.push(spawn_rtds_pipeline(cfg, feed_tx.clone()));
    }

    if enable_coinbase {
        let cfg = coinbase_ws::CoinbaseWSConfig::new(
            &coinbase_url,
            coinbase_products.clone(),
            coinbase_channels.clone(),
        );
        extra_handles.push(spawn_coinbase_pipeline(cfg, feed_tx.clone()));
    }

    let mut clob_state = CLOBState::default();
    let mut ref_store = RefPriceStore::default();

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
                maybe_feed = feed_rx.recv() => {
                    let Some(feed_event) = maybe_feed else {
                        break;
                    };
                    handle_feed_event(feed_event, &mut clob_state, &mut ref_store, &bus_tx).await?;
                }
                _ = refresh_ticker.as_mut().expect("ticker exists").tick() => {
                    if let Some(resolver) = &resolver {
                        match resolver.resolve().await {
                            Ok(next_market) => {
                                if current_market.token_pair_changed(&next_market) {
                                    let ts = now_ms();
                                    emit_event(
                                        &bus_tx,
                                        EventNoSeq::MarketRolled {
                                            ts,
                                            reason: "token ids changed".to_string(),
                                            prev_market_slug: current_market.slug.clone(),
                                            next_market_slug: next_market.slug.clone(),
                                            prev_yes_token_id: current_market.yes_token_id.clone(),
                                            prev_no_token_id: current_market.no_token_id.clone(),
                                            yes_token_id: next_market.yes_token_id.clone(),
                                            no_token_id: next_market.no_token_id.clone(),
                                        },
                                    ).await?;

                                    emit_event(
                                        &bus_tx,
                                        EventNoSeq::WsDisconnected {
                                            ts,
                                            reason: "market roll token refresh".to_string(),
                                        },
                                    ).await?;

                                    clob_state = CLOBState::default();
                                    clob_handle.abort();

                                    current_market = next_market;
                                    emit_event(
                                        &bus_tx,
                                        EventNoSeq::MarketResolved {
                                            ts,
                                            source: "gamma_resolver_roll".to_string(),
                                            market_id: current_market.market_id.clone(),
                                            market_slug: current_market.slug.clone(),
                                            question: current_market.question.clone(),
                                            yes_token_id: current_market.yes_token_id.clone(),
                                            no_token_id: current_market.no_token_id.clone(),
                                        },
                                    ).await?;

                                    clob_handle = spawn_clob_pipeline(&clob_ws_url, &current_market, feed_tx.clone());
                                }
                            }
                            Err(err) => {
                                emit_event(
                                    &bus_tx,
                                    EventNoSeq::Warning {
                                        ts: now_ms(),
                                        token_id: None,
                                        message: format!("resolver refresh failed: {err}"),
                                    },
                                ).await?;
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
                maybe_feed = feed_rx.recv() => {
                    let Some(feed_event) = maybe_feed else {
                        break;
                    };
                    handle_feed_event(feed_event, &mut clob_state, &mut ref_store, &bus_tx).await?;
                }
                _ = tokio::signal::ctrl_c() => {
                    info!("received ctrl-c, shutting down recorder");
                    break;
                }
            }
        }
    }

    clob_handle.abort();
    for handle in extra_handles {
        handle.abort();
    }

    drop(feed_tx);
    drop(bus_tx);
    recorder_writer.shutdown().await?;

    Ok(())
}

async fn handle_feed_event(
    feed_event: FeedEvent,
    clob_state: &mut CLOBState,
    ref_store: &mut RefPriceStore,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    match feed_event {
        FeedEvent::CLOB(event) => handle_clob_event(event, clob_state, bus_tx).await,
        FeedEvent::RTDS(event) => handle_rtds_event(event, ref_store, bus_tx).await,
        FeedEvent::Coinbase(event) => handle_coinbase_event(event, ref_store, bus_tx).await,
    }
}

#[derive(Default)]
struct CLOBState {
    books: HashMap<String, OrderBook>,
    last_source_sequences: HashMap<String, u64>,
}

async fn handle_clob_event(
    event: pm_ws::ClientEvent,
    state: &mut CLOBState,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    match event {
        pm_ws::ClientEvent::Connected { ts_ms, .. } => {
            emit_event(bus_tx, EventNoSeq::WsConnected { ts: ts_ms }).await?;
        }
        pm_ws::ClientEvent::Disconnected { ts_ms, reason } => {
            emit_event(bus_tx, EventNoSeq::WsDisconnected { ts: ts_ms, reason }).await?;
            state.books.clear();
            state.last_source_sequences.clear();
        }
        pm_ws::ClientEvent::Message {
            ts_ms,
            raw_text,
            parsed,
        } => {
            emit_event(
                bus_tx,
                EventNoSeq::WsMessageRaw {
                    ts: ts_ms,
                    text_json: raw_text,
                },
            )
            .await?;

            match parsed {
                pm_ws::ParsedMarketMessage::BookSnapshot { snapshot, .. } => {
                    process_snapshot(ts_ms, snapshot, state, bus_tx).await?;
                }
                pm_ws::ParsedMarketMessage::BookDeltas { deltas, .. } => {
                    for delta in deltas {
                        process_delta(ts_ms, delta, state, bus_tx).await?;
                    }
                }
                pm_ws::ParsedMarketMessage::InvalidJson { error } => {
                    emit_event(
                        bus_tx,
                        EventNoSeq::Warning {
                            ts: ts_ms,
                            token_id: None,
                            message: format!("invalid json payload: {error}"),
                        },
                    )
                    .await?;
                }
                pm_ws::ParsedMarketMessage::Unknown { .. } => {}
            }
        }
    }

    Ok(())
}

async fn handle_rtds_event(
    event: rtds_ws::ClientEvent,
    ref_store: &mut RefPriceStore,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    match event {
        rtds_ws::ClientEvent::Connected { ts_recv_ms, url } => {
            emit_event(bus_tx, EventNoSeq::RTDSConnected { ts_recv_ms, url }).await?;
        }
        rtds_ws::ClientEvent::Disconnected { ts_recv_ms, reason } => {
            emit_event(bus_tx, EventNoSeq::RTDSDisconnected { ts_recv_ms, reason }).await?;
        }
        rtds_ws::ClientEvent::Reconnected {
            ts_recv_ms,
            attempt,
        } => {
            emit_event(
                bus_tx,
                EventNoSeq::RTDSReconnected {
                    ts_recv_ms,
                    attempt,
                },
            )
            .await?;
        }
        rtds_ws::ClientEvent::Error { ts_recv_ms, error } => {
            emit_event(bus_tx, EventNoSeq::RTDSError { ts_recv_ms, error }).await?;
        }
        rtds_ws::ClientEvent::MessageRaw {
            ts_recv_ms,
            text_json,
        } => {
            emit_event(
                bus_tx,
                EventNoSeq::RTDSMessageRaw {
                    ts_recv_ms,
                    text_json,
                },
            )
            .await?;
        }
        rtds_ws::ClientEvent::Tick { ts_recv_ms, tick } => {
            let ref_tick = RefPriceTick {
                ts_recv_ms,
                source: tick.source.to_string(),
                symbol: tick.symbol.clone(),
                payload_ts_ms: tick.payload_ts_ms,
                value: tick.value,
            };

            emit_event(
                bus_tx,
                EventNoSeq::RefPriceTick {
                    ts_recv_ms: ref_tick.ts_recv_ms,
                    source: ref_tick.source.clone(),
                    symbol: ref_tick.symbol.clone(),
                    payload_ts_ms: ref_tick.payload_ts_ms,
                    value: ref_tick.value,
                },
            )
            .await?;

            let derived = ref_store.on_tick(&ref_tick);
            emit_event(
                bus_tx,
                EventNoSeq::RefLatency {
                    ts_recv_ms: derived.latency.ts_recv_ms,
                    source: derived.latency.source,
                    symbol: derived.latency.symbol,
                    source_delay_ms: derived.latency.source_delay_ms,
                },
            )
            .await?;
            emit_event(
                bus_tx,
                EventNoSeq::RefFeatures {
                    ts_recv_ms: derived.features.ts_recv_ms,
                    source: derived.features.source,
                    symbol: derived.features.symbol,
                    ret_1s: derived.features.ret_1s,
                    ret_5s: derived.features.ret_5s,
                    ewma_ret: derived.features.ewma_ret,
                    rv_10s: derived.features.rv_10s,
                },
            )
            .await?;
        }
    }

    Ok(())
}

async fn handle_coinbase_event(
    event: coinbase_ws::ClientEvent,
    ref_store: &mut RefPriceStore,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    match event {
        coinbase_ws::ClientEvent::Connected { ts_recv_ms, url } => {
            emit_event(bus_tx, EventNoSeq::CoinbaseConnected { ts_recv_ms, url }).await?;
        }
        coinbase_ws::ClientEvent::Disconnected { ts_recv_ms, reason } => {
            emit_event(
                bus_tx,
                EventNoSeq::CoinbaseDisconnected { ts_recv_ms, reason },
            )
            .await?;
        }
        coinbase_ws::ClientEvent::Reconnected {
            ts_recv_ms,
            attempt,
        } => {
            emit_event(
                bus_tx,
                EventNoSeq::CoinbaseReconnected {
                    ts_recv_ms,
                    attempt,
                },
            )
            .await?;
        }
        coinbase_ws::ClientEvent::Error { ts_recv_ms, error } => {
            emit_event(bus_tx, EventNoSeq::CoinbaseError { ts_recv_ms, error }).await?;
        }
        coinbase_ws::ClientEvent::MessageRaw {
            ts_recv_ms,
            text_json,
        } => {
            emit_event(
                bus_tx,
                EventNoSeq::CoinbaseMessageRaw {
                    ts_recv_ms,
                    text_json,
                },
            )
            .await?;
        }
        coinbase_ws::ClientEvent::Tick { ts_recv_ms, tick } => {
            let ref_tick = RefPriceTick {
                ts_recv_ms,
                source: tick.source.to_string(),
                symbol: tick.symbol.clone(),
                payload_ts_ms: tick.payload_ts_ms,
                value: tick.value,
            };

            emit_event(
                bus_tx,
                EventNoSeq::RefPriceTick {
                    ts_recv_ms: ref_tick.ts_recv_ms,
                    source: ref_tick.source.clone(),
                    symbol: ref_tick.symbol.clone(),
                    payload_ts_ms: ref_tick.payload_ts_ms,
                    value: ref_tick.value,
                },
            )
            .await?;

            let derived = ref_store.on_tick(&ref_tick);
            emit_event(
                bus_tx,
                EventNoSeq::RefLatency {
                    ts_recv_ms: derived.latency.ts_recv_ms,
                    source: derived.latency.source,
                    symbol: derived.latency.symbol,
                    source_delay_ms: derived.latency.source_delay_ms,
                },
            )
            .await?;
            emit_event(
                bus_tx,
                EventNoSeq::RefFeatures {
                    ts_recv_ms: derived.features.ts_recv_ms,
                    source: derived.features.source,
                    symbol: derived.features.symbol,
                    ret_1s: derived.features.ret_1s,
                    ret_5s: derived.features.ret_5s,
                    ewma_ret: derived.features.ewma_ret,
                    rv_10s: derived.features.rv_10s,
                },
            )
            .await?;
        }
    }

    Ok(())
}

async fn process_snapshot(
    ts_ms: u64,
    snapshot: BookSnapshot,
    state: &mut CLOBState,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    if let Some(source_seq) = snapshot.sequence {
        state
            .last_source_sequences
            .insert(snapshot.token_id.clone(), source_seq);
    }

    let token_id = snapshot.token_id.clone();
    let book = state
        .books
        .entry(token_id.clone())
        .or_insert_with(|| OrderBook::new(token_id.clone()));
    book.apply_snapshot(&snapshot);

    emit_event(
        bus_tx,
        EventNoSeq::BookSnapshotApplied {
            ts: ts_ms,
            metrics_seq: None,
            token_id: token_id.clone(),
            source_sequence: snapshot.sequence,
            snapshot,
            best_bid: book.best_bid(),
            best_ask: book.best_ask(),
        },
    )
    .await?;

    emit_event(bus_tx, make_metrics_event(ts_ms, &token_id, book)).await?;
    Ok(())
}

async fn process_delta(
    ts_ms: u64,
    delta: BookDeltaBatch,
    state: &mut CLOBState,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    maybe_warn_out_of_order(
        ts_ms,
        &delta.token_id,
        delta.sequence,
        &mut state.last_source_sequences,
        bus_tx,
    )
    .await?;

    let token_id = delta.token_id.clone();
    let book = state
        .books
        .entry(token_id.clone())
        .or_insert_with(|| OrderBook::new(token_id.clone()));
    book.apply_delta(&delta);

    emit_event(
        bus_tx,
        EventNoSeq::BookDeltaApplied {
            ts: ts_ms,
            metrics_seq: None,
            token_id: token_id.clone(),
            source_sequence: delta.sequence,
            delta,
            best_bid: book.best_bid(),
            best_ask: book.best_ask(),
        },
    )
    .await?;

    emit_event(bus_tx, make_metrics_event(ts_ms, &token_id, book)).await?;
    Ok(())
}

async fn maybe_warn_out_of_order(
    ts_ms: u64,
    token_id: &str,
    maybe_sequence: Option<u64>,
    last_source_sequences: &mut HashMap<String, u64>,
    bus_tx: &mpsc::Sender<EventNoSeq>,
) -> Result<()> {
    let Some(sequence) = maybe_sequence else {
        return Ok(());
    };

    if let Some(prev) = last_source_sequences.get(token_id).copied() {
        if sequence <= prev {
            warn!(token_id, sequence, prev, "out-of-order source sequence");
            emit_event(
                bus_tx,
                EventNoSeq::Warning {
                    ts: ts_ms,
                    token_id: Some(token_id.to_string()),
                    message: format!(
                        "out-of-order source sequence: current={sequence}, previous={prev}"
                    ),
                },
            )
            .await?;
        }
    }

    last_source_sequences.insert(token_id.to_string(), sequence);
    Ok(())
}

fn make_metrics_event(ts: u64, token_id: &str, book: &OrderBook) -> EventNoSeq {
    EventNoSeq::Metrics {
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

async fn emit_event(bus_tx: &mpsc::Sender<EventNoSeq>, event: EventNoSeq) -> Result<()> {
    bus_tx
        .send(event)
        .await
        .map_err(|_| anyhow!("event bus receiver dropped"))
}

fn spawn_clob_pipeline(
    ws_url: &str,
    market: &ResolvedMarket,
    feed_tx: mpsc::Sender<FeedEvent>,
) -> WSHandle {
    let (tx, mut rx) = mpsc::channel::<pm_ws::ClientEvent>(1024);
    let client = pm_ws::PolymarketWSClient::new(pm_ws::PolymarketWsConfig::new(
        ws_url.to_string(),
        vec![market.yes_token_id.clone(), market.no_token_id.clone()],
    ));

    let ws_handle = tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "ws client exited with error");
        }
    });

    let relay_handle = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            if feed_tx.send(FeedEvent::CLOB(event)).await.is_err() {
                break;
            }
        }
    });

    WSHandle {
        ws_handle,
        relay_handle,
    }
}

fn spawn_rtds_pipeline(config: rtds_ws::RTDSConfig, feed_tx: mpsc::Sender<FeedEvent>) -> WSHandle {
    let (tx, mut rx) = mpsc::channel::<rtds_ws::ClientEvent>(1024);
    let client = rtds_ws::RTDSClient::new(config);

    let ws_handle = tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "rtds ws client exited with error");
        }
    });

    let relay_handle = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            if feed_tx.send(FeedEvent::RTDS(event)).await.is_err() {
                break;
            }
        }
    });

    WSHandle {
        ws_handle,
        relay_handle,
    }
}

fn spawn_coinbase_pipeline(
    config: coinbase_ws::CoinbaseWSConfig,
    feed_tx: mpsc::Sender<FeedEvent>,
) -> WSHandle {
    let (tx, mut rx) = mpsc::channel::<coinbase_ws::ClientEvent>(1024);
    let client = coinbase_ws::CoinbaseWSClient::new(config);

    let ws_handle = tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "coinbase ws client exited with error");
        }
    });

    let relay_handle = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            if feed_tx.send(FeedEvent::Coinbase(event)).await.is_err() {
                break;
            }
        }
    });

    WSHandle {
        ws_handle,
        relay_handle,
    }
}

async fn rtds_smoke_cmd(args: RtdsSmokeArgs) -> Result<()> {
    let config = rtds_ws::RTDSConfig::new(args.rtds_url, args.rtds_topic, args.rtds_filter);
    let (tx, mut rx) = mpsc::channel(1024);
    let client = rtds_ws::RTDSClient::new(config);

    let task = tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "rtds smoke client exited with error");
        }
    });

    let mut printed = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(args.seconds.max(1));

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let timeout = deadline - now;

        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(rtds_ws::ClientEvent::Tick { ts_recv_ms, tick })) => {
                println!(
                    "rtds_tick ts_recv_ms={} symbol={} payload_ts_ms={} value={}",
                    ts_recv_ms, tick.symbol, tick.payload_ts_ms, tick.value
                );
                printed += 1;
                if printed >= 5 {
                    break;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break,
        }
    }

    task.abort();
    println!("ticks_printed={printed}");
    Ok(())
}

async fn coinbase_smoke_cmd(args: CoinbaseSmokeArgs) -> Result<()> {
    let config = coinbase_ws::CoinbaseWSConfig::new(
        args.coinbase_url,
        args.coinbase_products,
        args.coinbase_channels,
    );
    let (tx, mut rx) = mpsc::channel(1024);
    let client = coinbase_ws::CoinbaseWSClient::new(config);

    let task = tokio::spawn(async move {
        if let Err(err) = client.run(tx).await {
            warn!(error = %err, "coinbase smoke client exited with error");
        }
    });

    let mut printed = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(args.seconds.max(1));

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let timeout = deadline - now;

        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(coinbase_ws::ClientEvent::Tick { ts_recv_ms, tick })) => {
                println!(
                    "coinbase_tick ts_recv_ms={} symbol={} payload_ts_ms={} value={}",
                    ts_recv_ms, tick.symbol, tick.payload_ts_ms, tick.value
                );
                printed += 1;
                if printed >= 5 {
                    break;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break,
        }
    }

    task.abort();
    println!("ticks_printed={printed}");
    Ok(())
}

fn replay_cmd(args: ReplayArgs) -> Result<()> {
    let result =
        replay::replay_file_with_options(&args.input, args.out.as_deref(), args.verify_ref)
            .with_context(|| format!("failed to replay {}", args.input.display()))?;

    println!("replay complete");
    println!("input_events={}", result.stats.input_events);
    println!("snapshot_events={}", result.stats.snapshot_events);
    println!("delta_events={}", result.stats.delta_events);
    println!(
        "metric_events_emitted={}",
        result.stats.metric_events_emitted
    );
    println!("ref_ticks_seen={}", result.stats.ref_ticks_seen);
    if args.verify_ref {
        println!("ref_latency_verified={}", result.stats.ref_latency_verified);
        println!(
            "ref_features_verified={}",
            result.stats.ref_features_verified
        );
    }
    for ((source, symbol), value) in result.last_ref_prices {
        println!(
            "last_ref_price source={} symbol={} value={}",
            source, symbol, value
        );
    }

    Ok(())
}

fn stats_cmd(args: StatsArgs) -> Result<()> {
    let events = read_events(&args.input)?;

    let mut counts: HashMap<&'static str, usize> = HashMap::new();
    let mut spread_sum = Decimal::ZERO;
    let mut spread_count = 0usize;

    let mut last_tick_by_source: HashMap<String, (String, f64, i64, i64)> = HashMap::new();
    let mut latency_by_source: HashMap<String, Vec<i64>> = HashMap::new();
    let mut computed_delay_by_source: HashMap<String, Vec<i64>> = HashMap::new();
    let mut has_latency_events = false;

    for event in &events {
        *counts.entry(event_name(event)).or_default() += 1;

        match event {
            Event::Metrics {
                spread: Some(spread),
                ..
            } => {
                spread_sum += *spread;
                spread_count += 1;
            }
            Event::RefPriceTick {
                source,
                symbol,
                value,
                payload_ts_ms,
                ts_recv_ms,
                ..
            } => {
                last_tick_by_source.insert(
                    source.clone(),
                    (symbol.clone(), *value, *payload_ts_ms, *ts_recv_ms),
                );
                computed_delay_by_source
                    .entry(source.clone())
                    .or_default()
                    .push(*ts_recv_ms - *payload_ts_ms);
            }
            Event::RefLatency {
                source,
                source_delay_ms,
                ..
            } => {
                has_latency_events = true;
                latency_by_source
                    .entry(source.clone())
                    .or_default()
                    .push(*source_delay_ms);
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

    let mut count_keys = counts.keys().copied().collect::<Vec<_>>();
    count_keys.sort_unstable();
    for key in count_keys {
        println!("event_count[{key}]={}", counts[key]);
    }

    let mut source_keys = last_tick_by_source.keys().cloned().collect::<Vec<_>>();
    source_keys.sort_unstable();
    for source in source_keys {
        if let Some((symbol, value, payload_ts_ms, ts_recv_ms)) = last_tick_by_source.get(&source) {
            println!(
                "last_tick[source={}] symbol={} value={} payload_ts_ms={} ts_recv_ms={}",
                source, symbol, value, payload_ts_ms, ts_recv_ms
            );
        }
    }

    let delays = if has_latency_events {
        latency_by_source
    } else {
        computed_delay_by_source
    };

    for source in ["rtds_binance", "coinbase_ws_feed"] {
        let mut values = delays.get(source).cloned().unwrap_or_default();
        if values.is_empty() {
            println!("delay_stats[source={}] median_ms=n/a p95_ms=n/a", source);
            continue;
        }
        values.sort_unstable();

        let median = percentile_i64(&values, 0.5);
        let p95 = percentile_i64(&values, 0.95);
        println!(
            "delay_stats[source={}] median_ms={} p95_ms={}",
            source, median, p95
        );
    }

    println!(
        "avg_spread={}",
        avg_spread
            .map(|v| v.to_string())
            .unwrap_or_else(|| "n/a".to_string())
    );

    Ok(())
}

fn event_name(event: &Event) -> &'static str {
    match event {
        Event::WsConnected { .. } => "ws_connected",
        Event::WsDisconnected { .. } => "ws_disconnected",
        Event::WsMessageRaw { .. } => "ws_message_raw",
        Event::MarketResolved { .. } => "market_resolved",
        Event::MarketRolled { .. } => "market_rolled",
        Event::BookSnapshotApplied { .. } => "book_snapshot_applied",
        Event::BookDeltaApplied { .. } => "book_delta_applied",
        Event::Metrics { .. } => "metrics",
        Event::Warning { .. } => "warning",
        Event::RTDSConnected { .. } => "rtds_connected",
        Event::RTDSDisconnected { .. } => "rtds_disconnected",
        Event::RTDSReconnected { .. } => "rtds_reconnected",
        Event::RTDSError { .. } => "rtds_error",
        Event::RTDSMessageRaw { .. } => "rtds_message_raw",
        Event::CoinbaseConnected { .. } => "coinbase_connected",
        Event::CoinbaseDisconnected { .. } => "coinbase_disconnected",
        Event::CoinbaseReconnected { .. } => "coinbase_reconnected",
        Event::CoinbaseError { .. } => "coinbase_error",
        Event::CoinbaseMessageRaw { .. } => "coinbase_message_raw",
        Event::RefPriceTick { .. } => "ref_price_tick",
        Event::RefLatency { .. } => "ref_latency",
        Event::RefFeatures { .. } => "ref_features",
    }
}

fn percentile_i64(sorted_values: &[i64], pct: f64) -> i64 {
    if sorted_values.is_empty() {
        return 0;
    }

    let n = sorted_values.len();
    let rank = ((n as f64) * pct).ceil().max(1.0) as usize;
    let idx = rank.saturating_sub(1).min(n - 1);
    sorted_values[idx]
}

fn parse_csv_or_default(value: Option<String>, defaults: &[&str]) -> Vec<String> {
    let parsed = value
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    if parsed.is_empty() {
        defaults.iter().map(|s| s.to_string()).collect()
    } else {
        parsed
    }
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
