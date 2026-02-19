use std::collections::{HashMap, VecDeque};

#[derive(Clone, Debug, PartialEq)]
pub struct RefPriceTick {
    pub ts_recv_ms: i64,
    pub source: String,
    pub symbol: String,
    pub payload_ts_ms: i64,
    pub value: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RefLatency {
    pub ts_recv_ms: i64,
    pub source: String,
    pub symbol: String,
    pub source_delay_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RefFeatures {
    pub ts_recv_ms: i64,
    pub source: String,
    pub symbol: String,
    pub ret_1s: Option<f64>,
    pub ret_5s: Option<f64>,
    pub ewma_ret: Option<f64>,
    pub rv_10s: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TickDerived {
    pub latency: RefLatency,
    pub features: RefFeatures,
}

#[derive(Clone, Debug)]
struct Sample {
    payload_ts_ms: i64,
    value: f64,
}

#[derive(Clone, Debug, Default)]
struct PriceSeries {
    samples: VecDeque<Sample>,
    ewma_ret: Option<f64>,
    recent_returns: VecDeque<(i64, f64)>,
}

#[derive(Clone, Debug)]
pub struct RefPriceStore {
    alpha: f64,
    max_sample_window_ms: i64,
    price_by_key: HashMap<(String, String), PriceSeries>,
    last_price_by_key: HashMap<(String, String), f64>,
}

impl Default for RefPriceStore {
    fn default() -> Self {
        Self::new(0.2)
    }
}

impl RefPriceStore {
    pub fn new(alpha: f64) -> Self {
        Self {
            alpha,
            max_sample_window_ms: 60_000,
            price_by_key: HashMap::new(),
            last_price_by_key: HashMap::new(),
        }
    }

    pub fn on_tick(&mut self, tick: &RefPriceTick) -> TickDerived {
        let key = (tick.source.clone(), tick.symbol.clone());
        let series = self.price_by_key.entry(key.clone()).or_default();

        let prev_value = series.samples.back().map(|s| s.value);

        series.samples.push_back(Sample {
            payload_ts_ms: tick.payload_ts_ms,
            value: tick.value,
        });
        self.last_price_by_key.insert(key, tick.value);

        let min_ts = tick.payload_ts_ms - self.max_sample_window_ms;
        while matches!(series.samples.front(), Some(s) if s.payload_ts_ms < min_ts) {
            series.samples.pop_front();
        }

        let inst_ret = compute_instant_return(prev_value, tick.value);
        if let Some(r) = inst_ret {
            series.recent_returns.push_back((tick.payload_ts_ms, r));
            series.ewma_ret = Some(match series.ewma_ret {
                Some(prev) => self.alpha * r + (1.0 - self.alpha) * prev,
                None => r,
            });
        }

        let rv_window_start = tick.payload_ts_ms - 10_000;
        while matches!(series.recent_returns.front(), Some((ts, _)) if *ts < rv_window_start) {
            series.recent_returns.pop_front();
        }

        let features = RefFeatures {
            ts_recv_ms: tick.ts_recv_ms,
            source: tick.source.clone(),
            symbol: tick.symbol.clone(),
            ret_1s: horizon_return(&series.samples, tick.payload_ts_ms, tick.value, 1_000),
            ret_5s: horizon_return(&series.samples, tick.payload_ts_ms, tick.value, 5_000),
            ewma_ret: series.ewma_ret,
            rv_10s: realized_volatility(&series.recent_returns),
        };

        let latency = RefLatency {
            ts_recv_ms: tick.ts_recv_ms,
            source: tick.source.clone(),
            symbol: tick.symbol.clone(),
            source_delay_ms: tick.ts_recv_ms - tick.payload_ts_ms,
        };

        TickDerived { latency, features }
    }

    pub fn last_price(&self, source: &str, symbol: &str) -> Option<f64> {
        self.last_price_by_key
            .get(&(source.to_string(), symbol.to_string()))
            .copied()
    }

    pub fn last_prices(&self) -> &HashMap<(String, String), f64> {
        &self.last_price_by_key
    }
}

fn compute_instant_return(prev: Option<f64>, value: f64) -> Option<f64> {
    let prev = prev?;
    if prev <= 0.0 || value <= 0.0 {
        return None;
    }
    Some((value / prev).ln())
}

fn horizon_return(
    samples: &VecDeque<Sample>,
    current_ts_ms: i64,
    current_value: f64,
    horizon_ms: i64,
) -> Option<f64> {
    if current_value <= 0.0 {
        return None;
    }

    let target_ts = current_ts_ms - horizon_ms;
    let mut base: Option<&Sample> = None;

    for sample in samples.iter().rev() {
        if sample.payload_ts_ms <= target_ts {
            base = Some(sample);
            break;
        }
    }

    let base = base?;
    if base.value <= 0.0 {
        return None;
    }
    Some(current_value / base.value - 1.0)
}

fn realized_volatility(returns: &VecDeque<(i64, f64)>) -> Option<f64> {
    if returns.is_empty() {
        return None;
    }
    let sum_sq = returns.iter().map(|(_, r)| r * r).sum::<f64>();
    Some(sum_sq.sqrt())
}

#[cfg(test)]
mod tests {
    use super::{RefPriceStore, RefPriceTick};

    fn tick(ts_recv_ms: i64, payload_ts_ms: i64, value: f64) -> RefPriceTick {
        RefPriceTick {
            ts_recv_ms,
            source: "coinbase_ws_feed".to_string(),
            symbol: "ETH-USD".to_string(),
            payload_ts_ms,
            value,
        }
    }

    #[test]
    fn computes_horizon_returns_from_payload_time() {
        let mut store = RefPriceStore::default();
        let _ = store.on_tick(&tick(1000, 1000, 100.0));
        let _ = store.on_tick(&tick(1500, 1500, 102.0));
        let derived = store.on_tick(&tick(6000, 6000, 105.0));

        let ret_1s = derived.features.ret_1s.expect("ret_1s");
        let ret_5s = derived.features.ret_5s.expect("ret_5s");

        assert!((ret_1s - (105.0 / 102.0 - 1.0)).abs() < 1e-12);
        assert!((ret_5s - (105.0 / 100.0 - 1.0)).abs() < 1e-12);
    }

    #[test]
    fn deterministic_outputs_for_same_tick_stream() {
        let ticks = vec![
            tick(1010, 1000, 100.0),
            tick(2015, 2000, 101.0),
            tick(3012, 3000, 103.0),
            tick(4011, 4000, 102.5),
        ];

        let mut store_a = RefPriceStore::default();
        let mut out_a = Vec::new();
        for t in &ticks {
            out_a.push(store_a.on_tick(t));
        }

        let mut store_b = RefPriceStore::default();
        let mut out_b = Vec::new();
        for t in &ticks {
            out_b.push(store_b.on_tick(t));
        }

        assert_eq!(out_a, out_b);
    }
}
