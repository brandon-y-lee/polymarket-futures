use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Level {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct BookSnapshot {
    pub token_id: String,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub sequence: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Delta {
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct BookDeltaBatch {
    pub token_id: String,
    pub deltas: Vec<Delta>,
    pub sequence: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DepthTopN {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Clone, Debug, Default)]
pub struct OrderBook {
    token_id: String,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl OrderBook {
    pub fn new(token_id: impl Into<String>) -> Self {
        Self {
            token_id: token_id.into(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn token_id(&self) -> &str {
        &self.token_id
    }

    pub fn apply_snapshot(&mut self, snapshot: &BookSnapshot) {
        self.token_id = snapshot.token_id.clone();
        self.bids.clear();
        self.asks.clear();

        for level in &snapshot.bids {
            if level.size > Decimal::ZERO {
                self.bids.insert(level.price, level.size);
            }
        }
        for level in &snapshot.asks {
            if level.size > Decimal::ZERO {
                self.asks.insert(level.price, level.size);
            }
        }
    }

    pub fn apply_delta(&mut self, delta_batch: &BookDeltaBatch) {
        self.token_id = delta_batch.token_id.clone();
        for delta in &delta_batch.deltas {
            let side_map = match delta.side {
                Side::Bid => &mut self.bids,
                Side::Ask => &mut self.asks,
            };

            if delta.size <= Decimal::ZERO {
                side_map.remove(&delta.price);
            } else {
                side_map.insert(delta.price, delta.size);
            }
        }
    }

    pub fn best_bid(&self) -> Option<Level> {
        self.bids.iter().next_back().map(|(price, size)| Level {
            price: *price,
            size: *size,
        })
    }

    pub fn best_ask(&self) -> Option<Level> {
        self.asks.iter().next().map(|(price, size)| Level {
            price: *price,
            size: *size,
        })
    }

    pub fn midpoint(&self) -> Option<Decimal> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        Some((bid.price + ask.price) / Decimal::from(2u8))
    }

    pub fn spread(&self) -> Option<Decimal> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        Some(ask.price - bid.price)
    }

    pub fn microprice(&self) -> Option<Decimal> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        let denom = bid.size + ask.size;
        if denom <= Decimal::ZERO {
            return None;
        }
        Some((ask.price * bid.size + bid.price * ask.size) / denom)
    }

    pub fn imbalance(&self, top_k: usize) -> Option<Decimal> {
        let (bid_depth, ask_depth) = self.depth_sizes(top_k);
        let denom = bid_depth + ask_depth;
        if denom <= Decimal::ZERO {
            return None;
        }
        Some((bid_depth - ask_depth) / denom)
    }

    pub fn depth_top_n(&self, n: usize) -> DepthTopN {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(n)
            .map(|(price, size)| Level {
                price: *price,
                size: *size,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(n)
            .map(|(price, size)| Level {
                price: *price,
                size: *size,
            })
            .collect();

        DepthTopN { bids, asks }
    }

    fn depth_sizes(&self, k: usize) -> (Decimal, Decimal) {
        let bid_depth = self
            .bids
            .iter()
            .rev()
            .take(k)
            .map(|(_, size)| *size)
            .fold(Decimal::ZERO, |acc, next| acc + next);
        let ask_depth = self
            .asks
            .iter()
            .take(k)
            .map(|(_, size)| *size)
            .fold(Decimal::ZERO, |acc, next| acc + next);

        (bid_depth, ask_depth)
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;

    use crate::{BookDeltaBatch, BookSnapshot, Delta, Level, OrderBook, Side};

    fn dec(v: &str) -> Decimal {
        v.parse().expect("valid decimal")
    }

    #[test]
    fn apply_snapshot_then_delta_updates_best_levels() {
        let mut ob = OrderBook::new("yes");
        let snapshot = BookSnapshot {
            token_id: "yes".to_string(),
            sequence: Some(1),
            bids: vec![
                Level {
                    price: dec("0.40"),
                    size: dec("100"),
                },
                Level {
                    price: dec("0.39"),
                    size: dec("50"),
                },
            ],
            asks: vec![
                Level {
                    price: dec("0.42"),
                    size: dec("120"),
                },
                Level {
                    price: dec("0.43"),
                    size: dec("80"),
                },
            ],
        };

        ob.apply_snapshot(&snapshot);
        assert_eq!(ob.best_bid().expect("best bid").price, dec("0.40"));
        assert_eq!(ob.best_ask().expect("best ask").price, dec("0.42"));

        let delta = BookDeltaBatch {
            token_id: "yes".to_string(),
            sequence: Some(2),
            deltas: vec![
                Delta {
                    side: Side::Bid,
                    price: dec("0.41"),
                    size: dec("90"),
                },
                Delta {
                    side: Side::Ask,
                    price: dec("0.42"),
                    size: dec("0"),
                },
            ],
        };

        ob.apply_delta(&delta);

        assert_eq!(ob.best_bid().expect("best bid").price, dec("0.41"));
        assert_eq!(ob.best_ask().expect("best ask").price, dec("0.43"));
    }

    #[test]
    fn derived_metrics_are_consistent() {
        let mut ob = OrderBook::new("yes");
        ob.apply_snapshot(&BookSnapshot {
            token_id: "yes".to_string(),
            sequence: Some(1),
            bids: vec![
                Level {
                    price: dec("0.40"),
                    size: dec("100"),
                },
                Level {
                    price: dec("0.39"),
                    size: dec("50"),
                },
            ],
            asks: vec![
                Level {
                    price: dec("0.42"),
                    size: dec("200"),
                },
                Level {
                    price: dec("0.43"),
                    size: dec("100"),
                },
            ],
        });

        assert_eq!(ob.spread().expect("spread"), dec("0.02"));
        assert_eq!(ob.midpoint().expect("midpoint"), dec("0.41"));

        // Microprice = (ask*bid_size + bid*ask_size) / (bid_size+ask_size)
        assert_eq!(
            ob.microprice().expect("microprice"),
            dec("0.4066666666666666666666666667")
        );

        // Top-2 imbalance = (150 - 300) / (150 + 300) = -1/3
        assert_eq!(
            ob.imbalance(2).expect("imbalance"),
            dec("-0.3333333333333333333333333333")
        );

        let depth = ob.depth_top_n(1);
        assert_eq!(depth.bids.len(), 1);
        assert_eq!(depth.asks.len(), 1);
        assert_eq!(depth.bids[0].price, dec("0.40"));
        assert_eq!(depth.asks[0].price, dec("0.42"));
    }
}
