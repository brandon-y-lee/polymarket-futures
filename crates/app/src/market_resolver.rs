use anyhow::{anyhow, Context, Result};
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct ResolverConfig {
    pub gamma_url: String,
    pub market_slug: Option<String>,
    pub market_query: Option<String>,
    pub limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedMarket {
    pub market_id: Option<String>,
    pub slug: Option<String>,
    pub question: Option<String>,
    pub yes_token_id: String,
    pub no_token_id: String,
    pub end_date: Option<String>,
}

impl ResolvedMarket {
    pub fn token_pair_changed(&self, other: &Self) -> bool {
        self.yes_token_id != other.yes_token_id || self.no_token_id != other.no_token_id
    }
}

#[derive(Clone, Debug)]
pub struct MarketResolver {
    client: reqwest::Client,
    config: ResolverConfig,
}

impl MarketResolver {
    pub fn new(config: ResolverConfig) -> Result<Self> {
        if config.market_slug.is_none() && config.market_query.is_none() {
            return Err(anyhow!("resolver requires --market-slug or --market-query"));
        }
        Ok(Self {
            client: reqwest::Client::builder()
                .user_agent("pm-book-recorder/0.1.0")
                .build()
                .context("failed to construct HTTP client")?,
            config,
        })
    }

    pub async fn resolve(&self) -> Result<ResolvedMarket> {
        let base = self.config.gamma_url.trim_end_matches('/');
        let limit = self.config.limit.max(1).to_string();

        if let Some(slug) = &self.config.market_slug {
            if let Some(exact) = self.resolve_exact_slug(base, slug).await? {
                return Ok(exact);
            }
        }

        let markets_url = format!("{base}/markets");
        let response = self
            .client
            .get(markets_url)
            .query(&[("active", "true"), ("closed", "false"), ("limit", &limit)])
            .send()
            .await
            .context("failed requesting gamma markets")?
            .error_for_status()
            .context("gamma markets returned non-success status")?;

        let body = response
            .json::<Value>()
            .await
            .context("failed parsing gamma markets JSON")?;

        let mut candidates = extract_markets(&body)
            .into_iter()
            .filter_map(parse_market)
            .filter(|m| matches_selector(m, &self.config))
            .collect::<Vec<_>>();

        if candidates.is_empty() {
            return Err(anyhow!(
                "no active market matched resolver selector (slug={:?}, query={:?})",
                self.config.market_slug,
                self.config.market_query
            ));
        }

        candidates.sort_by(|a, b| a.end_date.cmp(&b.end_date));
        candidates
            .pop()
            .ok_or_else(|| anyhow!("resolver matched no candidates"))
    }

    async fn resolve_exact_slug(&self, base: &str, slug: &str) -> Result<Option<ResolvedMarket>> {
        let markets_url = format!("{base}/markets");
        let response = self
            .client
            .get(markets_url)
            .query(&[
                ("active", "true"),
                ("closed", "false"),
                ("slug", slug),
                ("limit", "50"),
            ])
            .send()
            .await
            .context("failed requesting gamma market by slug")?
            .error_for_status()
            .context("gamma market-by-slug returned non-success status")?;

        let body = response
            .json::<Value>()
            .await
            .context("failed parsing gamma market-by-slug JSON")?;

        let market = extract_markets(&body)
            .into_iter()
            .filter_map(parse_market)
            .find(|m| m.slug.as_deref() == Some(slug));

        Ok(market)
    }
}

fn extract_markets<'a>(value: &'a Value) -> Vec<&'a Value> {
    if let Some(arr) = value.as_array() {
        return arr.iter().collect();
    }
    if let Some(arr) = value.get("data").and_then(Value::as_array) {
        return arr.iter().collect();
    }
    if let Some(arr) = value.get("markets").and_then(Value::as_array) {
        return arr.iter().collect();
    }
    Vec::new()
}

fn parse_market(value: &Value) -> Option<ResolvedMarket> {
    let obj = value.as_object()?;

    let (yes_token_id, no_token_id) = extract_yes_no_token_ids(value)?;

    Some(ResolvedMarket {
        market_id: read_text(obj, &["id", "market_id", "conditionId"]).map(ToString::to_string),
        slug: read_text(obj, &["slug"]).map(ToString::to_string),
        question: read_text(obj, &["question", "title"]).map(ToString::to_string),
        yes_token_id,
        no_token_id,
        end_date: read_text(obj, &["endDate", "end_date", "end_date_iso"]).map(ToString::to_string),
    })
}

fn matches_selector(market: &ResolvedMarket, config: &ResolverConfig) -> bool {
    if let Some(slug) = &config.market_slug {
        if market.slug.as_deref() != Some(slug.as_str()) {
            return false;
        }
    }

    if let Some(query) = &config.market_query {
        let text = format!(
            "{} {}",
            market.slug.as_deref().unwrap_or_default(),
            market.question.as_deref().unwrap_or_default()
        );
        if !query_matches_text(query, &text) {
            return false;
        }
    }

    true
}

fn extract_yes_no_token_ids(value: &Value) -> Option<(String, String)> {
    let obj = value.as_object()?;

    let outcomes = obj
        .get("outcomes")
        .and_then(parse_string_list)
        .unwrap_or_default();
    let clob_token_ids = obj
        .get("clobTokenIds")
        .or_else(|| obj.get("clob_token_ids"))
        .and_then(parse_string_list)
        .unwrap_or_default();

    if !outcomes.is_empty() && outcomes.len() == clob_token_ids.len() {
        if let Some(pair) = map_outcomes_to_yes_no(&outcomes, &clob_token_ids) {
            return Some(pair);
        }
    }

    if let Some(tokens) = obj.get("tokens").and_then(Value::as_array) {
        let mut yes_token = None;
        let mut no_token = None;

        for token in tokens {
            let token_obj = match token.as_object() {
                Some(v) => v,
                None => continue,
            };

            let outcome = read_text(token_obj, &["outcome", "name"]).unwrap_or_default();
            let token_id = read_text(
                token_obj,
                &["clobTokenId", "clob_token_id", "token_id", "id"],
            )
            .map(ToString::to_string);

            let Some(token_id) = token_id else {
                continue;
            };

            if is_yes_label(outcome) {
                yes_token = Some(token_id);
            } else if is_no_label(outcome) {
                no_token = Some(token_id);
            }
        }

        if let (Some(yes), Some(no)) = (yes_token, no_token) {
            return Some((yes, no));
        }
    }

    if clob_token_ids.len() == 2 {
        return Some((clob_token_ids[0].clone(), clob_token_ids[1].clone()));
    }

    None
}

fn parse_string_list(value: &Value) -> Option<Vec<String>> {
    if let Some(items) = value.as_array() {
        let out = items
            .iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect::<Vec<_>>();
        return Some(out);
    }

    if let Some(text) = value.as_str() {
        if let Ok(parsed) = serde_json::from_str::<Vec<String>>(text) {
            return Some(parsed);
        }

        let out = text
            .split(',')
            .map(|v| v.trim().trim_matches('"').to_string())
            .filter(|v| !v.is_empty())
            .collect::<Vec<_>>();
        if !out.is_empty() {
            return Some(out);
        }
    }

    None
}

fn map_outcomes_to_yes_no(outcomes: &[String], token_ids: &[String]) -> Option<(String, String)> {
    let mut yes_idx = None;
    let mut no_idx = None;

    for (idx, outcome) in outcomes.iter().enumerate() {
        if is_yes_label(outcome) {
            yes_idx = Some(idx);
        } else if is_no_label(outcome) {
            no_idx = Some(idx);
        }
    }

    match (yes_idx, no_idx) {
        (Some(yes), Some(no)) if yes < token_ids.len() && no < token_ids.len() => {
            Some((token_ids[yes].clone(), token_ids[no].clone()))
        }
        _ if token_ids.len() == 2 => Some((token_ids[0].clone(), token_ids[1].clone())),
        _ => None,
    }
}

fn is_yes_label(value: &str) -> bool {
    normalize_label(value) == "YES"
}

fn is_no_label(value: &str) -> bool {
    normalize_label(value) == "NO"
}

fn normalize_label(value: &str) -> String {
    value
        .trim()
        .trim_matches('"')
        .chars()
        .filter(|c| c.is_alphanumeric())
        .collect::<String>()
        .to_ascii_uppercase()
}

fn normalize_search(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn tokenize(value: &str) -> Vec<String> {
    normalize_search(value)
        .split_whitespace()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
}

fn query_matches_text(query: &str, text: &str) -> bool {
    let q_tokens = tokenize(query);
    if q_tokens.is_empty() {
        return false;
    }

    let text_tokens = tokenize(text);
    if text_tokens.is_empty() {
        return false;
    }

    q_tokens
        .iter()
        .all(|q| token_matches(q, text_tokens.as_slice()))
}

fn token_matches(query_token: &str, text_tokens: &[String]) -> bool {
    if query_token == "eth" || query_token == "ethereum" {
        return text_tokens.iter().any(|t| t == "eth" || t == "ethereum");
    }

    if is_15m_token(query_token) {
        let has_15m_literal = text_tokens
            .iter()
            .any(|t| t == "15m" || t == "15min" || t == "15minute" || t == "15minutes");
        let has_15_and_minute = text_tokens.iter().any(|t| t == "15")
            && text_tokens
                .iter()
                .any(|t| t == "m" || t == "min" || t == "mins" || t == "minute" || t == "minutes");
        return has_15m_literal || has_15_and_minute;
    }

    text_tokens.iter().any(|t| t == query_token)
}

fn is_15m_token(token: &str) -> bool {
    matches!(token, "15m" | "15min" | "15minute" | "15minutes")
}

fn read_text<'a>(obj: &'a serde_json::Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(value) = obj.get(*key) {
            if let Some(text) = value.as_str() {
                return Some(text);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        extract_yes_no_token_ids, map_outcomes_to_yes_no, matches_selector, ResolvedMarket,
        ResolverConfig,
    };

    #[test]
    fn maps_yes_no_from_stringified_arrays() {
        let value = json!({
            "outcomes": "[\"Yes\", \"No\"]",
            "clobTokenIds": "[\"YES_TOKEN\", \"NO_TOKEN\"]"
        });

        let pair = extract_yes_no_token_ids(&value).expect("yes/no tokens");
        assert_eq!(pair.0, "YES_TOKEN");
        assert_eq!(pair.1, "NO_TOKEN");
    }

    #[test]
    fn maps_yes_no_from_outcomes_array() {
        let outcomes = vec!["No".to_string(), "Yes".to_string()];
        let token_ids = vec!["NO_TOKEN".to_string(), "YES_TOKEN".to_string()];
        let pair = map_outcomes_to_yes_no(&outcomes, &token_ids).expect("pair");
        assert_eq!(pair.0, "YES_TOKEN");
        assert_eq!(pair.1, "NO_TOKEN");
    }

    #[test]
    fn selector_matches_slug_or_query() {
        let market = ResolvedMarket {
            market_id: Some("1".to_string()),
            slug: Some("eth-price-movement".to_string()),
            question: Some("Ethereum price in 15 minutes?".to_string()),
            yes_token_id: "Y".to_string(),
            no_token_id: "N".to_string(),
            end_date: None,
        };

        let cfg = ResolverConfig {
            gamma_url: "https://gamma-api.polymarket.com".to_string(),
            market_slug: None,
            market_query: Some("eth 15m".to_string()),
            limit: 200,
        };
        assert!(matches_selector(&market, &cfg));

        let cfg_slug = ResolverConfig {
            gamma_url: "https://gamma-api.polymarket.com".to_string(),
            market_slug: Some("eth-price-movement".to_string()),
            market_query: None,
            limit: 200,
        };
        assert!(matches_selector(&market, &cfg_slug));
    }
}
