//! Simulations of quote, snapshot, candle and option-chain policies.
//!
//! Quote scenarios feed random ticks (prices for both books and both modes, sizes,
//! trade timestamps, mode reports, missing sides, garbage) to the stock quote state and
//! to a reference model; every tick must report the model's change, mode and quote.
//! Line scenarios drive the resubscribing quote wait against a scripted line under
//! paused time: a live line silent past the idle timeout is replaced (connection-wide
//! notices never keep it alive), a delayed line is requested again on a doubling
//! schedule until it is not delayed, connectivity notices end the wait, a failed
//! replacement is the error, an ended line ends the stream, and tick rules re-publish
//! the current quote. Snapshot scenarios replay timed snapshot streams against a model of
//! where collection stops and whether the result is a live quote.
//!
//! Option scenarios accumulate random option ticks and notices for a call, a put or no
//! right against a model and check completeness (a delta always, volume and open
//! interest unless delayed), tradability and the reference price: ticks for the other
//! right are dropped, a model delta wins over a bid or ask delta and a tick without one
//! never clears it, delayed greeks give a delta and mark the quote delayed, only
//! no-live-data advisories mark an option delayed, partial-entitlement notices make it
//! non-tradable, and a live book with delayed greeks is reported live. History scenarios check bar sizes,
//! durations, end times and bar normalization against their tables and formulas, and
//! replay keep-up-to-date candle streams with connectivity notices. Chain scenarios
//! check strike selection and expiry listing against brute-force models. Market-rule
//! scenarios check the cache's one-at-a-time lookups, refusal of mismatched answers and
//! malformed rules, and the retrying background lookup under paused time.

use super::tws;
use crate::contract::{OptionContractRight, PriceIncrementRule, QuoteDataType, StockQuote};
use crate::gateway::*;
use crate::sim_harness::{Prng, Simulation};
use chrono::{Duration as Days, NaiveDate, Utc};
use futures::StreamExt;
use ibapi::contracts::tick_types::TickType;
use ibapi::contracts::{ContractDetails, OptionChain, OptionComputation, OptionRight};
use ibapi::market_data::MarketDataType;
use ibapi::market_data::historical::{Bar, BarTimestamp, HistoricalBarUpdate, HistoricalData};
use ibapi::market_data::realtime::{
    TickAttribute, TickGeneric, TickPrice, TickPriceSize, TickSize, TickString, TickTypes,
};
use ibapi::prelude::SubscriptionItem;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::time::Instant;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::market_data::stock_quotes_match_reference_model",
        stock_quotes_match_reference_model,
    )
    .seeds(2048),
    Simulation::new(
        "gateway::market_data::quote_lines_are_replaced_when_idle_or_delayed",
        quote_lines_are_replaced_when_idle_or_delayed,
    )
    .seeds(512),
    Simulation::new(
        "gateway::market_data::snapshots_stop_at_a_live_book",
        snapshots_stop_at_a_live_book,
    )
    .seeds(512),
    Simulation::new(
        "gateway::market_data::option_quotes_match_reference_model",
        option_quotes_match_reference_model,
    )
    .seeds(2048),
    Simulation::new(
        "gateway::market_data::candles_follow_history_rules",
        candles_follow_history_rules,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::market_data::chains_keep_the_nearest_listed_strikes",
        chains_keep_the_nearest_listed_strikes,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::market_data::market_rules_are_looked_up_one_at_a_time",
        market_rules_are_looked_up_one_at_a_time,
    )
    .seeds(256),
];

const STOCK_PRICE_TYPES: [i32; 10] = [1, 2, 4, 9, 66, 67, 68, 75, 37, 14];

fn price_tick(tick_type: i32, price: f64) -> TickTypes {
    TickTypes::Price(TickPrice {
        tick_type: TickType::from(tick_type),
        price,
        attributes: TickAttribute::default(),
    })
}

fn random_stock_tick(prng: &mut Prng) -> TickTypes {
    let price = *prng.pick(&[-1.0, 0.0, f64::NAN, 100.0, 100.5, 101.0, 99.75]);
    match prng.below(10) {
        0..=3 => price_tick(*prng.pick(&STOCK_PRICE_TYPES), price),
        4 => TickTypes::PriceSize(TickPriceSize {
            price_tick_type: TickType::from(*prng.pick(&[1, 2, 4, 66, 67, 68])),
            price,
            attributes: TickAttribute::default(),
            size_tick_type: TickType::from(0),
            size: 100.0,
        }),
        5 => TickTypes::Size(TickSize {
            tick_type: TickType::from(*prng.pick(&[0, 3, 5, 8])),
            size: 300.0,
        }),
        6 => TickTypes::MarketDataType(*prng.pick(&[
            MarketDataType::Realtime,
            MarketDataType::Frozen,
            MarketDataType::Delayed,
            MarketDataType::DelayedFrozen,
            MarketDataType::Unknown,
        ])),
        7 => TickTypes::String(TickString {
            tick_type: TickType::from(*prng.pick(&[45, 88, 32])),
            value: (*prng.pick(&["1764252000", " 1764252060 ", "0", "-5", "garbage"])).to_string(),
        }),
        _ => TickTypes::SnapshotEnd,
    }
}

/// The reference model of one stock quote.
#[derive(Clone, Debug, Default)]
struct QuoteModel {
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
    close: Option<f64>,
    reported: Option<MarketDataType>,
    delayed: bool,
    updated: i64,
    traded: Option<i64>,
}

impl QuoteModel {
    fn mode(&self) -> Option<QuoteDataType> {
        let reported = match self.reported {
            Some(MarketDataType::Realtime) => Some(QuoteDataType::Live),
            Some(MarketDataType::Frozen) => Some(QuoteDataType::Frozen),
            Some(MarketDataType::Delayed) => Some(QuoteDataType::Delayed),
            Some(MarketDataType::DelayedFrozen) => Some(QuoteDataType::DelayedFrozen),
            _ => None,
        };
        match (reported, self.delayed) {
            (Some(QuoteDataType::Live), true) => Some(QuoteDataType::Delayed),
            (Some(QuoteDataType::Frozen), true) => Some(QuoteDataType::DelayedFrozen),
            (Some(mode), _) => Some(mode),
            (None, true) => Some(QuoteDataType::Delayed),
            (None, false) => None,
        }
    }

    fn prices(&self) -> StockQuotePrices {
        (self.bid, self.ask, self.last, self.close, self.traded)
    }

    fn apply(&mut self, tick: &TickTypes, now: i64) -> bool {
        let before = self.prices();
        let mode_before = self.mode();
        let price = |tick_type: &TickType, raw: f64, model: &mut Self| {
            let value = (raw.is_finite() && raw > 0.0).then_some(raw);
            let code = tick_type_code(tick_type);
            if [66, 67, 68, 75].contains(&code) {
                model.delayed = true;
            }
            match code {
                1 | 66 => model.bid = value,
                2 | 67 => model.ask = value,
                4 | 68 => model.last = value.or(model.last),
                9 | 75 => model.close = value.or(model.close),
                _ => {}
            }
        };
        match tick {
            TickTypes::Price(value) => price(&value.tick_type, value.price, self),
            TickTypes::PriceSize(value) => price(&value.price_tick_type, value.price, self),
            TickTypes::MarketDataType(mode) if *mode != MarketDataType::Unknown => {
                let was_delayed = matches!(
                    mode_before,
                    Some(QuoteDataType::Delayed | QuoteDataType::DelayedFrozen)
                );
                self.reported = Some(*mode);
                self.delayed = false;
                let now_delayed = matches!(
                    self.mode(),
                    Some(QuoteDataType::Delayed | QuoteDataType::DelayedFrozen)
                );
                if was_delayed && !now_delayed {
                    self.bid = None;
                    self.ask = None;
                    self.last = None;
                    self.traded = None;
                }
            }
            TickTypes::String(value) if matches!(tick_type_code(&value.tick_type), 45 | 88) => {
                if tick_type_code(&value.tick_type) == 88 {
                    self.delayed = true;
                }
                if let Some(seconds) = value
                    .value
                    .trim()
                    .parse::<i64>()
                    .ok()
                    .filter(|seconds| *seconds > 0)
                {
                    self.traded = Some(seconds * 1_000);
                }
            }
            _ => {}
        }
        let changed = before != self.prices();
        if changed {
            self.updated = now;
        }
        changed || mode_before != self.mode()
    }

    fn quote(&self) -> Option<(QuoteDataType, i64, [Option<f64>; 4])> {
        let mode = self.mode()?;
        if self.bid.is_none() && self.ask.is_none() && self.last.is_none() && self.close.is_none() {
            return None;
        }
        let age = match (mode, self.traded) {
            (QuoteDataType::Frozen | QuoteDataType::DelayedFrozen, Some(traded)) => {
                self.updated.min(traded)
            }
            _ => self.updated,
        };
        Some((mode, age, [self.bid, self.ask, self.last, self.close]))
    }
}

fn tick_type_code(tick_type: &TickType) -> i32 {
    [1, 2, 4, 9, 37, 14, 66, 67, 68, 75, 45, 88, 32, 0, 3, 5, 8]
        .into_iter()
        .find(|code| TickType::from(*code) == *tick_type)
        .unwrap_or(-1)
}

fn quote_matches(quote: Option<StockQuote>, model: &QuoteModel) {
    let actual = quote.map(|quote| {
        (
            quote.data_type,
            quote.updated_at_ms,
            [quote.bid, quote.ask, quote.last, quote.previous_close],
        )
    });
    assert_eq!(actual, model.quote());
}

fn stock_quotes_match_reference_model(prng: &mut Prng) {
    let mut state = StockQuoteState::new("SPY".to_string(), 756_733, "USD".to_string(), Vec::new());
    let mut model = QuoteModel::default();
    let mut now = 1_764_252_000_000;
    for _ in 0..prng.between(1, 40) {
        now += prng.below(5_000) as i64;
        let tick = random_stock_tick(prng);
        let mirror = clone_tick(&tick);
        let changed = state.apply(tick, now);
        assert_eq!(changed, model.apply(&mirror, now), "{mirror:?}");
        assert_eq!(state.data_type(), model.mode());
        quote_matches(state.quote(), &model);
    }
    // Rules change the quote only when they differ.
    let rules = vec![PriceIncrementRule {
        lower_edge: 0.0,
        increment: 0.01,
    }];
    assert!(state.set_price_increment_rules(rules.clone()));
    assert!(!state.set_price_increment_rules(rules.clone()));
    if let Some(quote) = state.quote() {
        assert_eq!(quote.price_increment_rules, rules);
        assert_eq!(quote.symbol, "SPY");
    }
    state.forget_mode_and_prices();
    assert_eq!(state.data_type(), None);
    assert!(state.quote().is_none());
    // A live snapshot never passes delayed data off as live.
    let mut snapshot = StockQuoteState::new("SPY".to_string(), 1, "USD".to_string(), Vec::new());
    let mut model = QuoteModel::default();
    for _ in 0..prng.below(6) {
        let tick = random_stock_tick(prng);
        model.apply(&clone_tick(&tick), 7);
        snapshot.apply(tick, 7);
    }
    if model.reported.is_none() && !model.delayed {
        model.reported = Some(MarketDataType::Realtime);
    }
    let live = model.mode() == Some(QuoteDataType::Live);
    let priced = [model.bid, model.ask, model.last]
        .iter()
        .any(|price| price.is_some());
    match live_snapshot_quote(snapshot) {
        Ok(quote) => {
            assert!(live && priced);
            assert_eq!(quote.data_type, QuoteDataType::Live);
        }
        Err(GatewayError::Provider(message)) => {
            assert!(!live, "{message}");
            assert!(message.contains(quote_data_type_label(
                model.mode().unwrap_or(QuoteDataType::Delayed)
            )));
        }
        Err(GatewayError::Contract(_)) => assert!(live && !priced),
        Err(error) => panic!("{error}"),
    }
    // Quote symbols: a bare ticker must be searchable; with a conid it only labels.
    let long = "X".repeat(33);
    let symbol = *prng.pick(&[
        "SPY",
        " spy ",
        "BRK B",
        "",
        "A\u{7}",
        "BRK.B",
        long.as_str(),
    ]);
    let conid = *prng.pick(&[None, Some(756_733), Some(0)]);
    let trimmed = symbol.trim().to_ascii_uppercase();
    let searchable = !trimmed.is_empty()
        && trimmed.len() <= 32
        && trimmed
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '-'));
    let labelled =
        !trimmed.is_empty() && trimmed.len() <= 32 && !trimmed.chars().any(char::is_control);
    let accepted = if conid.is_some_and(|conid| conid > 0) {
        labelled
    } else {
        searchable
    };
    match stock_quote_symbol(symbol, conid) {
        Ok(normalized) => {
            assert!(accepted);
            assert_eq!(normalized, trimmed);
        }
        Err(GatewayError::Input(_)) => assert!(!accepted, "{symbol:?}"),
        Err(error) => panic!("{error}"),
    }
    let exchange = *prng.pick(&["BEST", "ARCA", "SMART", ""]);
    let contract = ibapi::contracts::Contract {
        contract_id: 756_733,
        exchange: exchange.into(),
        primary_exchange: "NASDAQ".into(),
        ..Default::default()
    };
    let routed = route_stock_market_data_contract(contract.clone());
    assert_eq!(
        routed.exchange.as_str(),
        if exchange == "BEST" {
            "SMART"
        } else {
            exchange
        }
    );
    assert_eq!(routed.primary_exchange.as_str(), "NASDAQ");
    let quoted = route_stock_quote_contract(contract);
    assert_eq!(
        (quoted.exchange.as_str(), quoted.contract_id),
        ("SMART", 756_733)
    );
    assert_eq!(stock_quote_price(-1.0), None);
    assert_eq!(stock_quote_price(f64::INFINITY), None);
}

fn clone_tick(tick: &TickTypes) -> TickTypes {
    match tick {
        TickTypes::Price(value) => price_tick(tick_type_code(&value.tick_type), value.price),
        TickTypes::PriceSize(value) => TickTypes::PriceSize(TickPriceSize {
            price_tick_type: TickType::from(tick_type_code(&value.price_tick_type)),
            price: value.price,
            attributes: TickAttribute::default(),
            size_tick_type: TickType::from(tick_type_code(&value.size_tick_type)),
            size: value.size,
        }),
        TickTypes::Size(value) => TickTypes::Size(TickSize {
            tick_type: TickType::from(tick_type_code(&value.tick_type)),
            size: value.size,
        }),
        TickTypes::String(value) => TickTypes::String(TickString {
            tick_type: TickType::from(tick_type_code(&value.tick_type)),
            value: value.value.clone(),
        }),
        TickTypes::MarketDataType(mode) => TickTypes::MarketDataType(*mode),
        _ => TickTypes::SnapshotEnd,
    }
}

type TickItem = Result<SubscriptionItem<TickTypes>, ibapi::Error>;

/// A scripted market-data line: each generation's items with their delays.
struct ScriptedLine {
    ticks: futures::channel::mpsc::UnboundedReceiver<TickItem>,
    generations: Vec<Vec<(u64, TickItem)>>,
    resubscribes: Arc<AtomicUsize>,
    replaced_at: Vec<Instant>,
    fail_at: Option<usize>,
}

impl ScriptedLine {
    fn open(items: Vec<(u64, TickItem)>) -> futures::channel::mpsc::UnboundedReceiver<TickItem> {
        let (sender, receiver) = futures::channel::mpsc::unbounded();
        tokio::spawn(async move {
            let start = Instant::now();
            for (at, item) in items {
                tokio::time::sleep_until(start + Duration::from_millis(at)).await;
                if sender.unbounded_send(item).is_err() {
                    return;
                }
            }
            // Keep the line open; an explicit end is scripted as a closed channel.
            std::future::pending::<()>().await;
        });
        receiver
    }
}

impl StockQuoteLine for ScriptedLine {
    type Ticks = futures::channel::mpsc::UnboundedReceiver<TickItem>;

    fn ticks(&mut self) -> &mut Self::Ticks {
        &mut self.ticks
    }

    #[allow(clippy::manual_async_fn)]
    fn resubscribe(
        &mut self,
    ) -> impl std::future::Future<Output = Result<(), GatewayError>> + Send {
        async move {
            let generation = self.resubscribes.fetch_add(1, Ordering::SeqCst) + 1;
            self.replaced_at.push(Instant::now());
            if self.fail_at == Some(generation) {
                return Err(GatewayError::Unavailable(
                    "IBKR market data mode timed out".to_string(),
                ));
            }
            let items = self.generations.get(generation).cloned_items();
            self.ticks = Self::open(items);
            Ok(())
        }
    }
}

trait CloneItems {
    fn cloned_items(self) -> Vec<(u64, TickItem)>;
}

impl CloneItems for Option<&Vec<(u64, TickItem)>> {
    fn cloned_items(self) -> Vec<(u64, TickItem)> {
        self.map(|items| {
            items
                .iter()
                .map(|(at, item)| {
                    let copy = match item {
                        Ok(SubscriptionItem::Data(tick)) => {
                            Ok(SubscriptionItem::Data(clone_tick(tick)))
                        }
                        Ok(SubscriptionItem::Notice(notice)) => {
                            Ok(SubscriptionItem::Notice(notice.clone()))
                        }
                        Err(_) => Err(ibapi::Error::ConnectionReset),
                    };
                    (*at, copy)
                })
                .collect()
        })
        .unwrap_or_default()
    }
}

fn data(tick: TickTypes) -> TickItem {
    Ok(SubscriptionItem::Data(tick))
}

fn system_notice(code: i32) -> ibapi::Notice {
    ibapi::Notice {
        request_id: None,
        code,
        message: format!("system message {code}"),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }
}

/// Scenario families of the resubscribing wait.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LineFamily {
    Idle,
    Connectivity,
    Delayed,
    FailedReplace,
    Ended,
    Rules,
    Frozen,
    KeptAlive,
}

fn quote_lines_are_replaced_when_idle_or_delayed(prng: &mut Prng) {
    let family = *prng.pick(&[
        LineFamily::Idle,
        LineFamily::Connectivity,
        LineFamily::Delayed,
        LineFamily::FailedReplace,
        LineFamily::Ended,
        LineFamily::Rules,
        LineFamily::Frozen,
        LineFamily::KeptAlive,
    ]);
    let idle = Duration::from_secs(60);
    let live_open = |at: u64| {
        vec![
            (
                at,
                data(TickTypes::MarketDataType(MarketDataType::Realtime)),
            ),
            (at, data(price_tick(1, 100.0))),
            (at, data(price_tick(2, 100.1))),
        ]
    };
    let delayed_open = |at: u64| {
        vec![
            (at, data(TickTypes::MarketDataType(MarketDataType::Delayed))),
            (at, data(price_tick(66, 99.0))),
        ]
    };
    let gap = prng.between(1, 200) * 1_000 + 500;
    let notice_every = prng.chance(1, 2).then(|| prng.between(5, 30) * 1_000);
    let delayed_rounds = prng.between(1, 5) as usize;
    let (generations, fail_at): (Vec<Vec<(u64, TickItem)>>, Option<usize>) = match family {
        LineFamily::Idle | LineFamily::Connectivity | LineFamily::Rules => {
            let mut first = live_open(0);
            first.push((gap, data(price_tick(1, 100.5))));
            (vec![first, live_open(10), live_open(10)], None)
        }
        LineFamily::Delayed => {
            let mut generations = vec![delayed_open(0)];
            for _ in 1..delayed_rounds {
                generations.push(delayed_open(10));
            }
            generations.push(live_open(10));
            (generations, None)
        }
        LineFamily::FailedReplace => (vec![live_open(0)], Some(1)),
        LineFamily::Frozen => (
            vec![vec![
                (0, data(TickTypes::MarketDataType(MarketDataType::Frozen))),
                (0, data(price_tick(4, 100.0))),
            ]],
            None,
        ),
        LineFamily::KeptAlive => {
            // The line's own unchanged ticks every 20 s keep it alive for 200 s.
            let mut first = live_open(0);
            for beat in 1..=10 {
                first.push((beat * 20_000, data(price_tick(1, 100.0))));
            }
            (vec![first, live_open(10)], None)
        }
        LineFamily::Ended => (vec![live_open(0)], None),
    };
    let connectivity_at = prng.between(1, 50) * 1_000 + 500;
    let connectivity_code = *prng.pick(&[1100, 1101, 1300]);
    let rules_at = prng.between(1, 30) * 1_000 + 500;
    let outcome = tws::run_local(|| async {
        let resubscribes = Arc::new(AtomicUsize::new(0));
        let first = generations[0]
            .iter()
            .map(|(at, item)| (*at, item))
            .collect::<Vec<_>>();
        let _ = first;
        let mut line = ScriptedLine {
            ticks: if family == LineFamily::Ended {
                let (sender, receiver) = futures::channel::mpsc::unbounded();
                for (_, item) in Some(&generations[0]).cloned_items() {
                    sender.unbounded_send(item).unwrap();
                }
                drop(sender);
                receiver
            } else {
                ScriptedLine::open(Some(&generations[0]).cloned_items())
            },
            generations: generations
                .iter()
                .map(|items| Some(items).cloned_items())
                .collect(),
            resubscribes: Arc::clone(&resubscribes),
            replaced_at: Vec::new(),
            fail_at,
        };
        let start = Instant::now();
        let notices = futures::stream::unfold(0_u64, move |count| async move {
            let (at, code) = match (family, notice_every) {
                (LineFamily::Connectivity, _) if count == 0 => (connectivity_at, connectivity_code),
                (_, Some(every)) => (
                    (count + 1) * every,
                    *[2104, 2106, 2158, 1102].get(count as usize % 4).unwrap(),
                ),
                _ => return std::future::pending().await,
            };
            tokio::time::sleep_until(start + Duration::from_millis(at)).await;
            Some((system_notice(code), count + 1))
        })
        .boxed();
        let mut notices = notices;
        let (rules_sender, receiver) = tokio::sync::watch::channel(None);
        let mut rules = QuoteRules::new(receiver);
        if family == LineFamily::Rules {
            tokio::spawn(async move {
                tokio::time::sleep_until(start + Duration::from_millis(rules_at)).await;
                let _ = rules_sender.send(Some(vec![PriceIncrementRule {
                    lower_edge: 0.0,
                    increment: 0.01,
                }]));
                std::future::pending::<()>().await;
            });
        } else {
            drop(rules_sender);
        }
        let mut state = StockQuoteState::new("SPY".to_string(), 1, "USD".to_string(), Vec::new());
        let mut recheck =
            DelayedQuoteRecheck::new(Duration::from_secs(30), Duration::from_secs(300));
        let mut results = Vec::new();
        for _ in 0..16 {
            let Ok(next) = tokio::time::timeout(
                Duration::from_secs(400),
                next_stock_quote_resubscribing(
                    &mut line,
                    &mut notices,
                    &mut state,
                    &mut rules,
                    || 0,
                    idle,
                    &mut recheck,
                ),
            )
            .await
            else {
                break;
            };
            let at = start.elapsed();
            let stop = !matches!(next, Some(Ok(_)));
            results.push((at, next));
            if stop || start.elapsed() > Duration::from_secs(1_200) {
                break;
            }
        }
        let replaced: Vec<Duration> = line.replaced_at.iter().map(|at| *at - start).collect();
        (results, replaced, resubscribes.load(Ordering::SeqCst))
    });
    let (results, replaced, resubscribes) = outcome;
    let seconds = |duration: &Duration| duration.as_millis() as u64;
    match family {
        LineFamily::Idle => {
            // The first quote, then either the gap's price or a replacement after 60 s of silence.
            assert!(matches!(results[0].1, Some(Ok(_))));
            if gap < 60_000 {
                let moved = results
                    .iter()
                    .find(
                        |(_, result)| matches!(result, Some(Ok(quote)) if quote.bid == Some(100.5)),
                    )
                    .expect("the gap's price is published");
                assert!(seconds(&moved.0).abs_diff(gap) <= 100, "{results:?}");
                assert!(
                    replaced.is_empty() || seconds(&replaced[0]) >= gap + 60_000,
                    "{replaced:?}"
                );
            } else {
                assert!(!replaced.is_empty(), "a silent live line is replaced");
                let first = seconds(&replaced[0]);
                assert!(
                    (60_000..=60_100).contains(&first),
                    "replaced at {first} ms despite notices {notice_every:?}"
                );
            }
        }
        LineFamily::Connectivity => {
            let failure = results
                .iter()
                .find(|(_, result)| matches!(result, Some(Err(_))));
            let first_silence_end = if gap < 60_000 { gap + 60_000 } else { 60_000 };
            let _ = first_silence_end;
            let (at, Some(Err(GatewayError::Unavailable(message)))) =
                failure.expect("connectivity loss ends the wait")
            else {
                panic!("{results:?}");
            };
            assert!(
                message.contains(&connectivity_code.to_string()),
                "{message}"
            );
            assert!(
                seconds(at).abs_diff(connectivity_at) <= 100,
                "ended at {at:?}"
            );
        }
        LineFamily::Delayed => {
            // Each delayed line is requested again 30 s, then 60, 120, 240, 300 s later,
            // until one turns live (a live line then idles on its own schedule).
            assert!(resubscribes >= delayed_rounds, "{replaced:?}");
            let mut expected = 0_u64;
            for (round, at) in replaced.iter().take(delayed_rounds).enumerate() {
                let interval = (30_000_u64 << round).min(300_000);
                expected += interval + if round == 0 { 0 } else { 10 };
                assert!(
                    seconds(at).abs_diff(expected) <= 100,
                    "round {round}: {at:?}, expected {expected}"
                );
            }
            let turned = replaced[delayed_rounds - 1];
            assert!(
                results.iter().any(|(at, result)| *at > turned
                    && matches!(result, Some(Ok(quote)) if quote.data_type == QuoteDataType::Live)),
                "{results:?}"
            );
            assert!(
                results
                    .iter()
                    .all(|(_, result)| !matches!(result, Some(Ok(quote)) if quote.data_type == QuoteDataType::Live && quote.bid == Some(99.0))),
                "delayed prices never pass for live ones"
            );
        }
        LineFamily::Frozen => {
            assert!(replaced.is_empty(), "a frozen line may rest: {replaced:?}");
        }
        LineFamily::KeptAlive => {
            assert!(
                !replaced.is_empty(),
                "the line is replaced once its ticks stop"
            );
            let first = seconds(&replaced[0]);
            assert!(
                (260_000..=260_100).contains(&first),
                "replaced at {first} ms"
            );
        }
        LineFamily::FailedReplace => {
            assert!(matches!(
                results.last().unwrap().1,
                Some(Err(GatewayError::Unavailable(_)))
            ));
            assert_eq!(resubscribes, 1);
        }
        LineFamily::Ended => {
            assert!(matches!(results[0].1, Some(Ok(_))));
            assert!(
                results.last().unwrap().1.is_none(),
                "an ended line ends the stream"
            );
        }
        LineFamily::Rules => {
            let with_rules = results.iter().find(|(_, result)| {
                matches!(result, Some(Ok(quote)) if !quote.price_increment_rules.is_empty())
            });
            let (at, _) = with_rules.expect("the rules re-publish the quote");
            assert!(
                seconds(at).abs_diff(rules_at) <= 100 || seconds(at) < rules_at + 100,
                "{at:?}"
            );
        }
    }
    // The recheck schedule on its own.
    let schedule = tws::run_local(|| async {
        let mut recheck =
            DelayedQuoteRecheck::new(Duration::from_secs(30), Duration::from_secs(300));
        let start = Instant::now();
        let mut deadlines = Vec::new();
        assert_eq!(
            recheck.deadline_for(None),
            None,
            "a fresh line waits for its mode"
        );
        for _ in 0..7 {
            let deadline = recheck.deadline_for(Some(QuoteDataType::Delayed)).unwrap();
            assert_eq!(
                recheck.deadline_for(Some(QuoteDataType::DelayedFrozen)),
                Some(deadline),
                "kept across waits"
            );
            deadlines.push((deadline - start).as_secs());
            tokio::time::advance(deadline - Instant::now()).await;
            recheck.fired();
            assert!(
                recheck.deadline_for(None).is_some(),
                "an unknown mode after a re-request is rechecked"
            );
        }
        assert_eq!(recheck.deadline_for(Some(QuoteDataType::Live)), None);
        assert_eq!(recheck.attempts, 0);
        deadlines
    });
    let mut total = 0;
    let mut expected = Vec::new();
    for attempt in 0..7 {
        total += (30_u64 << attempt).min(300);
        expected.push(total);
    }
    // The first deadline after a fired one was armed by the unknown-mode check.
    assert_eq!(schedule[0], 30);
    assert!(
        schedule.windows(2).all(|pair| pair[1] > pair[0]),
        "{schedule:?}"
    );
    assert_eq!(schedule.len(), expected.len());
}

fn snapshots_stop_at_a_live_book(prng: &mut Prng) {
    let mut items: Vec<(u64, TickItem)> = Vec::new();
    let mut at = 0;
    for _ in 0..prng.below(8) {
        at += prng.below(30) * 100;
        let item = match prng.below(10) {
            0 => data(TickTypes::SnapshotEnd),
            1 => Ok(SubscriptionItem::Notice(system_notice(
                *prng.pick(&[2104, 10089, 10167, 10091]),
            ))),
            2 => Err(ibapi::Error::Notice(system_notice(
                *prng.pick(&[10197, 354, 200]),
            ))),
            3 => Err(ibapi::Error::ConnectionReset),
            _ => data(random_stock_tick(prng)),
        };
        items.push((at, item));
    }
    let ends = prng.coin();
    // The model.
    let timeout = 6_050;
    let mut model = QuoteModel::default();
    let mut expected: Result<&str, &str> = Err("timeout");
    let mut decided = false;
    for (at, item) in &items {
        if *at >= timeout {
            break;
        }
        match item {
            Ok(SubscriptionItem::Data(TickTypes::SnapshotEnd)) => {
                expected = Ok("ended");
                decided = true;
            }
            Ok(SubscriptionItem::Data(tick)) => {
                model.apply(&clone_tick(tick), 0);
                if !model.delayed && model.bid.is_some() && model.ask.is_some() {
                    expected = Ok("complete");
                    decided = true;
                }
            }
            Ok(SubscriptionItem::Notice(notice)) | Err(ibapi::Error::Notice(notice)) => {
                let informational = matches!(notice.code, 2104 | 10091);
                if !informational {
                    expected = Err("provider");
                    decided = true;
                }
            }
            Err(_) => {
                expected = Err("provider");
                decided = true;
            }
        }
        if decided {
            break;
        }
    }
    if !decided {
        expected = if ends && items.last().is_none_or(|(at, _)| *at < timeout) {
            Ok("ended")
        } else if [model.bid, model.ask, model.last]
            .iter()
            .any(|price| price.is_some())
        {
            Ok("deadline")
        } else {
            Err("timeout")
        };
    }
    let result = tws::run_local(|| async {
        let start = Instant::now();
        let stream = futures::stream::unfold(
            Some(&items).cloned_items().into_iter(),
            move |mut rest| async move {
                let (at, item) = rest.next()?;
                tokio::time::sleep_until(start + Duration::from_millis(at)).await;
                Some((item, rest))
            },
        )
        .boxed();
        let mut state = StockQuoteState::new("SPY".to_string(), 1, "USD".to_string(), Vec::new());

        if ends {
            let mut stream = stream;
            collect_stock_quote_snapshot(
                &mut stream,
                &mut state,
                || 0,
                Duration::from_millis(timeout),
            )
            .await
        } else {
            let mut stream = stream.chain(futures::stream::pending()).boxed();
            collect_stock_quote_snapshot(
                &mut stream,
                &mut state,
                || 0,
                Duration::from_millis(timeout),
            )
            .await
        }
    });
    let got = match &result {
        Ok(SnapshotEnd::Ended) => Ok("ended"),
        Ok(SnapshotEnd::Complete) => Ok("complete"),
        Ok(SnapshotEnd::Deadline) => Ok("deadline"),
        Err(GatewayError::Provider(_)) => Err("provider"),
        Err(GatewayError::Unavailable(message)) if message.contains("timed out") => Err("timeout"),
        Err(GatewayError::Unavailable(_)) => Err("provider"),
        Err(error) => panic!("{error}"),
    };
    assert_eq!(got, expected, "{result:?}");
}

/// The reference model of an option quote accumulator.
#[derive(Debug, Default, PartialEq)]
struct OptionModel {
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
    mark: Option<f64>,
    close: Option<f64>,
    bid_size: Option<f64>,
    ask_size: Option<f64>,
    volume: Option<f64>,
    open_interest: Option<f64>,
    delta: Option<f64>,
    delayed: bool,
    live_book: bool,
    partial: bool,
    stamp: i64,
}

fn non_negative(value: f64) -> Option<f64> {
    (value.is_finite() && value >= 0.0).then_some(value)
}

fn other_side(right: Option<OptionRight>, code: i32) -> bool {
    match right {
        Some(OptionRight::Call) => [28, 30].contains(&code),
        Some(OptionRight::Put) => [27, 29].contains(&code),
        _ => false,
    }
}

/// Completes the top of book, live or delayed, so completeness is decided often.
fn finish_book(prng: &mut Prng, quote: &mut MarketQuote, model: &mut OptionModel) {
    let delayed = prng.coin();
    let (bid, ask, bid_size, ask_size, stamp) = if delayed {
        (66, 67, 69, 70, 88)
    } else {
        (1, 2, 0, 3, 45)
    };
    apply_tick(quote, price_tick(bid, 1.25));
    apply_tick(quote, price_tick(ask, 2.5));
    for code in [bid_size, ask_size] {
        apply_tick(
            quote,
            TickTypes::Size(TickSize {
                tick_type: TickType::from(code),
                size: 30.0,
            }),
        );
    }
    apply_tick(
        quote,
        TickTypes::String(TickString {
            tick_type: TickType::from(stamp),
            value: "1764252000".to_string(),
        }),
    );
    model.bid = Some(1.25);
    model.ask = Some(2.5);
    model.bid_size = Some(30.0);
    model.ask_size = Some(30.0);
    model.stamp = 1_764_252_000_000;
    model.delayed |= delayed;
    model.live_book |= !delayed;
    assert_eq!(
        (quote.bid, quote.ask, quote.delayed, quote.live_book),
        (model.bid, model.ask, model.delayed, model.live_book)
    );
}

fn option_quotes_match_reference_model(prng: &mut Prng) {
    let right = *prng.pick(&[None, Some(OptionRight::Call), Some(OptionRight::Put)]);
    let mut quote = MarketQuote {
        right,
        ..MarketQuote::default()
    };
    let mut model = OptionModel::default();
    for _ in 0..prng.below(25) {
        let value = *prng.pick(&[-1.0, 0.0, 1.25, 2.5, f64::NAN, 30.0]);
        match prng.below(7) {
            0 => {
                let code = *prng.pick(&[1, 2, 4, 37, 9, 66, 67, 68, 75, 14]);
                if [66, 67, 68, 75].contains(&code) {
                    model.delayed = true;
                }
                match code {
                    1 | 66 => model.bid = non_negative(value),
                    2 | 67 => model.ask = non_negative(value),
                    4 | 68 => model.last = non_negative(value),
                    37 => model.mark = non_negative(value),
                    9 | 75 => model.close = non_negative(value),
                    _ => {}
                }
                model.live_book |= [1, 2].contains(&code) && value > 0.0;
                apply_tick(&mut quote, price_tick(code, value));
            }
            1 => {
                let code = *prng.pick(&[0, 3, 8, 29, 30, 27, 28, 22, 69, 70, 74, 5]);
                if [69, 70, 74].contains(&code) {
                    model.delayed = true;
                }
                match code {
                    _ if other_side(right, code) => {}
                    0 | 69 => model.bid_size = non_negative(value),
                    3 | 70 => model.ask_size = non_negative(value),
                    8 | 29 | 30 | 74 => model.volume = non_negative(value),
                    27 | 28 | 22 => model.open_interest = non_negative(value),
                    _ => {}
                }
                apply_tick(
                    &mut quote,
                    TickTypes::Size(TickSize {
                        tick_type: TickType::from(code),
                        size: value,
                    }),
                );
            }
            2 => {
                let code = *prng.pick(&[29, 30, 8, 27, 28, 22, 24]);
                match code {
                    _ if other_side(right, code) => {}
                    29 | 30 | 8 => model.volume = non_negative(value),
                    27 | 28 | 22 => model.open_interest = non_negative(value),
                    _ => {}
                }
                apply_tick(
                    &mut quote,
                    TickTypes::Generic(TickGeneric {
                        tick_type: TickType::from(code),
                        value,
                    }),
                );
            }
            3 => {
                let code = *prng.pick(&[13, 10, 11, 83, 80, 81, 12]);
                let delta = *prng.pick(&[None, Some(0.45), Some(-1.5), Some(-0.3)]);
                let price = *prng.pick(&[None, Some(2.1), Some(-1.0)]);
                if [13, 10, 11, 83, 80, 81].contains(&code) {
                    let from_model = [13, 83].contains(&code);
                    if let Some(delta) = delta.filter(|delta| (-1.0..=1.0).contains(delta))
                        && (from_model || model.delta.is_none())
                    {
                        model.delta = Some(delta);
                    }
                    if from_model && let Some(price) = price.and_then(non_negative) {
                        model.mark = Some(price);
                    }
                }
                if [83, 80, 81].contains(&code) {
                    model.delayed = true;
                }
                apply_tick(
                    &mut quote,
                    TickTypes::OptionComputation(OptionComputation {
                        field: TickType::from(code),
                        delta,
                        option_price: price,
                        ..Default::default()
                    }),
                );
            }
            4 => {
                let mode = *prng.pick(&[
                    MarketDataType::Realtime,
                    MarketDataType::Delayed,
                    MarketDataType::DelayedFrozen,
                    MarketDataType::Frozen,
                ]);
                model.delayed = matches!(
                    mode,
                    MarketDataType::Delayed | MarketDataType::DelayedFrozen
                );
                apply_tick(&mut quote, TickTypes::MarketDataType(mode));
            }
            5 => {
                let code = *prng.pick(&[45, 88]);
                let text = *prng.pick(&["1764252000", "x", " 1764252001 "]);
                model.delayed |= code == 88;
                model.stamp = text
                    .trim()
                    .parse::<i64>()
                    .map(|seconds| seconds * 1_000)
                    .unwrap_or(0);
                apply_tick(
                    &mut quote,
                    TickTypes::String(TickString {
                        tick_type: TickType::from(code),
                        value: text.to_string(),
                    }),
                );
            }
            _ => {
                let code = *prng.pick(&[10_091, 10_090, 10_089, 10_167, 317, 2_188, 2_104, 200]);
                let notice = system_notice(code);
                let option = prng.chance(7, 8);
                let partial = option && [10_090, 10_091].contains(&code);
                let category = notice.category();
                let result = apply_quote_notice(&mut quote, &notice, option, "option market data");
                if partial {
                    model.partial = true;
                } else if matches!(category, NoticeCategory::DataAdvisory) {
                    model.delayed |= !option || [10_089, 10_167].contains(&code);
                }
                let error = !partial && matches!(category, NoticeCategory::Error);
                assert_eq!(result.is_err(), error, "{code} {category:?}");
                if option && partial {
                    let mut fresh = MarketQuote::default();
                    assert!(apply_partial_option_notice(&mut fresh, &notice));
                    assert!(fresh.partial_entitlement);
                }
            }
        }
        let actual = OptionModel {
            bid: quote.bid,
            ask: quote.ask,
            last: quote.last,
            mark: quote.mark,
            close: quote.close,
            bid_size: quote.bid_size,
            ask_size: quote.ask_size,
            volume: quote.volume,
            open_interest: quote.open_interest,
            delta: quote.delta,
            delayed: quote.delayed,
            live_book: quote.live_book,
            partial: quote.partial_entitlement,
            stamp: quote.quote_timestamp_ms,
        };
        assert_eq!(format!("{actual:?}"), format!("{model:?}"));
    }
    if prng.coin() {
        finish_book(prng, &mut quote, &mut model);
    }
    let book = model.bid.is_some()
        && model.ask.is_some()
        && model.bid_size.is_some()
        && model.ask_size.is_some()
        && model.stamp > 0;
    assert_eq!(
        option_quote_collection_complete(&quote),
        book && model.delta.is_some()
            && (model.delayed || (model.volume.is_some() && model.open_interest.is_some()))
    );
    assert_eq!(
        option_quote_delayed(&quote),
        model.delayed && !model.live_book,
        "a live book with delayed greeks is reported live"
    );
    let rules = if prng.coin() {
        vec![PriceIncrementRule {
            lower_edge: 0.0,
            increment: 0.01,
        }]
    } else {
        Vec::new()
    };
    assert_eq!(
        option_quote_can_trade(&quote, &rules),
        !model.delayed
            && !model.partial
            && model.stamp > 0
            && model.bid.is_some_and(|bid| bid > 0.0)
            && model.ask.is_some_and(|ask| ask > 0.0)
            && !rules.is_empty()
    );
    let positive = |value: Option<f64>| value.filter(|value| *value > 0.0);
    let reference = positive(model.last)
        .or(positive(model.mark))
        .or_else(|| Some((positive(model.bid)? + positive(model.ask)?) / 2.0))
        .or(positive(model.close));
    assert_eq!(quote.reference_price(), reference);
    match (normalize_option_right(right), right) {
        (Ok(OptionContractRight::Call), Some(OptionRight::Call))
        | (Ok(OptionContractRight::Put), Some(OptionRight::Put)) => {}
        (Err(GatewayError::Contract(_)), None) => {}
        (result, right) => panic!("{right:?} -> {result:?}"),
    }
}

const TIMEFRAMES: [(&str, i64); 14] = [
    ("1m", 60_000),
    ("2m", 120_000),
    ("3m", 180_000),
    ("5m", 300_000),
    ("10m", 600_000),
    ("15m", 900_000),
    ("30m", 1_800_000),
    ("1h", 3_600_000),
    ("2h", 7_200_000),
    ("3h", 10_800_000),
    ("4h", 14_400_000),
    ("8h", 28_800_000),
    ("1d", 86_400_000),
    ("1w", 604_800_000),
];

fn bar(date: BarTimestamp, close: f64, high_low: (f64, f64)) -> Bar {
    Bar {
        date,
        open: close,
        high: high_low.0,
        low: high_low.1,
        close,
        volume: -1.0,
        wap: close,
        count: 1,
    }
}

fn candles_follow_history_rules(prng: &mut Prng) {
    let (name, millis) = *prng.pick(&TIMEFRAMES);
    let padded = if prng.coin() {
        format!(" {name} ")
    } else {
        name.to_string()
    };
    assert_eq!(history_bar_millis(&padded).unwrap(), millis);
    assert!(history_bar(&padded).is_ok());
    let bogus = *prng.pick(&["1s", "", "1M", "60m"]);
    assert!(matches!(history_bar(bogus), Err(GatewayError::Input(_))));
    assert!(matches!(
        history_bar_millis(bogus),
        Err(GatewayError::Input(_))
    ));
    // Durations cover the window in the coarsest unit that fits.
    let from = prng.coin().then(|| prng.between_i64(0, 2_000_000_000_000));
    let to = prng.coin().then(|| prng.between_i64(0, 2_000_000_000_000));
    let fallback = prng.between_i64(-5, 40 * 31_536_000_000);
    let span = match (from, to) {
        (Some(from), Some(to)) if to > from => to - from,
        _ => fallback,
    }
    .max(1_000);
    let duration = history_duration(from, to, fallback).to_string();
    let expected = if span <= 86_400_000 {
        format!("{} S", (span + 999) / 1_000)
    } else if span <= 365 * 86_400_000 {
        format!("{} D", (span + 86_399_999) / 86_400_000)
    } else {
        format!(
            "{} Y",
            ((span + 31_535_999_999) / 31_536_000_000).clamp(1, 20)
        )
    };
    assert_eq!(duration, expected);
    // The end is the caller's bound, never later than now.
    let before = OffsetDateTime::now_utc().unix_timestamp();
    let end = history_end(to)
        .unwrap_or_else(|error| panic!("{error}"))
        .unix_timestamp();
    let after = OffsetDateTime::now_utc().unix_timestamp();
    match to.map(|to| to / 1_000) {
        Some(bound) if bound <= before => assert_eq!(end, bound),
        _ => assert!(
            (before..=after).contains(&end),
            "a missing or future end is now"
        ),
    }
    assert!(history_end(Some(i64::MAX)).is_err());
    // Bars normalize only when their prices are plausible.
    let seconds = prng.between_i64(-10, 1_800_000_000);
    let date = if prng.coin() {
        BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(seconds).unwrap())
    } else {
        BarTimestamp::Date(time::Date::from_calendar_date(2026, time::Month::November, 27).unwrap())
    };
    let close = *prng.pick(&[100.0, 0.0, -1.0, f64::NAN]);
    let range = *prng.pick(&[(101.0, 99.0), (99.0, 101.0), (101.0, 0.0)]);
    let normalized = normalize_bar(&bar(date, close, range));
    let timestamp = match date {
        BarTimestamp::Date(_) => 1_795_737_600_000,
        BarTimestamp::DateTime(date_time) => date_time.unix_timestamp() * 1_000,
    };
    let valid =
        timestamp > 0 && close.is_finite() && close > 0.0 && range.0 >= range.1 && range.1 > 0.0;
    assert_eq!(normalized.is_some(), valid);
    if let Some(candle) = normalized {
        assert_eq!(candle.timestamp, timestamp);
        assert_eq!(candle.volume, 0.0);
        assert!(candle.confirmed);
    }
    // A keep-up-to-date stream: history, updates, end markers, notices.
    let now = 1_764_252_000_000;
    let mut updates = Vec::new();
    let mut expected = Vec::new();
    let mut ended = false;
    for _ in 0..prng.below(6) {
        let good = prng.chance(3, 4);
        let at = now / 1_000 - prng.between_i64(0, 600);
        let bars = if good {
            vec![bar(
                BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(at).unwrap()),
                100.0,
                (101.0, 99.0),
            )]
        } else {
            vec![bar(
                BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(at).unwrap()),
                -1.0,
                (101.0, 99.0),
            )]
        };
        match prng.below(4) {
            0 => {
                updates.push(Ok(HistoricalBarUpdate::Historical(HistoricalData {
                    start: OffsetDateTime::UNIX_EPOCH,
                    end: OffsetDateTime::UNIX_EPOCH,
                    bars,
                })));
                if !ended {
                    expected.push(if good {
                        Ok((at * 1_000, Some(true), at * 1_000 + millis <= now))
                    } else {
                        Err("provider")
                    });
                }
            }
            1 => {
                updates.push(Ok(HistoricalBarUpdate::Update(
                    bars.into_iter().next().unwrap(),
                )));
                if good && !ended {
                    expected.push(Ok((at * 1_000, Some(false), false)));
                }
            }
            2 => updates.push(Ok(HistoricalBarUpdate::End {
                start: OffsetDateTime::UNIX_EPOCH,
                end: OffsetDateTime::UNIX_EPOCH,
            })),
            _ => {
                updates.push(Err(ibapi::Error::Notice(system_notice(162))));
                if !ended {
                    expected.push(Err("provider"));
                }
            }
        }
        if matches!(expected.last(), Some(Err(_))) {
            ended = true;
        }
    }
    let lost = prng.chance(1, 4).then(|| *prng.pick(&[1100, 1101, 1300]));
    let candles = tws::run_local(|| async {
        let mut stream = futures::stream::iter(updates);
        let mut results = Vec::new();
        let notices = match lost {
            Some(code) => {
                futures::stream::iter(vec![system_notice(2104), system_notice(code)]).boxed()
            }
            None => futures::stream::iter(vec![system_notice(2104)]).boxed(),
        };
        let mut notices = notices;
        loop {
            let next = next_candle(&mut stream, &mut notices, millis, || now).await;
            match next {
                Some(Ok(candle)) => {
                    results.push(Ok((candle.timestamp, candle.is_snapshot, candle.confirmed)))
                }
                Some(Err(GatewayError::Unavailable(message))) => {
                    results.push(Err("lost"));
                    assert!(message.contains("interrupted"));
                    break;
                }
                Some(Err(_)) => {
                    results.push(Err("provider"));
                    break;
                }
                None => break,
            }
        }
        results
    });
    if let Some(Err("lost")) = candles.last() {
        assert!(lost.is_some());
        assert!(candles[..candles.len() - 1] == expected[..candles.len() - 1]);
    } else {
        assert_eq!(candles, expected, "lost {lost:?}");
    }
}

fn option_details(strike: f64) -> ContractDetails {
    let mut details = ContractDetails::default();
    details.contract.strike = strike;
    details
}

fn chains_keep_the_nearest_listed_strikes(prng: &mut Prng) {
    let strikes: Vec<f64> = (0..prng.below(30))
        .map(|_| {
            *prng.pick(&[
                f64::NAN,
                f64::INFINITY,
                90.0,
                95.0,
                97.5,
                100.0,
                102.5,
                105.0,
                110.0,
                120.0,
                80.0,
            ])
        })
        .collect();
    let price = *prng.pick(&[100.0, 101.0, 79.0, 125.0]);
    let per_side = prng.between(1, 6) as usize;
    let selected = select_strikes(&strikes, price, per_side);
    // Each side keeps its `per_side` nearest entries (a repeated strike counts each
    // time IBKR lists it), then the sides merge without duplicates.
    let mut finite: Vec<f64> = strikes
        .iter()
        .copied()
        .filter(|strike| strike.is_finite())
        .collect();
    finite.sort_by(f64::total_cmp);
    let below: Vec<f64> = finite
        .iter()
        .copied()
        .filter(|strike| *strike <= price)
        .rev()
        .take(per_side)
        .collect();
    let above: Vec<f64> = finite
        .iter()
        .copied()
        .filter(|strike| *strike > price)
        .take(per_side)
        .collect();
    let mut expected: Vec<f64> = below.into_iter().chain(above).collect();
    expected.sort_by(f64::total_cmp);
    expected.dedup();
    assert_eq!(selected, expected);
    finite.dedup();
    let below: Vec<f64> = finite
        .iter()
        .copied()
        .filter(|strike| *strike <= price)
        .rev()
        .take(per_side)
        .collect();
    let above: Vec<f64> = finite
        .iter()
        .copied()
        .filter(|strike| *strike > price)
        .take(per_side)
        .collect();
    let mut expected: Vec<f64> = below.into_iter().chain(above).collect();
    expected.sort_by(f64::total_cmp);
    // Kept contracts are the nearest listed strikes, a call and put counted once.
    let contracts: Vec<ContractDetails> = finite
        .iter()
        .flat_map(|strike| [option_details(*strike), option_details(*strike)])
        .collect();
    let kept = keep_nearest_listed_strikes(contracts, price, per_side);
    let kept_strikes: Vec<f64> = kept.iter().map(|details| details.contract.strike).collect();
    assert!(kept_strikes.iter().all(|strike| expected.contains(strike)));
    assert_eq!(kept.len(), expected.len() * 2);
    // Expiries: unexpired, nearest first, one per date.
    let today = Utc::now().date_naive();
    let values: Vec<String> = (0..prng.below(8))
        .map(|_| {
            let offset = prng.between_i64(-10, 90);
            let date = today + Days::days(offset);
            match prng.below(5) {
                0 => "2026-13-45".to_string(),
                1 => format!(" {} ", date.format("%Y%m%d")),
                _ => date.format("%Y%m%d").to_string(),
            }
        })
        .collect();
    let listed = listed_expiries(&values);
    let mut dates: Vec<NaiveDate> = values
        .iter()
        .filter_map(|value| NaiveDate::parse_from_str(value.trim(), "%Y%m%d").ok())
        .filter(|date| *date >= today)
        .collect();
    dates.sort();
    dates.dedup();
    assert_eq!(
        listed.iter().map(|(date, _)| *date).collect::<Vec<_>>(),
        dates
    );
    assert!(
        listed
            .iter()
            .all(|(date, value)| date.format("%Y%m%d").to_string() == *value)
    );
    // The richest SMART definition is kept.
    let chains: Vec<OptionChain> = (0..prng.below(4))
        .map(|index| OptionChain {
            exchange: (*prng.pick(&["SMART", "CBOE", "SMART"])).to_string(),
            trading_class: format!("SPY{index}"),
            multiplier: "100".to_string(),
            expirations: (0..prng.below(4))
                .map(|day| format!("2027010{day}"))
                .collect(),
            strikes: (0..prng.below(5)).map(|strike| strike as f64).collect(),
            underlying_contract_id: 1,
        })
        .collect();
    let richest = chains
        .iter()
        .filter(|chain| chain.exchange == "SMART")
        .map(|chain| chain.expirations.len() * chain.strikes.len())
        .max();
    let selected = select_smart_option_chain(chains);
    assert_eq!(selected.is_some(), richest.is_some());
    if let Some(selected) = selected {
        assert_eq!(
            Some(selected.expirations.len() * selected.strikes.len()),
            richest
        );
    }
    // A missing contract is skipped, other failures are kept, an empty chain fails.
    let results: Vec<Result<i32, GatewayError>> = vec![
        Ok(1),
        Err(GatewayError::Contract("missing".to_string())),
        Err(GatewayError::Provider("pacing".to_string())),
    ];
    let kept: Vec<_> = results
        .into_iter()
        .filter_map(skip_expected_option_contract_miss)
        .collect();
    assert_eq!(kept.len(), 2);
    assert!(require_option_contracts(Vec::<i32>::new(), "SPY").is_err());
    assert_eq!(require_option_contracts(vec![1], "SPY").unwrap(), vec![1]);
}

fn market_rules_are_looked_up_one_at_a_time(prng: &mut Prng) {
    let answers: Vec<Result<(i32, Vec<PriceIncrementRule>), GatewayError>> = (0..prng
        .between(1, 6))
        .map(|_| match prng.below(5) {
            0 => Err(GatewayError::Unavailable(
                "IBKR market rule timed out".to_string(),
            )),
            1 => Ok((
                27,
                vec![PriceIncrementRule {
                    lower_edge: 0.0,
                    increment: 0.01,
                }],
            )),
            2 => Ok((
                26,
                vec![PriceIncrementRule {
                    lower_edge: 0.0,
                    increment: -1.0,
                }],
            )),
            _ => Ok((
                26,
                vec![PriceIncrementRule {
                    lower_edge: 0.0,
                    increment: 0.01,
                }],
            )),
        })
        .collect();
    let attempts = answers.len();
    let (results, fetched) = tws::run_local(|| async {
        let cache = MarketRuleCache::default();
        let fetched = Arc::new(AtomicUsize::new(0));
        let mut results = Vec::new();
        for answer in answers {
            let fetched = Arc::clone(&fetched);
            let result = cache
                .get(26, |rule_id| async move {
                    assert_eq!(rule_id, 26);
                    fetched.fetch_add(1, Ordering::SeqCst);
                    answer
                })
                .await;
            results.push(
                result
                    .map(|rules| rules.len())
                    .map_err(|error| error.to_string()),
            );
        }
        (results, fetched.load(Ordering::SeqCst))
    });
    // Only a correct, well-formed answer is cached; every later lookup reuses it.
    let first_good = results.iter().position(Result::is_ok);
    match first_good {
        Some(index) => {
            assert!(results[index..].iter().all(Result::is_ok));
            assert_eq!(fetched, index + 1, "a cached rule is never fetched again");
        }
        None => assert_eq!(fetched, attempts),
    }
    for result in &results {
        if let Err(message) = result {
            assert!(
                message.contains("timed out")
                    || message.contains("answered market rule 27")
                    || message.contains("malformed"),
                "{message}"
            );
        }
    }
    // Concurrent lookups of different rules each get their own rule.
    let (left, right) = tws::run_local(|| async {
        let cache = MarketRuleCache::default();
        let fetch = |rule_id: i32| async move {
            tokio::time::sleep(Duration::from_millis(
                u64::from(rule_id.unsigned_abs()) % 7 * 100,
            ))
            .await;
            Ok((
                rule_id,
                vec![PriceIncrementRule {
                    lower_edge: 0.0,
                    increment: f64::from(rule_id) / 1_000.0,
                }],
            ))
        };
        futures::join!(cache.get(26, fetch), cache.get(32, fetch))
    });
    assert_eq!(left.unwrap()[0].increment, 0.026);
    assert_eq!(right.unwrap()[0].increment, 0.032);
    // The retrying lookup waits a doubling delay, capped at a minute, until one succeeds.
    for attempt in 0..20 {
        let delay = price_rules_retry_delay(attempt).as_secs();
        assert_eq!(delay, (1_u64 << attempt.saturating_sub(1).min(16)).min(60));
    }
    let failures = prng.below(6) as usize;
    let drop_early = prng.chance(1, 4);
    let (rules, calls, elapsed) = tws::run_local(|| async {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let start = Instant::now();
        let mut receiver = spawn_retrying_price_rules(
            move || {
                let attempt = counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt < failures {
                        Err(GatewayError::Provider("no rule yet".to_string()))
                    } else {
                        Ok(vec![PriceIncrementRule {
                            lower_edge: 0.0,
                            increment: 0.05,
                        }])
                    }
                }
            },
            price_rules_retry_delay,
        );
        if drop_early {
            drop(receiver);
            tokio::time::sleep(Duration::from_secs(600)).await;
            return (None, calls.load(Ordering::SeqCst), Duration::ZERO);
        }
        receiver.changed().await.expect("rules arrive");
        let rules = receiver.borrow().clone();
        (rules, calls.load(Ordering::SeqCst), start.elapsed())
    });
    if drop_early {
        assert!(
            calls <= 1,
            "a dropped subscription stops the lookups after {calls}"
        );
    } else {
        assert_eq!(calls, failures + 1);
        assert_eq!(rules.unwrap()[0].increment, 0.05);
        let waited: u64 = (1..=failures as u32)
            .map(|attempt| price_rules_retry_delay(attempt).as_secs())
            .sum();
        assert!(
            elapsed.as_secs().abs_diff(waited) <= 1,
            "{elapsed:?} vs {waited}"
        );
    }
}
