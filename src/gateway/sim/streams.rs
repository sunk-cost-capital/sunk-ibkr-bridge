//! End-to-end simulations of market data through the gateway and the fake IB Gateway.
//!
//! Each scenario lists a stock, an option chain (SMART and exchange parameter rows,
//! expiries before and after today, strikes a later expiry does not list) and history
//! bars on the fake, decides how IBKR answers (the market-data mode it serves, missing
//! subscriptions, silent lookups, history errors and empty history), then runs random
//! quote streams, quote snapshots, option chains, option quotes, candle reads and candle
//! streams through the real `Gateway`, two at a time so their requests interleave.
//!
//! Every market-data request must reach the fake under the mode its kind requires
//! (delayed-frozen streams, real-time regulatory snapshots, delayed option and
//! underlying reads), whatever ran beside it. Quotes carry the fake's prices and the
//! mode IBKR served; a snapshot is live or refused; a chain lists only unexpired
//! expiries, contracts the fake lists on the nearest strikes, sorted, and refuses a
//! malformed expiry before connecting; candles are sorted, bounded and inside the
//! requested window, and empty only when IBKR has no well-formed bar there; every
//! read ends within its documented budget, a candle read or candle-stream setup
//! within `HISTORY_READ_BUDGET` even while the other holds the history lock and IBKR
//! leaves history unanswered.

use super::tws::{self, Instrument, OptionParams, Received, Script, Tick, Tws};
use crate::contract::{
    CandleRequest, OptionChainRequest, OptionContractRight, OptionQuoteRequest, PROTOCOL_VERSION,
    QuoteDataType, StockQuoteRequest,
};
use crate::gateway::{Gateway, GatewayConfig, GatewayError, HISTORY_READ_BUDGET};
use crate::sim_harness::{Prng, Simulation};
use chrono::{Duration as Days, Utc};
use std::time::Duration;
use tokio::time::Instant;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[Simulation::new(
    "gateway::streams::market_data_flows_through_the_gateway",
    market_data_flows_through_the_gateway,
)
.seeds(96)
.regressions(&[101])];

const STOCK: i32 = 756_733;
const FIRST_OPTION: i32 = 700_000;

/// How the fake serves the stock.
#[derive(Clone, Copy, Debug)]
struct Serving {
    mode: Option<i64>,
    missing_subscription: bool,
    bid: f64,
}

fn now_seconds() -> i64 {
    Utc::now().timestamp()
}

async fn start(prng: &mut Prng, serving: Serving) -> (Tws, Vec<String>) {
    let mut script = Script::calm(&["U1234567"]);
    script.contract_silence_per_mille = *prng.pick(&[0, 0, 30]);
    if prng.coin() {
        script.delay_per_mille = 200;
        script.max_delay = Duration::from_millis(1_500);
    }
    let fake = Tws::start(prng, script).await;
    let today = Utc::now().date_naive();
    let expiries: Vec<String> = [-3_i64, 5, 12, 40]
        .iter()
        .map(|days| (today + Days::days(*days)).format("%Y%m%d").to_string())
        .collect();
    {
        let mut book = fake.book();
        book.instruments.push(Instrument::stock(STOCK, "SPY", 26));
        book.market_rules.insert(26, vec![(0.0, 0.01)]);
        book.market_rules.insert(32, vec![(0.0, 0.01), (3.0, 0.05)]);
        let mut stock_ticks = Vec::new();
        if serving.missing_subscription {
            stock_ticks.push(Tick::Notice(10_089, "Requested market data requires additional subscription for API. Delayed market data is available.".to_string()));
        }
        if let Some(mode) = serving.mode {
            stock_ticks.push(Tick::Mode(mode));
        }
        let delayed = serving.mode.is_some_and(|mode| mode >= 3);
        let (bid, ask, last) = if delayed { (66, 67, 68) } else { (1, 2, 4) };
        stock_ticks.push(Tick::Price(bid, serving.bid));
        stock_ticks.push(Tick::Price(ask, serving.bid + 0.02));
        stock_ticks.push(Tick::Price(last, serving.bid + 0.01));
        stock_ticks.push(Tick::Text(45, now_seconds().to_string()));
        stock_ticks.push(Tick::SnapshotEnd);
        book.ticks.insert(STOCK, stock_ticks);
        book.option_params.insert(
            STOCK,
            vec![
                OptionParams {
                    exchange: "SMART".to_string(),
                    trading_class: "SPY".to_string(),
                    multiplier: "100".to_string(),
                    expirations: expiries.clone(),
                    strikes: (0..13).map(|step| 85.0 + step as f64 * 2.5).collect(),
                },
                OptionParams {
                    exchange: "CBOE".to_string(),
                    trading_class: "SPY".to_string(),
                    multiplier: "100".to_string(),
                    expirations: expiries[..2].to_vec(),
                    strikes: vec![100.0],
                },
            ],
        );
        let mut conid = FIRST_OPTION;
        for (index, expiry) in expiries.iter().enumerate() {
            for step in 0..13 {
                let strike = 85.0 + step as f64 * 2.5;
                // A later expiry lists only every second strike.
                if index > 1 && step % 2 == 1 {
                    continue;
                }
                for right in ["C", "P"] {
                    conid += 1;
                    let mut option = Instrument::stock(conid, "SPY", 32);
                    option.sec_type = "OPT";
                    option.expiry = expiry.clone();
                    option.strike = strike;
                    option.right = right;
                    option.multiplier = 100.0;
                    option.local_symbol = format!("SPY {expiry} {right}{strike}");
                    book.instruments.push(option);
                    let delayed = prng.chance(1, 4);
                    let mut ticks = vec![
                        Tick::Price(if delayed { 66 } else { 1 }, 1.2),
                        Tick::Price(if delayed { 67 } else { 2 }, 1.3),
                        Tick::Size(if delayed { 69 } else { 0 }, 10.0),
                        Tick::Size(if delayed { 70 } else { 3 }, 12.0),
                        Tick::Text(if delayed { 88 } else { 45 }, now_seconds().to_string()),
                    ];
                    if prng.coin() {
                        ticks.push(Tick::Generic(if right == "C" { 29 } else { 30 }, 500.0));
                        ticks.push(Tick::Generic(if right == "C" { 27 } else { 28 }, 2_000.0));
                        ticks.push(Tick::Option(13, Some(0.4), Some(1.25)));
                    }
                    if prng.chance(1, 10) {
                        ticks.insert(
                            0,
                            Tick::Notice(
                                10_091,
                                "Part of requested market data requires additional subscriptions"
                                    .to_string(),
                            ),
                        );
                    }
                    book.ticks.insert(conid, ticks);
                }
            }
        }
        let now = now_seconds();
        book.history = (0..prng.below(40))
            .map(|index| (now - 60 * (40 - index as i64), 100.0 + index as f64 / 10.0))
            .collect();
        if prng.chance(1, 8) {
            book.history.push((now - 30, -1.0));
        }
        book.history_updates = vec![(now - 5, 101.0)];
        book.history_error = match prng.below(10) {
            0 => Some((162, "Historical Market Data Service error message:HMDS query returned no data: SPY@SMART Trades".to_string())),
            1 => Some((162, "Historical data request pacing violation".to_string())),
            _ => None,
        };
        book.history_silent = prng.chance(1, 6);
    }
    (fake, expiries)
}

/// One market-data read the scenario runs.
enum Read {
    QuoteStream(StockQuoteRequest),
    Snapshot(StockQuoteRequest),
    Chain(OptionChainRequest),
    OptionQuote(OptionQuoteRequest),
    Candles(CandleRequest),
    CandleStream(CandleRequest),
}

fn random_read(prng: &mut Prng, expiries: &[String]) -> Read {
    let stock = |prng: &mut Prng| StockQuoteRequest {
        symbol: (*prng.pick(&["SPY", " spy ", "BRK B", ""])).to_string(),
        conid: *prng.pick(&[None, Some(i64::from(STOCK)), Some(-1)]),
    };
    let candles = |prng: &mut Prng| {
        let now = Utc::now().timestamp_millis();
        CandleRequest {
            version: PROTOCOL_VERSION,
            symbol: (*prng.pick(&["SPY", "SPY", "bad symbol!"])).to_string(),
            conid: *prng.pick(&[None, Some(i64::from(STOCK))]),
            timeframe: (*prng.pick(&["1m", "5m", "1d", "7m"])).to_string(),
            from: prng.coin().then(|| now - 20 * 60_000),
            to: prng.coin().then(|| now - 5 * 60_000),
            limit: *prng.pick(&[None, Some(5), Some(0), Some(5_000)]),
        }
    };
    match prng.below(6) {
        0 => Read::QuoteStream(stock(prng)),
        1 => Read::Snapshot(stock(prng)),
        2 => Read::Chain(OptionChainRequest {
            version: PROTOCOL_VERSION,
            symbol: "SPY".to_string(),
            max_strikes_per_side: *prng.pick(&[1, 2, 4, 0, 21]),
            expiry: match prng.below(5) {
                0 => Some("2026-1-5".to_string()),
                1 => Some(
                    (Utc::now().date_naive() + Days::days(400))
                        .format("%Y-%m-%d")
                        .to_string(),
                ),
                2 | 3 => {
                    let listed = &expiries[1 + prng.index(expiries.len() - 1)];
                    Some(format!(
                        "{}-{}-{}",
                        &listed[..4],
                        &listed[4..6],
                        &listed[6..]
                    ))
                }
                _ => None,
            },
        }),
        3 => {
            let listed = i64::from(FIRST_OPTION + 1) + prng.below(40) as i64;
            Read::OptionQuote(OptionQuoteRequest {
                version: PROTOCOL_VERSION,
                conid: *prng.pick(&[listed, i64::from(STOCK), 0, i64::from(i32::MAX) + 7]),
            })
        }
        4 => Read::Candles(candles(prng)),
        _ => Read::CandleStream(candles(prng)),
    }
}

/// Runs one read and checks it against the fake.
async fn run_read(gateway: &Gateway, fake: &Tws, serving: Serving, read: Read) {
    let started = Instant::now();
    match read {
        Read::QuoteStream(request) => {
            let result = gateway.stock_quote_stream(request.clone()).await;
            match result {
                Ok(mut subscription) => {
                    let quote =
                        tokio::time::timeout(Duration::from_secs(10), subscription.next()).await;
                    if let Ok(Some(Ok(quote))) = quote {
                        assert_eq!(quote.conid, i64::from(STOCK));
                        assert_eq!(quote.symbol, "SPY", "the canonical symbol");
                        let expected = match serving.mode {
                            Some(1) => QuoteDataType::Live,
                            Some(2) => QuoteDataType::Frozen,
                            Some(3) => QuoteDataType::Delayed,
                            Some(_) => QuoteDataType::DelayedFrozen,
                            None => QuoteDataType::Live,
                        };
                        assert!(
                            serving.mode.is_none() || quote.data_type == expected,
                            "{quote:?} under {serving:?}"
                        );
                        assert!(quote.bid.is_none_or(|bid| bid == serving.bid));
                    }
                    subscription.cancel().await;
                }
                Err(GatewayError::Input(_)) => {
                    let ticker_only = request.conid.is_none_or(|conid| conid <= 0);
                    assert!(
                        request.symbol.trim().is_empty()
                            || (ticker_only && request.symbol.trim().contains(' ')),
                        "{request:?}"
                    );
                }
                Err(error) => refused_contracts_never_reach_ibkr(&error),
            }
        }
        Read::Snapshot(request) => {
            let result = gateway.stock_quote_snapshot(request).await;
            assert!(
                started.elapsed() <= Duration::from_secs(16),
                "the snapshot budget held"
            );
            match result {
                Ok(quote) => {
                    assert_eq!(quote.data_type, QuoteDataType::Live);
                    assert!(
                        !serving.missing_subscription && serving.mode.is_none_or(|mode| mode == 1),
                        "{serving:?}"
                    );
                    assert_eq!(quote.price_increment_rules.len(), 1);
                }
                Err(GatewayError::Provider(message)) => {
                    assert!(
                        serving.missing_subscription
                            || serving.mode.is_some_and(|mode| mode != 1)
                            || message.contains("failed"),
                        "{message} under {serving:?}"
                    );
                }
                Err(error) => refused_contracts_never_reach_ibkr(&error),
            }
        }
        Read::Chain(request) => {
            let malformed = request.expiry.as_deref() == Some("2026-1-5");
            let max_strikes_per_side = request.max_strikes_per_side;
            let expiry = request.expiry.clone();
            let result = gateway.option_chain(request).await;
            // One chain at a time: a chain may queue behind the other read's chain.
            assert!(
                started.elapsed() <= Duration::from_secs(91),
                "the chain budget held"
            );
            if malformed {
                assert!(matches!(result, Err(GatewayError::Input(_))));
                return;
            }
            match result {
                Ok(chain) => {
                    assert!((1..=20).contains(&max_strikes_per_side));
                    let today = Utc::now().date_naive().format("%Y-%m-%d").to_string();
                    assert!(chain.expirations.iter().all(|expiry| *expiry >= today));
                    assert!(chain.expirations.windows(2).all(|pair| pair[0] < pair[1]));
                    let book = fake.book();
                    for contract in &chain.contracts {
                        let listed = book
                            .instruments
                            .iter()
                            .find(|instrument| i64::from(instrument.conid) == contract.conid)
                            .expect("a listed contract");
                        assert_eq!(listed.strike, contract.strike);
                        assert_eq!(
                            contract.right,
                            if listed.right == "C" {
                                OptionContractRight::Call
                            } else {
                                OptionContractRight::Put
                            }
                        );
                        assert_eq!(contract.multiplier, 100.0);
                        if contract.can_trade {
                            assert!(
                                !contract.delayed && !contract.price_increment_rules.is_empty()
                            );
                        }
                    }
                    let strikes: Vec<f64> = chain
                        .contracts
                        .iter()
                        .map(|contract| contract.strike)
                        .collect();
                    let mut distinct = strikes.clone();
                    distinct.dedup();
                    let below = distinct
                        .iter()
                        .filter(|strike| **strike <= chain.underlying_price)
                        .count();
                    assert!(
                        below <= max_strikes_per_side
                            && distinct.len() - below <= max_strikes_per_side,
                        "{distinct:?} around {}",
                        chain.underlying_price
                    );
                    assert!(chain.contracts.windows(2).all(|pair| (
                        pair[0].expiry.as_str(),
                        pair[0].strike
                    ) <= (
                        pair[1].expiry.as_str(),
                        pair[1].strike
                    )));
                    if let Some(expiry) = &expiry {
                        assert!(
                            chain
                                .contracts
                                .iter()
                                .all(|contract| contract.expiry == *expiry)
                        );
                    }
                }
                Err(GatewayError::Input(_)) => assert!(!(1..=20).contains(&max_strikes_per_side)),
                Err(GatewayError::Contract(message)) => {
                    assert!(expiry.is_some() || message.contains("option"), "{message}");
                }
                Err(error) => refused_contracts_never_reach_ibkr(&error),
            }
        }
        Read::OptionQuote(request) => {
            let conid = request.conid;
            let result = gateway.option_quote(request).await;
            assert!(
                started.elapsed() <= Duration::from_secs(16),
                "the option quote budget held"
            );
            let option = conid > i64::from(FIRST_OPTION) && conid <= i64::from(FIRST_OPTION + 200);
            match result {
                Ok(response) => {
                    assert!(option);
                    assert_eq!(response.contract.conid, conid);
                    assert_eq!(response.underlying_symbol, "SPY");
                    if response.contract.can_trade {
                        assert!(
                            !response.contract.delayed && response.contract.quote_timestamp_ms > 0
                        );
                        assert!(!response.contract.price_increment_rules.is_empty());
                    } else {
                        assert!(response.contract.price_increment_rules.is_empty());
                    }
                }
                Err(GatewayError::Input(_)) => assert!(conid <= 0 || conid > i64::from(i32::MAX)),
                Err(GatewayError::Contract(_)) => {
                    assert!(!option || fake.book().script.contract_silence_per_mille > 0)
                }
                Err(error) => refused_contracts_never_reach_ibkr(&error),
            }
        }
        Read::Candles(request) => {
            let result = gateway.candles(request.clone()).await;
            assert!(
                started.elapsed() <= HISTORY_READ_BUDGET + Duration::from_millis(50),
                "a candle read, its wait for the history lock included, ended within its budget: {:?}",
                started.elapsed()
            );
            match result {
                Ok(candles) => {
                    assert!(
                        candles
                            .windows(2)
                            .all(|pair| pair[0].timestamp <= pair[1].timestamp)
                    );
                    let limit = request.limit.unwrap_or(500).clamp(1, 1_000);
                    assert!(candles.len() <= limit);
                    for candle in &candles {
                        assert!(request.from.is_none_or(|from| candle.timestamp >= from));
                        assert!(request.to.is_none_or(|to| candle.timestamp < to));
                        assert!(candle.close > 0.0 && candle.high >= candle.low);
                    }
                    if candles.is_empty() {
                        let book = fake.book();
                        let no_data = book.history_error.as_ref().is_some_and(|(_, message)| {
                            message.contains("HMDS query returned no data")
                        });
                        let in_window = book.history.iter().any(|(seconds, close)| {
                            let at = seconds * 1_000;
                            *close > 0.0
                                && request.from.is_none_or(|from| at >= from)
                                && request.to.is_none_or(|to| at < to)
                        });
                        assert!(
                            no_data || !in_window,
                            "a candle read is empty only when IBKR has no bars in the window"
                        );
                    }
                }
                Err(GatewayError::Input(_)) => {
                    assert!(request.symbol.contains(' ') || request.timeframe == "7m");
                }
                Err(error) => refused_contracts_never_reach_ibkr(&error),
            }
        }
        Read::CandleStream(request) => {
            let result = gateway.candle_stream(request.clone()).await;
            assert!(
                started.elapsed() <= HISTORY_READ_BUDGET + Duration::from_millis(50),
                "a candle stream setup ended within its budget: {:?}",
                started.elapsed()
            );
            if let Ok(mut subscription) = result {
                let next = tokio::time::timeout(Duration::from_secs(10), subscription.next()).await;
                if let Ok(Some(Ok(candle))) = next {
                    assert!(candle.is_snapshot.is_some());
                    assert!(candle.close > 0.0);
                }
                subscription.cancel().await;
            } else if let Err(GatewayError::Input(_)) = result {
                assert!(request.symbol.contains(' ') || request.timeframe == "7m");
            }
        }
    }
}

fn market_data_flows_through_the_gateway(prng: &mut Prng) {
    let serving = Serving {
        mode: *prng.pick(&[None, Some(1), Some(1), Some(2), Some(3), Some(4)]),
        missing_subscription: prng.chance(1, 6),
        bid: 100.0 + prng.below(400) as f64 / 100.0,
    };
    tws::run(|| async move {
        let (fake, expiries) = start(prng, serving).await;
        let gateway =
            Gateway::new(GatewayConfig::new(vec![fake.address], 17_654).unwrap()).unwrap();
        // A malformed chain expiry is refused before any connection.
        let refused = gateway
            .option_chain(OptionChainRequest {
                version: PROTOCOL_VERSION,
                symbol: "SPY".to_string(),
                max_strikes_per_side: 2,
                expiry: Some("2026-02-30".to_string()),
            })
            .await;
        assert!(matches!(refused, Err(GatewayError::Input(_))));
        assert_eq!(fake.book().connections, 0, "nothing was connected for it");
        // Reads never take the order lock: they finish while an order holds it.
        let operation = std::sync::Arc::clone(&gateway.operation);
        let _held = if prng.coin() {
            Some(operation.lock().await)
        } else {
            None
        };
        for _ in 0..prng.between(1, 4) {
            let first = random_read(prng, &expiries);
            let second = random_read(prng, &expiries);
            let from = fake.book().received.len();
            futures::join!(
                run_read(&gateway, &fake, serving, first),
                run_read(&gateway, &fake, serving, second)
            );
            // Each request went out under its own mode, whatever ran beside it.
            let book = fake.book();
            for received in &book.received[from..] {
                if let Received::MarketData {
                    conid,
                    mode,
                    snapshot,
                    regulatory,
                    generic,
                } = received
                {
                    let expected = if *regulatory {
                        1
                    } else if *conid == STOCK && !*snapshot {
                        4
                    } else {
                        3
                    };
                    assert_eq!(*mode, expected, "{received:?}");
                    if *conid != STOCK {
                        assert_eq!(
                            generic, "100,101",
                            "option lines ask for volume and interest"
                        );
                    }
                }
            }
        }
    });
}

/// IB Gateway reports an option's last trade date with its time and zone; a contract sent
/// back that way is refused (10372), which once failed every option quote.
fn refused_contracts_never_reach_ibkr(error: &GatewayError) {
    assert!(
        !error.to_string().contains("last trade date"),
        "a contract went back with IB Gateway's last trade date: {error}"
    );
}
