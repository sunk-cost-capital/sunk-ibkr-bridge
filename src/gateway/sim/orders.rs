//! Simulations of order validation, construction, reports and reconciliation.
//!
//! Validation scenarios start from a valid request of every order type and apply random
//! mutations (wrong provider or reference, blank connection ids, caps, post-only,
//! reduce-only with protection or without quantity, bad sizes, fractional options,
//! sides, unknown types, missing, extra and non-finite prices, trailing fields, time in
//! force, auctions outside their rules, algos, and every way a bracket can be wrong).
//! `validate_order_request` must accept exactly the requests a model of the documented
//! rules accepts, and refuse the rest with an input error. Every accepted request is
//! built into a TWS order whose fields map from the request, and reading that order back
//! as an open order reports the request's type, time in force, algo, side and prices.
//!
//! Price scenarios check increment validation and alignment against their rules: an
//! aligned price is on the grid, never further from the entry than requested. Report
//! scenarios normalize random open orders and positions (bad identities, quantities,
//! multipliers, unknown types, algos and groups). Reconciliation scenarios match random
//! order and execution snapshots by exact reference and account. Cancellation scenarios
//! replay scripted cancel streams, with item timing, under paused time against a model
//! of IBKR's 202 grace. Event scenarios map every status, open-order and execution
//! report to its single-order outcome and bracket child state.

use super::{Shape, customer_order_id, valid_request};
use crate::contract::{
    AdaptivePriority, AlgoStrategy, CancelOrderRequest, InstrumentKind, OrderAlgo, OrderProtection,
    OrderRequest, OrderType, PROTOCOL_VERSION, PriceIncrementRule, ProtectionLegRequest,
    ReconcileOrderRequest, ReconcileOrderState,
};
use crate::gateway::*;
use crate::sim_harness::{Prng, Simulation};
use ibapi::contracts::{Contract, SecurityType, TagValue};
use ibapi::orders::{
    Action, CancelOrder, ExecutionData, OcaType, Order, OrderData, OrderState, OrderStatus,
    OrderStatusKind, PlaceOrder, TimeInForce,
};
use ibapi::prelude::SubscriptionItem;
use std::time::Duration;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::orders::validation_matches_the_documented_rules",
        validation_matches_the_documented_rules,
    )
    .seeds(4096),
    Simulation::new(
        "gateway::orders::prices_align_onto_the_increment_toward_the_entry",
        prices_align_onto_the_increment_toward_the_entry,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::orders::reports_normalize_or_fail_closed",
        reports_normalize_or_fail_closed,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::orders::reconciliation_matches_exact_references",
        reconciliation_matches_exact_references,
    )
    .seeds(512),
    Simulation::new(
        "gateway::orders::cancellations_settle_on_ibkrs_answer",
        cancellations_settle_on_ibkrs_answer,
    )
    .seeds(512),
    Simulation::new(
        "gateway::orders::events_map_to_stable_outcomes",
        events_map_to_stable_outcomes,
    )
    .seeds(512),
];

const ACCOUNT: &str = "U1234567";

fn model_reference(value: &str) -> bool {
    let Some(suffix) = value.strip_prefix("sunk-") else {
        return false;
    };
    suffix.len() == 36
        && suffix.char_indices().all(|(index, character)| {
            if [8, 13, 18, 23].contains(&index) {
                character == '-'
            } else {
                character.is_ascii_digit() || ('a'..='f').contains(&character)
            }
        })
}

fn positive(value: Option<f64>) -> bool {
    value.is_some_and(|value| value.is_finite() && value > 0.0)
}

/// Whether the documented rules accept a request.
fn model_valid(request: &OrderRequest) -> bool {
    let Some(order_type) = OrderType::ALL
        .into_iter()
        .find(|order_type| order_type.wire_name() == request.order_type)
    else {
        return false;
    };
    let option = request.instrument_kind == InstrumentKind::Option;
    let tif = request.time_in_force.as_str();
    let basics = request.provider == "ibkr"
        && model_reference(&request.customer_order_id)
        && request
            .connection_id
            .as_deref()
            .is_none_or(|value| !value.trim().is_empty() && value.len() <= 128)
        && request.market_slippage_bps.is_none_or(|bps| bps <= 10_000)
        && !request.post_only
        && !(request.reduce_only && (request.protection.is_some() || request.quantity.is_none()))
        && request.size_usd.is_finite()
        && request.size_usd > 0.0
        && request
            .quantity
            .is_none_or(|quantity| quantity.is_finite() && quantity > 0.0)
        && (!option
            || request
                .quantity
                .is_some_and(|quantity| quantity.fract() == 0.0))
        && matches!(request.side.as_str(), "buy" | "sell");
    if !basics {
        return false;
    }
    let limit = matches!(
        order_type,
        OrderType::Limit
            | OrderType::StopLimit
            | OrderType::LimitIfTouched
            | OrderType::LimitOnOpen
            | OrderType::LimitOnClose
    );
    let stop = matches!(
        order_type,
        OrderType::StopMarket
            | OrderType::StopLimit
            | OrderType::MarketIfTouched
            | OrderType::LimitIfTouched
    );
    let trailing = matches!(
        order_type,
        OrderType::TrailingStop | OrderType::TrailingStopLimit
    );
    let auction = matches!(
        order_type,
        OrderType::MarketOnOpen
            | OrderType::LimitOnOpen
            | OrderType::MarketOnClose
            | OrderType::LimitOnClose
    );
    let at_market = matches!(
        order_type,
        OrderType::Market
            | OrderType::StopMarket
            | OrderType::TrailingStop
            | OrderType::MarketIfTouched
            | OrderType::MarketOnOpen
            | OrderType::MarketOnClose
    );
    let fields = !(request.reduce_only
        && !matches!(
            order_type,
            OrderType::Market | OrderType::Limit | OrderType::StopMarket | OrderType::StopLimit
        ))
        && !(at_market && request.market_slippage_bps.is_some())
        && if limit {
            positive(request.limit_price)
        } else {
            request.limit_price.is_none()
        }
        && if stop {
            positive(request.stop_price)
        } else {
            request.stop_price.is_none()
        }
        && if trailing {
            request
                .trailing_percent
                .is_some_and(|percent| percent.is_finite() && percent > 0.0 && percent < 100.0)
        } else {
            request.trailing_percent.is_none()
        }
        && if order_type == OrderType::TrailingStopLimit {
            positive(request.limit_offset)
        } else {
            request.limit_offset.is_none()
        }
        && (matches!(order_type, OrderType::Market | OrderType::Limit)
            || request.quantity.is_some())
        && matches!(tif, "day" | "gtc" | "ioc" | "fok")
        && (!auction || (!option && tif == "day" && !request.outside_rth))
        && (request.algo.is_none()
            || (matches!(order_type, OrderType::Market | OrderType::Limit) && tif == "day"));
    if !fields {
        return false;
    }
    let Some(protection) = &request.protection else {
        return true;
    };
    let legs: Vec<&ProtectionLegRequest> = [&protection.take_profit, &protection.stop_loss]
        .into_iter()
        .flatten()
        .collect();
    if legs.is_empty()
        || !matches!(order_type, OrderType::Market | OrderType::Limit)
        || tif == "ioc"
        || !request
            .quantity
            .is_some_and(|quantity| quantity.fract() == 0.0 && quantity >= 1.0)
    {
        return false;
    }
    let mut references = vec![request.customer_order_id.clone()];
    for leg in &legs {
        if !(leg.price.is_finite() && leg.price > 0.0)
            || !model_reference(&leg.customer_order_id)
            || references.contains(&leg.customer_order_id)
        {
            return false;
        }
        references.push(leg.customer_order_id.clone());
    }
    let long = request.side == "buy";
    let take_profit = protection.take_profit.as_ref().map(|leg| leg.price);
    let stop_loss = protection.stop_loss.as_ref().map(|leg| leg.price);
    if let (Some(take_profit), Some(stop_loss)) = (take_profit, stop_loss)
        && (if long {
            take_profit <= stop_loss
        } else {
            take_profit >= stop_loss
        })
    {
        return false;
    }
    if let Some(limit) = request.limit_price {
        if take_profit.is_some_and(|price| if long { price <= limit } else { price >= limit }) {
            return false;
        }
        if stop_loss.is_some_and(|price| if long { price >= limit } else { price <= limit }) {
            return false;
        }
    }
    true
}

/// Applies one random change that may or may not keep the request valid.
fn mutate(prng: &mut Prng, request: &mut OrderRequest) {
    let reference = customer_order_id(prng);
    match prng.below(30) {
        0 => request.provider = (*prng.pick(&["alpaca", "IBKR", ""])).to_string(),
        1 => {
            request.customer_order_id = (*prng.pick(&[
                "",
                "sunk-test",
                "0f8b6f1e-4c1d-4a53-9a3e-2d7f5c9b8e21",
                "sunk-0F8B6F1E-4C1D-4A53-9A3E-2D7F5C9B8E21",
                "sunk-0f8b6f1e4c1d4a539a3e2d7f5c9b8e21",
                "sunk-0f8b6f1e-4c1d-4a53-9a3e-2d7f5c9b8e21 ",
                "sunk-{0f8b6f1e-4c1d-4a53-9a3e-2d7f5c9b8e21}",
            ]))
            .to_string();
        }
        2 => {
            request.connection_id = Some(
                (*prng.pick(&["", "  ", "connection-1"])).to_string()
                    + &"x".repeat(*prng.pick(&[0, 200])),
            );
        }
        3 => request.market_slippage_bps = Some(*prng.pick(&[0, 10_000, 10_001, 25])),
        4 => request.post_only = true,
        5 => request.reduce_only = !request.reduce_only,
        6 => request.size_usd = *prng.pick(&[0.0, -5.0, f64::NAN, f64::INFINITY, 1.0]),
        7 => {
            request.quantity = *prng.pick(&[
                None,
                Some(0.0),
                Some(-1.0),
                Some(1.5),
                Some(f64::NAN),
                Some(3.0),
            ])
        }
        8 => request.side = (*prng.pick(&["BUY", "short", "", "sell"])).to_string(),
        9 => {
            request.order_type =
                (*prng.pick(&["MKT", "stop", "trailing", "limit", "market"])).to_string()
        }
        10 => {
            request.limit_price = *prng.pick(&[
                None,
                Some(0.0),
                Some(-2.0),
                Some(f64::INFINITY),
                Some(650.25),
            ])
        }
        11 => request.stop_price = *prng.pick(&[None, Some(0.0), Some(f64::NAN), Some(640.5)]),
        12 => {
            request.trailing_percent =
                *prng.pick(&[None, Some(0.0), Some(100.0), Some(2.5), Some(f64::NAN)])
        }
        13 => request.limit_offset = *prng.pick(&[None, Some(0.0), Some(0.5), Some(-0.5)]),
        14 => {
            request.time_in_force =
                (*prng.pick(&["day", "gtc", "ioc", "fok", "opg", "DAY", ""])).to_string()
        }
        15 => request.outside_rth = !request.outside_rth,
        16 => {
            request.algo = (!prng.chance(1, 3)).then_some(OrderAlgo {
                strategy: AlgoStrategy::Adaptive,
                priority: AdaptivePriority::Patient,
            });
        }
        17 => {
            request.instrument_kind = *prng.pick(&[InstrumentKind::Stock, InstrumentKind::Option])
        }
        18 => request.order_type = prng.pick(&OrderType::ALL).wire_name().to_string(),
        19 => {
            request.protection = Some(OrderProtection {
                take_profit: None,
                stop_loss: None,
            });
        }
        20 => {
            let leg = ProtectionLegRequest {
                price: *prng.pick(&[0.0, -1.0, f64::NAN, 700.0, 600.0, 650.25]),
                customer_order_id: if prng.coin() {
                    request.customer_order_id.clone()
                } else {
                    reference.clone()
                },
            };
            let protection = request.protection.get_or_insert(OrderProtection {
                take_profit: None,
                stop_loss: None,
            });
            if prng.coin() {
                protection.take_profit = Some(leg);
            } else {
                protection.stop_loss = Some(leg);
            }
        }
        21 => {
            if let Some(protection) = request.protection.as_mut() {
                let shared = protection
                    .take_profit
                    .as_ref()
                    .map(|leg| leg.customer_order_id.clone());
                if let (Some(shared), Some(stop)) = (shared, protection.stop_loss.as_mut()) {
                    stop.customer_order_id = shared;
                }
            }
        }
        22 => {
            if let Some(protection) = request.protection.as_mut()
                && let (Some(take_profit), Some(stop_loss)) = (
                    protection.take_profit.as_mut(),
                    protection.stop_loss.as_mut(),
                )
            {
                std::mem::swap(&mut take_profit.price, &mut stop_loss.price);
            }
        }
        23 => {
            if let Some(leg) = request
                .protection
                .as_mut()
                .and_then(|protection| protection.take_profit.as_mut())
            {
                leg.customer_order_id = "sunk-bad".to_string();
            }
        }
        _ => {}
    }
}

fn model_tif(request: &OrderRequest, order_type: OrderType) -> TimeInForce {
    if matches!(order_type, OrderType::MarketOnOpen | OrderType::LimitOnOpen) {
        return TimeInForce::OnOpen;
    }
    match request.time_in_force.as_str() {
        "day" => TimeInForce::Day,
        "ioc" => TimeInForce::ImmediateOrCancel,
        "fok" => TimeInForce::FillOrKill,
        _ => TimeInForce::GoodTillCanceled,
    }
}

fn validation_matches_the_documented_rules(prng: &mut Prng) {
    let mut shape = Shape::random(prng);
    if prng.chance(1, 4) {
        shape.order_type = *prng.pick(&[OrderType::Market, OrderType::Limit]);
        shape.protected = true;
    } else if prng.chance(1, 4) && shape.order_type.links_as_exit() {
        shape.reduce_only = true;
    }
    let mut request = valid_request(prng, shape, "756733", ACCOUNT, 650.0, 0.01);
    assert!(
        validate_order_request(&request).is_ok() && model_valid(&request),
        "the generator builds valid requests: {request:?} {:?}",
        validate_order_request(&request).err()
    );
    for _ in 0..prng.below(4) {
        mutate(prng, &mut request);
    }
    // The shared contract fixtures the web app and desktop runtime send are valid orders.
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../../fixtures/v3/contract.json")).expect("fixture");
    let name = *prng.pick(&[
        "orderRequest",
        "advancedOrderRequest",
        "protectedMarketOrderRequest",
        "marketOnOpenOrderRequest",
    ]);
    let shared: OrderRequest =
        serde_json::from_value(fixture[name].clone()).expect("order fixture");
    assert!(
        validate_order_request(&shared).is_ok() && model_valid(&shared),
        "{name}"
    );
    if prng.chance(1, 8) {
        request = shared;
    }
    let result = validate_order_request(&request);
    let expected = model_valid(&request);
    match &result {
        Ok(()) => assert!(expected, "accepted a request the rules refuse: {request:?}"),
        Err(GatewayError::Input(message)) => {
            assert!(
                !expected,
                "refused a valid request ({message}): {request:?}"
            );
            assert!(
                !message.contains("does not support reduce-only"),
                "{message}"
            );
        }
        Err(error) => panic!("validation must fail with an input error: {error}"),
    }
    if result.is_err() {
        return;
    }
    // The TWS order carries exactly what the request asked for.
    let order_type = OrderType::parse(&request.order_type).unwrap();
    let order = build_order(&request, ACCOUNT, &request.customer_order_id);
    assert_eq!(
        order.action,
        if request.side == "buy" {
            Action::Buy
        } else {
            Action::Sell
        }
    );
    match request.quantity {
        Some(quantity) => assert_eq!((order.total_quantity, order.cash_qty), (quantity, None)),
        None => assert_eq!(
            (order.total_quantity, order.cash_qty),
            (0.0, Some(request.size_usd))
        ),
    }
    assert_eq!(order.order_type, order_type.tws_order_type());
    assert_eq!(order.limit_price, request.limit_price);
    assert_eq!(order.aux_price, request.stop_price);
    assert_eq!(order.trailing_percent, request.trailing_percent);
    assert_eq!(order.limit_price_offset, request.limit_offset);
    assert_eq!(order.tif, model_tif(&request, order_type));
    assert_eq!(order.outside_rth, request.outside_rth);
    assert_eq!(order.account, ACCOUNT);
    assert_eq!(order.order_ref, request.customer_order_id);
    assert!(order.transmit && !order.what_if && !order.override_percentage_constraints);
    assert!(order.advanced_error_override.is_empty());
    match request.algo {
        Some(algo) => {
            assert_eq!(order.algo_strategy, "Adaptive");
            assert_eq!(
                order.algo_params,
                vec![TagValue {
                    tag: "adaptivePriority".to_string(),
                    value: algo.priority.tws_value().to_string(),
                }]
            );
        }
        None => assert!(order.algo_strategy.is_empty() && order.algo_params.is_empty()),
    }
    let checked = build_what_if_order(&request, ACCOUNT);
    assert!(checked.what_if);
    assert_eq!(
        Order {
            what_if: false,
            ..checked
        },
        order
    );
    // Read back as an open order, it reports what was requested.
    let total_quantity = request.quantity.unwrap_or(1.0);
    let trail_stop = prng.coin().then(|| 640.0 + prng.below(10) as f64);
    let reported = normalize_account_order(OrderData {
        order_id: 41,
        contract: Contract {
            contract_id: 756_733,
            symbol: "SPY".into(),
            security_type: if request.instrument_kind == InstrumentKind::Stock {
                SecurityType::Stock
            } else {
                SecurityType::Option
            },
            ..Default::default()
        },
        order: Order {
            total_quantity,
            trail_stop_price: trail_stop,
            ..order.clone()
        },
        order_state: OrderState {
            status: OrderStatusKind::Submitted,
            ..Default::default()
        },
    })
    .expect("a built order reads back");
    assert_eq!(reported.order_type, Some(order_type));
    let expected_tif = if order_type.is_on_open() {
        "day"
    } else {
        request.time_in_force.as_str()
    };
    assert_eq!(reported.time_in_force.as_deref(), Some(expected_tif));
    assert_eq!(reported.algo, request.algo);
    assert_eq!(reported.side, request.side);
    assert_eq!(reported.price, request.limit_price);
    assert_eq!(
        reported.trigger_price,
        if order_type.is_trailing() {
            trail_stop
        } else {
            request.stop_price
        }
    );
    assert_eq!(reported.quantity, total_quantity);
    assert_eq!(reported.outside_rth, request.outside_rth);
    assert_eq!(reported.instrument_kind, Some(request.instrument_kind));
}

fn rules(prng: &mut Prng) -> Vec<PriceIncrementRule> {
    match prng.below(4) {
        0 => vec![PriceIncrementRule {
            lower_edge: 0.0,
            increment: 0.01,
        }],
        1 => vec![
            PriceIncrementRule {
                lower_edge: 0.0,
                increment: 0.0001,
            },
            PriceIncrementRule {
                lower_edge: 1.0,
                increment: 0.01,
            },
        ],
        2 => vec![
            PriceIncrementRule {
                lower_edge: 3.0,
                increment: 0.05,
            },
            PriceIncrementRule {
                lower_edge: 0.0,
                increment: 0.01,
            },
        ],
        _ => vec![PriceIncrementRule {
            lower_edge: 5.0,
            increment: 0.25,
        }],
    }
}

fn model_increment(price: f64, rules: &[PriceIncrementRule]) -> Option<f64> {
    let mut best: Option<&PriceIncrementRule> = None;
    for rule in rules {
        if rule.lower_edge <= price && best.is_none_or(|known| rule.lower_edge > known.lower_edge) {
            best = Some(rule);
        }
    }
    best.map(|rule| rule.increment)
}

fn prices_align_onto_the_increment_toward_the_entry(prng: &mut Prng) {
    let rules = rules(prng);
    let price = match prng.below(5) {
        0 => *prng.pick(&[0.0, -1.0, f64::NAN, f64::INFINITY, 0.004]),
        1 => (prng.below(100_000) as f64) / 100.0,
        _ => prng.range_f64(0.01, 900.0),
    };
    let increment = model_increment(price, &rules);
    match validate_price_increment("limitPrice", price, &rules) {
        Ok(()) => {
            let increment = increment.expect("an accepted price has an increment");
            assert!(((price / increment).round() * increment - price).abs() <= 1e-8);
        }
        Err(GatewayError::Input(message)) => {
            assert!(message.starts_with("limitPrice"), "{message}");
            if price.is_finite() && price > 0.0 {
                let increment = increment.unwrap();
                assert!(((price / increment).round() * increment - price).abs() > 1e-8);
            }
        }
        Err(GatewayError::Contract(_)) => {
            assert!(price.is_finite() && price > 0.0 && increment.is_none());
        }
        Err(error) => panic!("{error}"),
    }
    let round_up = prng.coin();
    if price.is_finite() && price > 0.0 {
        match align_price(price, &rules, round_up) {
            Ok(aligned) => {
                let increment = increment.expect("aligned prices have an increment");
                assert!(aligned > 0.0);
                if round_up {
                    assert!(
                        aligned >= price - 1e-8 && aligned - price < increment + 1e-8,
                        "{price} -> {aligned}"
                    );
                } else {
                    assert!(
                        aligned <= price + 1e-8 && price - aligned < increment + 1e-8,
                        "{price} -> {aligned}"
                    );
                }
                assert_eq!(aligned, (aligned * 1e8).round() / 1e8, "no binary noise");
            }
            Err(GatewayError::Contract(_)) => assert!(increment.is_none()),
            Err(GatewayError::Input(_)) => assert!(!round_up, "only rounding down reaches zero"),
            Err(error) => panic!("{error}"),
        }
    }
    let malformed = vec![PriceIncrementRule {
        lower_edge: *prng.pick(&[0.0, -1.0, f64::NAN]),
        increment: *prng.pick(&[0.01, 0.0, -0.01, f64::INFINITY]),
    }];
    let bad = !(malformed[0].lower_edge >= 0.0
        && malformed[0].increment.is_finite()
        && malformed[0].increment > 0.0);
    assert_eq!(validate_price_rules(&malformed).is_err(), bad);
    assert!(validate_price_rules(&rules).is_ok());

    // Bracket legs move toward the entry and stay on its side.
    let long = prng.coin();
    let entry = 100.0 + prng.below(50) as f64;
    let gap = prng.range_f64(0.3, 10.0);
    let mut request = valid_request(
        prng,
        Shape {
            order_type: OrderType::Limit,
            kind: InstrumentKind::Stock,
            reduce_only: false,
            protected: false,
        },
        "756733",
        ACCOUNT,
        entry,
        0.01,
    );
    request.side = if long { "buy" } else { "sell" }.to_string();
    request.limit_price = Some(entry);
    let take_profit = prng
        .coin()
        .then_some(if long { entry + gap } else { entry - gap });
    let stop_loss = (take_profit.is_none() || prng.coin()).then(|| {
        if long {
            entry - gap / 2.0
        } else {
            entry + gap / 2.0
        }
    });
    let protection = OrderProtection {
        take_profit: take_profit.map(|price| ProtectionLegRequest {
            price,
            customer_order_id: customer_order_id(prng),
        }),
        stop_loss: stop_loss.map(|price| ProtectionLegRequest {
            price,
            customer_order_id: customer_order_id(prng),
        }),
    };
    match align_protection(&request, &protection, &rules) {
        Ok(legs) => {
            for leg in legs {
                let requested = match leg.kind {
                    crate::contract::ProtectionLegKind::TakeProfit => take_profit.unwrap(),
                    crate::contract::ProtectionLegKind::StopLoss => stop_loss.unwrap(),
                };
                assert!(validate_price_increment("leg", leg.price, &rules).is_ok());
                assert!(
                    (leg.price - entry).abs() <= (requested - entry).abs() + 1e-8,
                    "{requested} moved away from {entry} to {}",
                    leg.price
                );
                assert_eq!(leg.price > entry, requested > entry);
            }
        }
        Err(error) => assert!(
            matches!(error, GatewayError::Input(_) | GatewayError::Contract(_)),
            "{error}"
        ),
    }
}

fn random_report(prng: &mut Prng) -> OrderData {
    let order_type = (*prng.pick(&[
        "MKT",
        "LMT",
        "STP",
        "STP LMT",
        "TRAIL",
        "TRAIL LIMIT",
        "MIT",
        "LIT",
        "MOC",
        "LOC",
        "REL",
        "lmt",
    ]))
    .to_string();
    let tif = prng
        .pick(&[
            TimeInForce::Day,
            TimeInForce::OnOpen,
            TimeInForce::GoodTillCanceled,
            TimeInForce::ImmediateOrCancel,
            TimeInForce::FillOrKill,
            TimeInForce::GoodTillDate,
            TimeInForce::Auction,
        ])
        .clone();
    let (algo_strategy, algo_params) = match prng.below(6) {
        0 => ("Adaptive".to_string(), Vec::new()),
        1 => (
            "adaptive".to_string(),
            vec![TagValue {
                tag: "adaptivePriority".to_string(),
                value: (*prng.pick(&["Urgent", "normal", "PATIENT", "Fast"])).to_string(),
            }],
        ),
        2 => ("Vwap".to_string(), Vec::new()),
        _ => (String::new(), Vec::new()),
    };
    OrderData {
        order_id: *prng.pick(&[41, 42, 0, -1]),
        contract: Contract {
            contract_id: *prng.pick(&[756_733, 0]),
            symbol: (*prng.pick(&["SPY", "SPY", " "])).into(),
            security_type: prng
                .pick(&[
                    SecurityType::Stock,
                    SecurityType::Option,
                    SecurityType::Future,
                ])
                .clone(),
            ..Default::default()
        },
        order: Order {
            action: *prng.pick(&[
                Action::Buy,
                Action::Sell,
                Action::SellShort,
                Action::SellLong,
            ]),
            total_quantity: *prng.pick(&[10.0, 0.0, f64::NAN, 2.5]),
            order_type,
            limit_price: *prng.pick(&[None, Some(650.0), Some(-1.0), Some(f64::MAX)]),
            aux_price: *prng.pick(&[None, Some(640.0), Some(0.0)]),
            trail_stop_price: *prng.pick(&[None, Some(645.0)]),
            tif,
            outside_rth: prng.coin(),
            algo_strategy,
            algo_params,
            oca_group: (*prng.pick(&["", " ", "oca-x", &"g".repeat(600)])).to_string(),
            oca_type: *prng.pick(&[
                OcaType::None,
                OcaType::CancelWithBlock,
                OcaType::ReduceWithBlock,
                OcaType::ReduceWithoutBlock,
            ]),
            parent_id: *prng.pick(&[0, 40]),
            filled_quantity: *prng.pick(&[0.0, 3.0]),
            account: ACCOUNT.to_string(),
            ..Default::default()
        },
        order_state: OrderState {
            status: OrderStatusKind::Submitted,
            ..Default::default()
        },
    }
}

fn reports_normalize_or_fail_closed(prng: &mut Prng) {
    let report = random_report(prng);
    let order = &report.order;
    let identity = report.order_id > 0 && report.contract.contract_id > 0;
    let quantity = order.total_quantity.is_finite() && order.total_quantity > 0.0;
    let symbol = !report.contract.symbol.to_string().trim().is_empty();
    let expected_type = match order.order_type.trim().to_ascii_uppercase().as_str() {
        "MKT" if order.tif == TimeInForce::OnOpen => Some(OrderType::MarketOnOpen),
        "MKT" => Some(OrderType::Market),
        "LMT" if order.tif == TimeInForce::OnOpen => Some(OrderType::LimitOnOpen),
        "LMT" => Some(OrderType::Limit),
        "STP" => Some(OrderType::StopMarket),
        "STP LMT" => Some(OrderType::StopLimit),
        "TRAIL" => Some(OrderType::TrailingStop),
        "TRAIL LIMIT" => Some(OrderType::TrailingStopLimit),
        "MIT" => Some(OrderType::MarketIfTouched),
        "LIT" => Some(OrderType::LimitIfTouched),
        "MOC" => Some(OrderType::MarketOnClose),
        "LOC" => Some(OrderType::LimitOnClose),
        _ => None,
    };
    let expected_algo: Result<Option<AdaptivePriority>, ()> = if order.algo_strategy.is_empty() {
        Ok(None)
    } else if !order.algo_strategy.eq_ignore_ascii_case("adaptive") {
        Err(())
    } else {
        match order
            .algo_params
            .first()
            .map(|param| param.value.to_ascii_lowercase())
        {
            None => Ok(Some(AdaptivePriority::Normal)),
            Some(value) if value == "urgent" => Ok(Some(AdaptivePriority::Urgent)),
            Some(value) if value == "normal" => Ok(Some(AdaptivePriority::Normal)),
            Some(value) if value == "patient" => Ok(Some(AdaptivePriority::Patient)),
            Some(_) => Err(()),
        }
    };
    match normalize_account_order(report.clone()) {
        Ok(normalized) => {
            assert!(identity && quantity && symbol);
            assert_eq!(
                normalized.order_type,
                expected_type.filter(|_| expected_algo.is_ok())
            );
            assert_eq!(
                normalized.algo.map(|algo| algo.priority),
                expected_algo.unwrap_or(None)
            );
            assert_eq!(
                normalized.side,
                if matches!(order.action, Action::Buy | Action::SellLong) {
                    "buy"
                } else {
                    "sell"
                }
            );
            let finite =
                |value: Option<f64>| value.filter(|value| value.is_finite() && *value > 0.0);
            assert_eq!(normalized.price, finite(order.limit_price));
            let trailing = matches!(
                expected_type,
                Some(OrderType::TrailingStop | OrderType::TrailingStopLimit)
            );
            assert_eq!(
                normalized.trigger_price,
                if trailing {
                    finite(order.trail_stop_price)
                } else {
                    finite(order.aux_price)
                }
            );
            let group_kept = !order.oca_group.trim().is_empty()
                && order.oca_group.len() <= 512
                && matches!(
                    order.oca_type,
                    OcaType::CancelWithBlock | OcaType::ReduceWithBlock
                );
            assert_eq!(normalized.oca_group.is_some(), group_kept);
            assert_eq!(
                normalized.parent_id,
                (order.parent_id > 0).then_some(order.parent_id)
            );
            assert_eq!(
                normalized.filled_quantity,
                finite(Some(order.filled_quantity))
            );
            let tif = match order.tif {
                TimeInForce::Day | TimeInForce::OnOpen => Some("day"),
                TimeInForce::GoodTillCanceled => Some("gtc"),
                TimeInForce::ImmediateOrCancel => Some("ioc"),
                TimeInForce::FillOrKill => Some("fok"),
                _ => None,
            };
            assert_eq!(normalized.time_in_force.as_deref(), tif);
            assert_eq!(
                normalized.instrument_kind,
                match report.contract.security_type {
                    SecurityType::Stock => Some(InstrumentKind::Stock),
                    SecurityType::Option => Some(InstrumentKind::Option),
                    _ => None,
                }
            );
        }
        Err(GatewayError::Contract(_)) => assert!(!(identity && quantity && symbol)),
        Err(error) => panic!("{error}"),
    }
    // Positions.
    let multiplier = (*prng.pick(&["", "100", "0", "-5", "abc", "inf"])).to_string();
    let position = ibapi::accounts::Position {
        account: ACCOUNT.to_string(),
        contract: Contract {
            contract_id: *prng.pick(&[756_733, 0]),
            symbol: (*prng.pick(&["SPY", ""])).into(),
            multiplier: multiplier.clone(),
            security_type: SecurityType::Option,
            ..Default::default()
        },
        position: *prng.pick(&[3.0, -2.0, f64::NAN]),
        average_cost: *prng.pick(&[1_250.0, f64::INFINITY]),
    };
    let parsed_multiplier = if multiplier.is_empty() {
        Some(1.0)
    } else {
        multiplier
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite() && *value > 0.0)
    };
    let valid = position.contract.contract_id > 0
        && position.position.is_finite()
        && position.average_cost.is_finite()
        && !position.contract.symbol.to_string().is_empty()
        && parsed_multiplier.is_some();
    match normalize_account_position(position.clone()) {
        Ok(normalized) => {
            assert!(valid);
            assert_eq!(normalized.multiplier, parsed_multiplier.unwrap());
            assert_eq!(
                normalized.average_price,
                position.average_cost / parsed_multiplier.unwrap()
            );
            assert_eq!(normalized.size, position.position);
        }
        Err(GatewayError::Contract(_)) => assert!(!valid),
        Err(error) => panic!("{error}"),
    }
    // Preview amounts: IBKR's unset sentinel and implausible values are dropped.
    let amount = |prng: &mut Prng| {
        *prng.pick(&[
            None,
            Some(1.5),
            Some(f64::MAX),
            Some(1.8e300),
            Some(f64::NAN),
            Some(-20.0),
        ])
    };
    let state = OrderState {
        commission: amount(prng),
        minimum_commission: amount(prng),
        maximum_commission: amount(prng),
        commission_currency: (*prng.pick(&["USD", " ", ""])).to_string(),
        initial_margin_change: amount(prng),
        initial_margin_after: amount(prng),
        maintenance_margin_change: amount(prng),
        maintenance_margin_after: amount(prng),
        equity_with_loan_after: amount(prng),
        margin_currency: (*prng.pick(&["USD", " "])).to_string(),
        warning_text: (*prng.pick(&["", " ", "Order would exceed available funds"])).to_string()
            + &"é".repeat(*prng.pick(&[0, 2_000])),
        reject_reason: (*prng.pick(&["", "No trading permissions"])).to_string(),
        ..Default::default()
    };
    let preview = order_preview_response(ACCOUNT.to_string(), state.clone());
    let kept = |value: Option<f64>| value.filter(|value| value.is_finite() && value.abs() < 1e15);
    assert_eq!(preview.commission, kept(state.commission));
    assert_eq!(preview.min_commission, kept(state.minimum_commission));
    assert_eq!(preview.max_commission, kept(state.maximum_commission));
    assert_eq!(
        preview.initial_margin_change,
        kept(state.initial_margin_change)
    );
    assert_eq!(
        preview.initial_margin_after,
        kept(state.initial_margin_after)
    );
    assert_eq!(
        preview.maintenance_margin_change,
        kept(state.maintenance_margin_change)
    );
    assert_eq!(
        preview.maintenance_margin_after,
        kept(state.maintenance_margin_after)
    );
    assert_eq!(
        preview.equity_with_loan_after,
        kept(state.equity_with_loan_after)
    );
    assert_eq!(
        preview.commission_currency.is_some(),
        !state.commission_currency.trim().is_empty()
    );
    assert_eq!(
        preview.margin_currency.is_some(),
        !state.margin_currency.trim().is_empty()
    );
    let warning = [state.warning_text.trim(), state.reject_reason.trim()]
        .into_iter()
        .find(|text| !text.is_empty())
        .map(|text| text.chars().take(1_000).collect::<String>());
    assert_eq!(preview.warning, warning);
    assert_eq!(preview.version, PROTOCOL_VERSION);
}

fn reconciliation_matches_exact_references(prng: &mut Prng) {
    let wanted = customer_order_id(prng);
    let other = customer_order_id(prng);
    let mut open = Vec::new();
    for _ in 0..prng.below(5) {
        let reference = prng
            .pick(&[wanted.clone(), wanted.to_uppercase(), other.clone()])
            .clone();
        let status = prng
            .pick(&[
                OrderStatusKind::Filled,
                OrderStatusKind::Submitted,
                OrderStatusKind::PreSubmitted,
                OrderStatusKind::PendingCancel,
                OrderStatusKind::PendingSubmit,
                OrderStatusKind::ApiPending,
                OrderStatusKind::Cancelled,
                OrderStatusKind::ApiCancelled,
                OrderStatusKind::Inactive,
            ])
            .clone();
        open.push(OrderData {
            order_id: *prng.pick(&[42, 0]),
            order: Order {
                order_ref: reference,
                account: (*prng.pick(&[ACCOUNT, "", "U7654321"])).to_string(),
                filled_quantity: *prng.pick(&[0.0, 0.5]),
                ..Default::default()
            },
            order_state: OrderState {
                status,
                ..Default::default()
            },
            ..Default::default()
        });
    }
    let state = *prng.pick(&[ReconcileOrderState::Open, ReconcileOrderState::Completed]);
    let found = match_order_reference(&open, ACCOUNT, &wanted, state);
    let first = open.iter().find(|order| {
        order.order.order_ref == wanted
            && (order.order.account.is_empty() || order.order.account == ACCOUNT)
    });
    match (found, first) {
        (None, None) => {}
        (Some(found), Some(order)) => {
            assert_eq!(found.state, state);
            assert_eq!(
                found.order_id,
                (order.order_id > 0).then_some(order.order_id)
            );
            let filled = order.order.filled_quantity > 0.0;
            let status = match order.order_state.status {
                OrderStatusKind::Filled => "filled",
                OrderStatusKind::Submitted
                | OrderStatusKind::PreSubmitted
                | OrderStatusKind::PendingCancel => "resting",
                OrderStatusKind::Cancelled
                | OrderStatusKind::ApiCancelled
                | OrderStatusKind::Inactive
                    if !filled =>
                {
                    "rejected"
                }
                _ => "accepted",
            };
            assert_eq!(found.status, status);
        }
        (found, first) => panic!("found {found:?} but the first exact match is {first:?}"),
    }
    let executions: Vec<ExecutionData> = (0..prng.below(4))
        .map(|_| ExecutionData {
            execution: ibapi::orders::Execution {
                order_id: *prng.pick(&[42, 0]),
                order_reference: prng.pick(&[wanted.clone(), other.clone()]).clone(),
                account_number: (*prng.pick(&[ACCOUNT, "", "U7654321"])).to_string(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
    let executed = match_execution_reference(&executions, ACCOUNT, &wanted);
    let first = executions.iter().find(|execution| {
        execution.execution.order_reference == wanted
            && (execution.execution.account_number.is_empty()
                || execution.execution.account_number == ACCOUNT)
    });
    assert_eq!(executed.is_some(), first.is_some());
    if let (Some(executed), Some(first)) = (executed, first) {
        assert_eq!(executed.state, ReconcileOrderState::Executed);
        assert_eq!(executed.status, "accepted");
        assert_eq!(
            executed.order_id,
            (first.execution.order_id > 0).then_some(first.execution.order_id)
        );
    }
    // Request validation, before any provider access.
    let request = ReconcileOrderRequest {
        version: *prng.pick(&[PROTOCOL_VERSION, PROTOCOL_VERSION, 2]),
        connection_id: prng
            .pick(&[
                None,
                Some(String::new()),
                Some("c".repeat(129)),
                Some("c-1".to_string()),
            ])
            .clone(),
        provider: (*prng.pick(&["ibkr", "ibkr", "alpaca"])).to_string(),
        account_ref: (*prng.pick(&[ACCOUNT, " ", ""])).to_string()
            + &"A".repeat(*prng.pick(&[0, 0, 200])),
        customer_order_id: prng
            .pick(&[wanted.clone(), "sunk-test".to_string()])
            .clone(),
        release: prng.coin(),
    };
    let valid = request.version == PROTOCOL_VERSION
        && request.provider == "ibkr"
        && request
            .connection_id
            .as_deref()
            .is_none_or(|value| !value.trim().is_empty() && value.len() <= 128)
        && !request.account_ref.trim().is_empty()
        && request.account_ref.trim().len() <= 128
        && model_reference(&request.customer_order_id);
    assert_eq!(
        validate_reconcile_order_request(&request).is_ok(),
        valid,
        "{request:?}"
    );
    let cancel = CancelOrderRequest {
        version: *prng.pick(&[PROTOCOL_VERSION, 1]),
        connection_id: prng
            .pick(&[None, Some(" ".to_string()), Some("c-1".to_string())])
            .clone(),
        provider: (*prng.pick(&["ibkr", "IBKR"])).to_string(),
        order_id: *prng.pick(&[42, 0, -3]),
        account_ref: Some(ACCOUNT.to_string()),
    };
    let valid = cancel.version == PROTOCOL_VERSION
        && cancel.provider == "ibkr"
        && cancel.order_id > 0
        && cancel
            .connection_id
            .as_deref()
            .is_none_or(|value| !value.trim().is_empty());
    assert_eq!(validate_cancel_order_request(&cancel).is_ok(), valid);
}

/// One scripted item of a cancellation's stream and when it arrives.
#[derive(Clone, Debug)]
enum CancelItem {
    Status(OrderStatusKind),
    Notice(i32),
    Failure,
}

fn cancellations_settle_on_ibkrs_answer(prng: &mut Prng) {
    let items: Vec<(u64, CancelItem)> = (0..prng.below(5))
        .map(|_| {
            // On a 100 ms grid, so no arrival shares a clock step with a deadline.
            let at = prng.below(30) * 100;
            let item = match prng.below(6) {
                0 | 1 => CancelItem::Status(
                    prng.pick(&[
                        OrderStatusKind::Cancelled,
                        OrderStatusKind::ApiCancelled,
                        OrderStatusKind::Filled,
                        OrderStatusKind::Inactive,
                        OrderStatusKind::Submitted,
                        OrderStatusKind::PendingCancel,
                    ])
                    .clone(),
                ),
                2 | 3 => CancelItem::Notice(*prng.pick(&[202, 202, 201, 10147, 2104, 161])),
                _ => CancelItem::Failure,
            };
            (at, item)
        })
        .collect();
    let mut items = items;
    items.sort_by_key(|(at, _)| *at);
    let ends = prng.coin();
    let deadline_ms = prng.between(5, 40) * 100 + 50;
    // The model: the 202 grace shortens the wait, a status or refusal decides it.
    let mut stream_deadline = deadline_ms;
    let mut cancelled_notice = false;
    let mut expected = None;
    for (at, item) in &items {
        if *at > stream_deadline {
            break;
        }
        match item {
            CancelItem::Status(OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled) => {
                expected = Some("cancelled");
            }
            CancelItem::Status(OrderStatusKind::Filled) => expected = Some("filled"),
            CancelItem::Status(OrderStatusKind::Inactive) => expected = Some("rejected"),
            CancelItem::Status(_) => {}
            CancelItem::Notice(202) => {
                cancelled_notice = true;
                stream_deadline = stream_deadline.min(at + 250);
            }
            // Only the order-rejection band refuses; 161 and 10147 classify as errors.
            CancelItem::Notice(201) => expected = Some("rejected"),
            CancelItem::Notice(_) => {}
            CancelItem::Failure => expected = Some("unknown"),
        }
        if expected.is_some() {
            break;
        }
    }
    let expected = expected.unwrap_or(if cancelled_notice {
        "cancelled"
    } else {
        "unknown"
    });
    let outcome = super::tws::run_local(|| async {
        let start = tokio::time::Instant::now();
        let stream = futures::stream::unfold(items.into_iter(), move |mut rest| async move {
            let (at, item) = rest.next()?;
            tokio::time::sleep_until(start + Duration::from_millis(at)).await;
            let notice = |code: i32| ibapi::Notice {
                request_id: Some(42),
                code,
                message: match code {
                    202 => "Order Canceled - reason:".to_string(),
                    10147 => "OrderId 42 that needs to be cancelled is not found.".to_string(),
                    161 => "Cancel attempted when order is not in a cancellable state.".to_string(),
                    201 => "Order rejected - reason: cannot cancel".to_string(),
                    _ => "Market data farm connection is OK".to_string(),
                },
                error_time: None,
                advanced_order_reject_json: String::new(),
            };
            let item: Result<SubscriptionItem<CancelOrder>, ibapi::Error> = match item {
                CancelItem::Status(status) => Ok(SubscriptionItem::Data(CancelOrder::OrderStatus(
                    OrderStatus {
                        order_id: 42,
                        status,
                        ..Default::default()
                    },
                ))),
                CancelItem::Notice(code) => Ok(SubscriptionItem::Notice(notice(code))),
                CancelItem::Failure => Err(ibapi::Error::ConnectionReset),
            };
            Some((item, rest))
        });
        let stream = Box::pin(stream);
        let deadline = start + Duration::from_millis(deadline_ms);
        if ends {
            confirm_cancel(stream, deadline).await
        } else {
            confirm_cancel(stream.chain(futures::stream::pending()), deadline).await
        }
    });
    let got = match &outcome {
        CancelOutcome::Cancelled => "cancelled",
        CancelOutcome::Filled => "filled",
        CancelOutcome::Rejected(_) => "rejected",
        CancelOutcome::Unknown(_) => "unknown",
    };
    assert_eq!(got, expected, "{outcome:?}");
    let response = cancel_outcome_response(ACCOUNT, 42, outcome);
    assert_eq!(response.ok, got == "cancelled");
    assert_eq!(
        response.status.as_str(),
        match got {
            "unknown" => "indeterminate",
            other => other,
        }
    );
    assert_eq!(response.order_id.as_deref(), Some("42"));
}

fn random_status(prng: &mut Prng) -> OrderStatusKind {
    prng.pick(&[
        OrderStatusKind::PendingSubmit,
        OrderStatusKind::PendingCancel,
        OrderStatusKind::PreSubmitted,
        OrderStatusKind::Submitted,
        OrderStatusKind::ApiCancelled,
        OrderStatusKind::ApiPending,
        OrderStatusKind::Cancelled,
        OrderStatusKind::Filled,
        OrderStatusKind::Inactive,
        OrderStatusKind::Unknown("Odd".to_string()),
    ])
    .clone()
}

fn events_map_to_stable_outcomes(prng: &mut Prng) {
    const ID: i32 = 42;
    let order_id = *prng.pick(&[ID, ID, 43]);
    let status = random_status(prng);
    let filled = *prng.pick(&[0.0, 1.0, 10.0]);
    let remaining = *prng.pick(&[0.0, 9.0]);
    let what_if = prng.chance(1, 5);
    let event = match prng.below(4) {
        0 | 1 => PlaceOrder::OrderStatus(OrderStatus {
            order_id,
            status: status.clone(),
            filled,
            remaining,
            ..Default::default()
        }),
        2 => PlaceOrder::OpenOrder(OrderData {
            order_id,
            order: Order {
                what_if,
                ..Default::default()
            },
            order_state: OrderState {
                status: status.clone(),
                ..Default::default()
            },
            ..Default::default()
        }),
        _ => PlaceOrder::ExecutionData(ExecutionData {
            execution: ibapi::orders::Execution {
                order_id,
                shares: 1.0,
                ..Default::default()
            },
            ..Default::default()
        }),
    };
    let mine = order_id == ID;
    // The documented join of one fact into a fresh leg: a positive fill counts as an
    // execution on any status, a final status without fills ends the order (cancelled is
    // rejected, inactive is indeterminate), a pending cancel or an `openOrder` that only
    // says the order is ending stays unknown, and `PendingSubmit` already counts as
    // accepted.
    let executed = filled > 0.0;
    let expected: Option<(bool, &str)> = match &event {
        _ if !mine => None,
        PlaceOrder::OrderStatus(_) => match status {
            OrderStatusKind::Filled if executed && remaining <= 0.0 => Some((true, "filled")),
            OrderStatusKind::Filled => Some((true, "accepted")),
            OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled if !executed => {
                Some((false, "rejected"))
            }
            OrderStatusKind::Inactive if !executed => Some((false, "indeterminate")),
            OrderStatusKind::PendingCancel if !executed => None,
            _ if executed => Some((true, "accepted")),
            OrderStatusKind::Submitted | OrderStatusKind::PreSubmitted => Some((true, "resting")),
            OrderStatusKind::PendingSubmit => Some((true, "accepted")),
            _ => None,
        },
        PlaceOrder::OpenOrder(_) if what_if => None,
        PlaceOrder::OpenOrder(_) => match status {
            OrderStatusKind::Submitted | OrderStatusKind::PreSubmitted => Some((true, "resting")),
            _ => None,
        },
        PlaceOrder::ExecutionData(_) => Some((true, "accepted")),
        _ => None,
    };
    let outcome = order_event_outcome(ID, ACCOUNT, "sunk-ref", event.clone());
    assert_eq!(
        outcome
            .as_ref()
            .map(|outcome| (outcome.ok, outcome.status.as_str())),
        expected,
        "{event:?}"
    );
    if let Some(outcome) = outcome {
        assert_eq!(outcome.customer_order_id.as_deref(), Some("sunk-ref"));
        if outcome.status == OrderOutcomeStatus::Indeterminate {
            assert!(
                outcome.message.contains(&format!("({ID})"))
                    && outcome.message.ends_with("before submitting again"),
                "an inactive order asks to verify IBKR: {}",
                outcome.message
            );
        } else {
            assert!(outcome.message.ends_with(&format!("({ID})")));
            assert_eq!(outcome.order_id.as_deref(), Some("42"));
        }
    }
    let indeterminate = indeterminate_response(
        ACCOUNT.to_string(),
        Some("sunk-ref".to_string()),
        "the stream\nended.",
    );
    assert_eq!(indeterminate.status.as_str(), "indeterminate");
    assert!(!indeterminate.ok && !indeterminate.message.contains('\n'));
    // Option conids are bounded and typed.
    let conid = *prng.pick(&[1_i64, 0, -5, i64::from(i32::MAX), i64::from(i32::MAX) + 1]);
    let query = option_order_query(conid);
    assert_eq!(query.is_ok(), conid > 0 && conid <= i64::from(i32::MAX));
    if let Ok(query) = query {
        assert_eq!(query.security_type, SecurityType::Option);
        assert_eq!(
            stock_conid_query(conid).unwrap().security_type,
            SecurityType::Stock
        );
    }
}
