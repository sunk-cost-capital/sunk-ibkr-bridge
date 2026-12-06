//! Simulations of the versioned bridge contract.
//!
//! Fixture scenarios take every shared contract fixture (`fixtures/v3/contract.json`,
//! also read by the web app), perturb its floating-point fields with random values, and
//! check that each Rust request and response type parses it and writes it back unchanged
//! (absent defaults aside), that its version is the protocol's, and that an unknown field
//! is refused wherever the contract denies them.
//!
//! Model scenarios check the order-type table (wire names, TWS codes and every capability
//! predicate against their documented groups), quote ages (never negative, saturating),
//! stream-request versions and order-event accounts.

use super::*;
use crate::sim_harness::{Prng, Simulation};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "contract::order_outcome_status_names_match_the_wire",
        order_outcome_status_names_match_the_wire,
    ),
    Simulation::new(
        "contract::fixtures_round_trip_through_rust_types",
        fixtures_round_trip_through_rust_types,
    )
    .seeds(128),
    Simulation::new(
        "contract::order_types_match_their_groups",
        order_types_match_their_groups,
    )
    .seeds(32),
    Simulation::new(
        "contract::quote_ages_and_event_accounts_follow_the_contract",
        quote_ages_and_event_accounts_follow_the_contract,
    )
    .seeds(128),
];

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../fixtures/v3/contract.json"))
        .expect("valid shared contract fixture")
}

/// Replaces random floating-point leaves with other finite values.
fn perturb(prng: &mut Prng, value: &mut Value) {
    match value {
        Value::Number(number) if number.is_f64() && prng.coin() => {
            let replacement = (prng.range_f64(0.01, 100_000.0) * 100.0).round() / 100.0 + 0.5;
            *value = json!(replacement);
        }
        Value::Array(items) => items.iter_mut().for_each(|item| perturb(prng, item)),
        Value::Object(fields) => fields.values_mut().for_each(|field| perturb(prng, field)),
        _ => {}
    }
}

/// Every field Rust writes equals the input; omitted fields were defaults.
fn same_modulo_defaults(input: &Value, written: &Value, path: &str) {
    match (input, written) {
        (Value::Object(input), Value::Object(written)) => {
            for (key, value) in written {
                let original = input
                    .get(key)
                    .unwrap_or_else(|| panic!("{path}.{key} was invented"));
                same_modulo_defaults(original, value, &format!("{path}.{key}"));
            }
            for (key, value) in input {
                if !written.contains_key(key) {
                    assert!(
                        matches!(value, Value::Null | Value::Bool(false)),
                        "{path}.{key} = {value} was dropped"
                    );
                }
            }
        }
        (Value::Array(input), Value::Array(written)) => {
            assert_eq!(input.len(), written.len(), "{path}");
            for (index, (input, written)) in input.iter().zip(written).enumerate() {
                same_modulo_defaults(input, written, &format!("{path}[{index}]"));
            }
        }
        (Value::Number(a), Value::Number(b)) => {
            assert_eq!(a.as_f64(), b.as_f64(), "{path}");
        }
        _ => assert_eq!(input, written, "{path}"),
    }
}

fn round_trip<T: DeserializeOwned + Serialize>(
    prng: &mut Prng,
    name: &str,
    value: &Value,
    strict: bool,
) -> T {
    let mut value = value.clone();
    perturb(prng, &mut value);
    let parsed: T = serde_json::from_value(value.clone())
        .unwrap_or_else(|error| panic!("{name} must parse: {error}"));
    let written = serde_json::to_value(&parsed).expect("serializes");
    same_modulo_defaults(&value, &written, name);
    if let (Value::Object(fields), true) = (&value, strict) {
        let mut extended = fields.clone();
        extended.insert("unexpectedField".to_owned(), json!(true));
        assert!(
            serde_json::from_value::<T>(Value::Object(extended)).is_err(),
            "{name} must refuse unknown fields"
        );
    }
    parsed
}

fn fixtures_round_trip_through_rust_types(prng: &mut Prng) {
    let fixture = fixture();
    let f = |key: &str| fixture[key].clone();
    let detection: DetectionRequest =
        round_trip(prng, "detectionRequest", &f("detectionRequest"), true);
    assert_eq!(detection.version, PROTOCOL_VERSION);
    let detection: DetectionResponse =
        round_trip(prng, "detectionResponse", &f("detectionResponse"), false);
    assert_eq!(detection.version, PROTOCOL_VERSION);
    let probe: ProbeRequest = round_trip(prng, "probeRequest", &f("probeRequest"), true);
    assert_eq!(probe.version, PROTOCOL_VERSION);
    let candles: CandleRequest = round_trip(prng, "candleRequest", &f("candleRequest"), true);
    assert_eq!(candles.version, PROTOCOL_VERSION);
    let _: CandleResponse = round_trip(prng, "candleResponse", &f("candleResponse"), true);
    for key in ["optionChainRequest", "optionChainExpiryRequest"] {
        let request: OptionChainRequest = round_trip(prng, key, &f(key), true);
        assert_eq!(request.version, PROTOCOL_VERSION);
    }
    let _: OptionChainResponse = round_trip(
        prng,
        "optionChainResponse",
        &f("optionChainResponse"),
        false,
    );
    let quote: OptionQuoteRequest =
        round_trip(prng, "optionQuoteRequest", &f("optionQuoteRequest"), true);
    assert_eq!(quote.version, PROTOCOL_VERSION);
    let quote: OptionQuoteResponse =
        round_trip(prng, "optionQuoteResponse", &f("optionQuoteResponse"), true);
    assert_eq!(quote.version, PROTOCOL_VERSION);
    let snapshot: StockQuoteSnapshotRequest = round_trip(
        prng,
        "stockQuoteSnapshotRequest",
        &f("stockQuoteSnapshotRequest"),
        true,
    );
    assert_eq!(snapshot.version, PROTOCOL_VERSION);
    let snapshot: StockQuoteSnapshotResponse = round_trip(
        prng,
        "stockQuoteSnapshotResponse",
        &f("stockQuoteSnapshotResponse"),
        true,
    );
    assert_eq!(snapshot.quote.data_type, QuoteDataType::Live);
    for key in [
        "orderRequest",
        "orderPreviewRequest",
        "bracketOrderRequest",
        "linkedExitOrderRequest",
    ] {
        let request: OrderRequest = round_trip(prng, key, &f(key), true);
        assert_eq!(request.version, PROTOCOL_VERSION);
        assert_eq!(request.provider, "ibkr");
        assert!(!request.customer_order_id.is_empty());
    }
    let reconcile: ReconcileOrderRequest = round_trip(
        prng,
        "reconcileOrderRequest",
        &f("reconcileOrderRequest"),
        true,
    );
    assert_eq!(reconcile.version, PROTOCOL_VERSION);
    let reconcile: ReconcileOrderResponse = round_trip(
        prng,
        "reconcileOrderResponse",
        &f("reconcileOrderResponse"),
        false,
    );
    assert_eq!(
        reconcile.state.is_found(),
        matches!(
            reconcile.state,
            ReconcileOrderState::Open | ReconcileOrderState::Completed
        )
    );
    let state: AccountStateRequest =
        round_trip(prng, "accountStateRequest", &f("accountStateRequest"), true);
    assert_eq!(state.version, PROTOCOL_VERSION);
    let cancel: CancelOrderRequest =
        round_trip(prng, "cancelOrderRequest", &f("cancelOrderRequest"), true);
    assert_eq!(cancel.version, PROTOCOL_VERSION);
    let candle: Candle = round_trip(
        prng,
        "candleEvent.candle",
        &fixture["candleEvent"]["candle"],
        false,
    );
    assert_eq!(
        candle.is_snapshot, None,
        "historical candles carry no provenance"
    );
    let quote: StockQuote = round_trip(
        prng,
        "stockQuoteEvent.quote",
        &fixture["stockQuoteEvent"]["quote"],
        false,
    );
    assert!(quote.age_ms(quote.updated_at_ms - 1) == 0);
    for key in [
        "orderExecutionEvent",
        "orderStatusEvent",
        "orderExecutionEventAtLimits",
    ] {
        let order: IbkrOrderEvent = round_trip(prng, key, &fixture[key]["order"], false);
        assert!(!order.account_ref().is_empty());
    }
    for key in [
        "accountBalanceStreamRequest",
        "candleStreamRequest",
        "stockQuoteStreamRequest",
        "orderEventsStreamRequest",
    ] {
        let stream: StreamRequest = round_trip(prng, key, &f(key), true);
        assert_eq!(stream.version(), PROTOCOL_VERSION);
    }
    let is_snapshot = prng.coin();
    let event = serde_json::to_value(StreamEvent::Candle {
        version: PROTOCOL_VERSION,
        candle: Candle {
            is_snapshot: Some(is_snapshot),
            ..candle.clone()
        },
    })
    .expect("event serializes");
    assert_eq!(event["candle"]["isSnapshot"], is_snapshot);
    let parsed: Candle = serde_json::from_value(event["candle"].clone()).expect("candle parses");
    assert_eq!(parsed.is_snapshot, Some(is_snapshot));
}

fn order_types_match_their_groups(prng: &mut Prng) {
    let mut order_types = OrderType::ALL;
    prng.shuffle(&mut order_types);
    for order_type in order_types {
        order_type_matches_its_groups(order_type);
    }
    for (data_type, wire) in [
        (QuoteDataType::Live, "live"),
        (QuoteDataType::Frozen, "frozen"),
        (QuoteDataType::Delayed, "delayed"),
        (QuoteDataType::DelayedFrozen, "delayed_frozen"),
    ] {
        assert_eq!(
            serde_json::to_value(data_type).expect("serializes"),
            json!(wire)
        );
    }
}

fn order_type_matches_its_groups(order_type: OrderType) {
    let wire = order_type.wire_name();
    assert_eq!(OrderType::parse(wire), Some(order_type));
    assert_eq!(
        serde_json::to_value(order_type).expect("serializes"),
        json!(wire)
    );
    assert_eq!(OrderType::parse(&wire.to_ascii_uppercase()), None);
    assert_eq!(OrderType::parse(&format!("{wire} ")), None);
    let limit = wire.starts_with("limit") || wire == "stop_limit";
    let trailing = wire.starts_with("trailing");
    let auction = wire.ends_with("_on_open") || wire.ends_with("_on_close");
    let touched = wire.ends_with("_if_touched");
    let stop = wire.starts_with("stop") || touched;
    assert_eq!(order_type.needs_limit_price(), limit);
    assert_eq!(order_type.needs_stop_price(), stop);
    assert_eq!(order_type.is_trailing(), trailing);
    assert_eq!(order_type.is_auction(), auction);
    assert_eq!(order_type.is_on_open(), wire.ends_with("_on_open"));
    assert_eq!(
        order_type.fills_at_market(),
        wire.starts_with("market") || wire == "stop_market" || wire == "trailing_stop"
    );
    assert_eq!(
        order_type.accepts_cash_quantity(),
        wire == "market" || wire == "limit"
    );
    assert_eq!(
        order_type.links_as_exit(),
        matches!(wire, "market" | "limit" | "stop_market" | "stop_limit")
    );
    let tws = order_type.tws_order_type();
    let expected = match wire {
        "market" | "market_on_open" => "MKT",
        "limit" | "limit_on_open" => "LMT",
        "stop_market" => "STP",
        "stop_limit" => "STP LMT",
        "trailing_stop" => "TRAIL",
        "trailing_stop_limit" => "TRAIL LIMIT",
        "market_if_touched" => "MIT",
        "limit_if_touched" => "LIT",
        "market_on_close" => "MOC",
        _ => "LOC",
    };
    assert_eq!(tws, expected);
    for priority in [
        AdaptivePriority::Urgent,
        AdaptivePriority::Normal,
        AdaptivePriority::Patient,
    ] {
        let wire = serde_json::to_value(priority).expect("serializes");
        let wire = wire.as_str().expect("string");
        let mut capitalized = wire.to_owned();
        capitalized[..1].make_ascii_uppercase();
        assert_eq!(priority.tws_value(), capitalized);
    }
}

fn quote_ages_and_event_accounts_follow_the_contract(prng: &mut Prng) {
    let fixture = fixture();
    let mut quote: StockQuote =
        serde_json::from_value(fixture["stockQuoteEvent"]["quote"].clone()).expect("quote parses");
    quote.updated_at_ms = prng.between_i64(i64::MIN / 2, i64::MAX / 2);
    let now = match prng.below(3) {
        0 => quote.updated_at_ms + prng.between_i64(0, 1_000_000),
        1 => quote.updated_at_ms - prng.between_i64(1, 1_000_000),
        _ => prng.pick(&[i64::MIN, i64::MAX]).to_owned(),
    };
    let age = quote.age_ms(now);
    assert!(age >= 0, "an age is never negative");
    let exact = i128::from(now) - i128::from(quote.updated_at_ms);
    assert_eq!(i128::from(age), exact.clamp(0, i128::from(i64::MAX)));

    let account = format!("U{}", prng.between(1_000_000, 9_999_999));
    let key = *prng.pick(&[
        "orderExecutionEvent",
        "orderStatusEvent",
        "orderExecutionEventAtLimits",
    ]);
    let order: IbkrOrderEvent =
        serde_json::from_value(fixture[key]["order"].clone()).expect("parses");
    let order = match order {
        IbkrOrderEvent::Status(mut status) => {
            status.account_ref = account.clone();
            IbkrOrderEvent::Status(status)
        }
        IbkrOrderEvent::Execution(mut execution) => {
            execution.account_ref = account.clone();
            IbkrOrderEvent::Execution(execution)
        }
    };
    assert_eq!(order.account_ref(), account);
    let value = serde_json::to_value(&order).expect("serializes");
    let back: IbkrOrderEvent = serde_json::from_value(value.clone()).expect("round trips");
    assert_eq!(back, order);
    let mut extra = value;
    extra["unexpected"] = json!(1);
    assert!(serde_json::from_value::<IbkrOrderEvent>(extra).is_err());
    let stream = match prng.below(4) {
        0 => {
            json!({"operation": "account_balance", "version": PROTOCOL_VERSION, "accountRef": account})
        }
        1 => {
            json!({"operation": "candles", "version": PROTOCOL_VERSION, "symbol": "SPY", "timeframe": "5m"})
        }
        2 => {
            json!({"operation": "stock_quote", "version": PROTOCOL_VERSION, "symbol": "SPY", "conid": 1})
        }
        _ => json!({"operation": "order_events", "version": PROTOCOL_VERSION}),
    };
    let parsed: StreamRequest =
        serde_json::from_value(stream.clone()).expect("stream request parses");
    assert_eq!(parsed.version(), PROTOCOL_VERSION);
    let mut unknown = stream;
    unknown["extra"] = json!(true);
    assert!(serde_json::from_value::<StreamRequest>(unknown).is_err());
}

/// Every order outcome serializes to the wire name its `as_str` gives and parses back.
fn order_outcome_status_names_match_the_wire(prng: &mut Prng) {
    let mut statuses = [
        OrderOutcomeStatus::Filled,
        OrderOutcomeStatus::Accepted,
        OrderOutcomeStatus::Resting,
        OrderOutcomeStatus::Rejected,
        OrderOutcomeStatus::Cancelled,
        OrderOutcomeStatus::Indeterminate,
    ];
    prng.shuffle(&mut statuses);
    for status in statuses {
        let wire = serde_json::to_value(status).expect("serializes");
        assert_eq!(wire, status.as_str());
        let back: OrderOutcomeStatus = serde_json::from_value(wire).expect("parses");
        assert_eq!(back, status);
    }
}
