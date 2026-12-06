//! End-to-end simulations of the gateway against the scripted fake IB Gateway.
//!
//! `orders_match_the_broker_book` opens a fake Gateway whose seed decides every order's
//! fate (working, held, filled, partly filled, rejected, deactivated, pending, never
//! answered), every cancellation's (confirmed, filled first, refused, never answered),
//! reply delays that reorder batches and cross the bridge's deadlines, duplicated order
//! reports, and unanswered snapshots. A random sequence of plain orders, brackets,
//! reduce-only exits, cancellations, reconciliations, what-if previews, account-state
//! reads and market fills runs through the real `Gateway`. After each step the response
//! is checked against the fake's book, which is the truth: a filled answer means the
//! order filled, a working answer means IBKR works it, a rejection means nothing of it
//! works, nothing is ever sent twice, an unresolved outcome blocks the account until a
//! reconciliation finds the reference, a preview never places an order, account state
//! lists exactly the book's positions and working orders, and linked exits never close
//! more than the position, place each copy before cancelling its original, and cancel
//! every original before the new exit is sent.
//!
//! `connections_are_reused_until_they_fail` drives connection reuse: lookups reuse a
//! live client and its accounts, a slow refresh keeps it, a run of unanswered refreshes
//! replaces it, reads retry exactly once after the connection dropped, detection and
//! probes answer without the operation lock, and every candidate address is tried in
//! order.

use super::tws::{self, Book, BookOrder, Instrument, Received, Script, Tws};
use super::{Shape, customer_order_id, valid_request};
use crate::contract::{
    AccountStateRequest, CancelOrderRequest, GatewayDetection, InstrumentKind, OrderRequest,
    OrderResponse, OrderType, PROTOCOL_VERSION, ProtectionStatus, ReconcileOrderRequest,
    ReconcileOrderState,
};
use crate::gateway::{
    Gateway, GatewayConfig, GatewayError, MANAGED_ACCOUNTS_REFRESH, ORDER_CALLER_TIMEOUT_FLOOR,
};
use crate::sim_harness::{Prng, Simulation};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::session::orders_match_the_broker_book",
        orders_match_the_broker_book,
    )
    .seeds(160)
    // Seed 4: a repeated open-order report listed a working order twice in account state.
    .regressions(&[4]),
    Simulation::new(
        "gateway::session::connections_are_reused_until_they_fail",
        connections_are_reused_until_they_fail,
    )
    .seeds(48),
];

const CLIENT_ID: i32 = 17_654;
const OTHER_CLIENT_ID: i32 = 31;
const STOCK: i32 = 756_733;
const OPTION: i32 = 612_340_001;
const EPSILON: f64 = 1e-9;

/// A fake Gateway with a stock, an option and penny tick rules.
async fn start_fake(prng: &mut Prng, script: Script) -> Tws {
    let fake = Tws::start(prng, script).await;
    {
        let mut book = fake.book();
        book.instruments.push(Instrument::stock(STOCK, "SPY", 26));
        let mut option = Instrument::stock(OPTION, "SPY", 32);
        option.sec_type = "OPT";
        option.expiry = "20271217".to_string();
        option.strike = 600.0;
        option.right = "C";
        option.multiplier = 100.0;
        option.local_symbol = "SPY   271217C00600000".to_string();
        book.instruments.push(option);
        book.market_rules.insert(26, vec![(0.0, 0.01)]);
        book.market_rules.insert(32, vec![(0.0, 0.01), (3.0, 0.05)]);
    }
    fake
}

/// A random but plausible fake Gateway script.
fn random_script(prng: &mut Prng, accounts: &[&str]) -> Script {
    let mut script = Script::calm(accounts);
    let weight = |prng: &mut Prng| *prng.pick(&[0, 1, 2, 4, 8]);
    script.fates = [
        8,
        weight(prng),
        weight(prng),
        weight(prng),
        weight(prng),
        prng.below(2) as u32,
        weight(prng),
        weight(prng),
    ];
    script.cancel_fates = [8, weight(prng), weight(prng), prng.below(2) as u32];
    if prng.chance(1, 2) {
        script.delay_per_mille = prng.between(10, 300) as u32;
        script.max_delay = Duration::from_millis(*prng.pick(&[200, 1_500, 4_000, 9_000]));
    }
    script.duplicate_per_mille = *prng.pick(&[0, 100, 400]);
    script.snapshot_silence_per_mille = *prng.pick(&[0, 0, 0, 20]);
    script.what_if_reject_per_mille = *prng.pick(&[0, 300]);
    script
}

/// The book's working orders that would reduce a position, with their links.
///
/// A blocking OCA group (types 1 and 2) closes at most its largest member; every other
/// order closes its own remaining quantity. Bracket children of a working parent close
/// nothing yet.
fn book_exposure(book: &Book, account: &str, conid: i32) -> f64 {
    let position = book.position(account, conid);
    if position.abs() <= EPSILON {
        return 0.0;
    }
    let working: Vec<&BookOrder> = book
        .working()
        .filter(|order| order.account == account)
        .collect();
    let mut groups: Vec<((i32, String), f64)> = Vec::new();
    let mut loose = 0.0;
    for order in &working {
        let closes = (order.action == "SELL") == (position > 0.0);
        let held = order.parent_id > 0
            && working.iter().any(|parent| {
                parent.client_id == order.client_id && parent.order_id == order.parent_id
            });
        if order.conid != conid || !closes || held || order.remaining() <= EPSILON {
            continue;
        }
        if matches!(order.oca_type, 1 | 2) && !order.oca_group.is_empty() {
            let key = (order.client_id, order.oca_group.clone());
            match groups.iter_mut().find(|(group, _)| *group == key) {
                Some((_, largest)) => *largest = largest.max(order.remaining()),
                None => groups.push((key, order.remaining())),
            }
        } else {
            loose += order.remaining();
        }
    }
    loose + groups.iter().map(|(_, largest)| largest).sum::<f64>()
}

/// Requests received since `from` that place an order with `order_ref`.
fn places_of(book: &Book, from: usize, order_ref: &str) -> usize {
    book.received[from..]
        .iter()
        .filter(|received| matches!(received, Received::Place(order, false) if order.order_ref == order_ref))
        .count()
}

/// Checks an order response against the book's order for its reference.
fn check_outcome(book: &Book, order_ref: &str, response: &OrderResponse, what: &str) {
    let orders: Vec<&BookOrder> = book
        .by_ref(order_ref)
        .filter(|order| order.transmitted)
        .collect();
    let working = orders.iter().any(|order| order.working());
    let filled = orders.iter().map(|order| order.filled).fold(0.0, f64::max);
    let ok = matches!(response.status.as_str(), "filled" | "resting" | "accepted");
    assert_eq!(response.ok, ok, "{what}: ok flag of {response:?}");
    match response.status.as_str() {
        "filled" => assert!(
            orders
                .iter()
                .any(|order| order.status.as_str() == "Filled" && order.remaining() <= EPSILON),
            "{what}: reported filled but the book has {orders:?}"
        ),
        "resting" => assert!(
            working,
            "{what}: reported working but the book has {orders:?}"
        ),
        "accepted" => assert!(
            working || filled > 0.0,
            "{what}: reported accepted but the book has {orders:?}"
        ),
        "rejected" => assert!(
            !working && filled <= 0.0,
            "{what}: reported rejected but IBKR works or filled {orders:?}"
        ),
        "indeterminate" => {}
        other => panic!("{what}: unexpected status {other}"),
    }
}

/// A request for a plain, bracket or reduce-only order on the stock or the option.
fn order_request(prng: &mut Prng, account: &str, shape: Shape) -> OrderRequest {
    let (instrument, level) = match shape.kind {
        InstrumentKind::Stock => {
            if prng.coin() {
                (STOCK.to_string(), 650.0)
            } else {
                ("spy".to_string(), 650.0)
            }
        }
        InstrumentKind::Option => (OPTION.to_string(), 2.0),
    };
    let mut request = valid_request(prng, shape, &instrument, account, level, 0.01);
    if shape.kind == InstrumentKind::Option {
        // Option prices above 3 are on the nickel grid.
        for price in [&mut request.limit_price, &mut request.stop_price]
            .into_iter()
            .flatten()
        {
            *price = ((*price).min(2.99) * 100.0).round() / 100.0;
        }
    }
    request
}

/// Seeds the account with a position and some working exits in the stock.
fn seed_exits(prng: &mut Prng, fake: &Tws, account: &str) {
    let size = prng.between(1, 30) as f64 * if prng.chance(3, 4) { 1.0 } else { -1.0 };
    let mut book = fake.book();
    book.set_position(account, STOCK, size, 640.0);
    let closing = if size > 0.0 { "SELL" } else { "BUY" };
    let group = format!("oca-{}", customer_order_id(prng));
    for index in 0..prng.below(4) {
        let order_type = *prng.pick(&["LMT", "STP", "STP LMT", "TRAIL"]);
        let own = prng.chance(4, 5);
        let price = 600.0 + prng.below(100) as f64;
        let quantity = (prng.between(1, size.abs() as u64 + 3) as f64).max(1.0);
        let grouped = own && prng.coin();
        book.seed_order(BookOrder {
            client_id: if own { CLIENT_ID } else { OTHER_CLIENT_ID },
            order_id: 40 + index as i32,
            perm_id: 0,
            conid: STOCK,
            action: closing.to_string(),
            quantity,
            filled: 0.0,
            order_type: order_type.to_string(),
            limit_price: matches!(order_type, "LMT" | "STP LMT").then_some(price),
            aux_price: matches!(order_type, "STP" | "STP LMT").then_some(price - 1.0),
            tif: (*prng.pick(&["GTC", "DAY", "GTD"])).to_string(),
            account: account.to_string(),
            order_ref: customer_order_id(prng),
            oca_group: if grouped {
                group.clone()
            } else {
                String::new()
            },
            oca_type: if grouped {
                *prng.pick(&[1, 2, 2, 3])
            } else {
                0
            },
            parent_id: 0,
            outside_rth: prng.coin(),
            trailing_percent: (order_type == "TRAIL").then_some(1.5),
            limit_offset: None,
            cash_qty: None,
            algo_strategy: String::new(),
            algo_params: Vec::new(),
            transmit: true,
            transmitted: true,
            status: (*prng.pick(&["Submitted", "PreSubmitted", "PreSubmitted", "PendingSubmit"]))
                .to_string(),
        });
    }
}

/// One step of the order scenario.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Plain,
    Bracket,
    Exit,
    Cancel,
    Reconcile,
    Release,
    Preview,
    AccountState,
    MarketFill,
}

fn orders_match_the_broker_book(prng: &mut Prng) {
    let accounts: &[&str] = if prng.chance(1, 4) {
        &["U1234567", "U7654321"]
    } else {
        &["U1234567"]
    };
    let account = accounts[0];
    let script = random_script(prng, accounts);
    tws::run(|| async move {
        let fake = start_fake(prng, script).await;
        seed_exits(prng, &fake, account);
        let gateway =
            Gateway::new(GatewayConfig::new(vec![fake.address], CLIENT_ID).unwrap()).unwrap();
        for _ in 0..prng.between(2, 8) {
            let step = *prng.pick(&[
                Step::Plain,
                Step::Plain,
                Step::Bracket,
                Step::Exit,
                Step::Exit,
                Step::Cancel,
                Step::Cancel,
                Step::Reconcile,
                Step::Release,
                Step::Preview,
                Step::AccountState,
                Step::MarketFill,
            ]);
            run_step(prng, &fake, &gateway, account, step).await;
            // Late replies land and IBKR keeps working between requests.
            tws::pass(Duration::from_millis(prng.below(10_000))).await;
        }
    });
}

async fn run_step(prng: &mut Prng, fake: &Tws, gateway: &Gateway, account: &str, step: Step) {
    let from = fake.book().received.len();
    let blocked = gateway.pending_orders.lock().await.get(account).cloned();
    match step {
        Step::Plain | Step::Bracket | Step::Exit => {
            let mut shape = Shape::random(prng);
            match step {
                Step::Bracket => {
                    shape.order_type = *prng.pick(&[OrderType::Market, OrderType::Limit]);
                    shape.protected = true;
                }
                Step::Exit => {
                    shape.order_type = *prng.pick(&[
                        OrderType::Market,
                        OrderType::Limit,
                        OrderType::StopMarket,
                        OrderType::StopLimit,
                    ]);
                    shape.kind = InstrumentKind::Stock;
                    shape.reduce_only = true;
                }
                _ => {}
            }
            let mut request = order_request(prng, account, shape);
            if step == Step::Exit {
                let position = fake.book().position(account, STOCK);
                request.side = if position >= 0.0 { "sell" } else { "buy" }.to_string();
                if prng.chance(1, 8) {
                    request.side = if position >= 0.0 { "buy" } else { "sell" }.to_string();
                }
                request.instrument = STOCK.to_string();
                request.limit_price = request.limit_price.map(|_| 700.0);
                request.stop_price = request.stop_price.map(|_| 600.0);
                if request.order_type == "stop_limit" {
                    request.limit_price = Some(599.5);
                }
            }
            place_and_check(fake, gateway, account, request, blocked, from, step).await;
        }
        Step::Cancel => {
            let order_id = {
                let book = fake.book();
                let own: Vec<i32> = book
                    .working()
                    .filter(|order| order.client_id == CLIENT_ID && order.account == account)
                    .map(|order| order.order_id)
                    .collect();
                if own.is_empty() || prng.chance(1, 8) {
                    prng.between(1, 400) as i32
                } else {
                    *prng.pick(&own)
                }
            };
            cancel_and_check(fake, gateway, account, order_id, from).await;
        }
        Step::Reconcile | Step::Release => {
            let reference = match &blocked {
                Some(reference) if prng.chance(4, 5) => reference.clone(),
                _ => customer_order_id(prng),
            };
            let release = step == Step::Release;
            let response = tws::drive(gateway.reconcile_order(ReconcileOrderRequest {
                version: PROTOCOL_VERSION,
                connection_id: None,
                provider: "ibkr".to_string(),
                account_ref: account.to_string(),
                customer_order_id: reference.clone(),
                release,
            }))
            .await;
            let still_blocked = gateway.pending_orders.lock().await.get(account).cloned();
            let book = fake.book();
            assert!(
                book.received[from..].iter().all(|received| !matches!(
                    received,
                    Received::Place(..) | Received::Cancel(..)
                )),
                "reconciliation never places or cancels"
            );
            match response {
                Ok(response) => {
                    let listed = book.orders.iter().any(|order| {
                        order.transmitted
                            && order.order_ref == reference
                            && order.account == account
                    });
                    match response.state {
                        ReconcileOrderState::Released => assert!(release),
                        ReconcileOrderState::NotFound => {
                            assert!(!listed, "reconciliation missed {reference} that IBKR lists")
                        }
                        ReconcileOrderState::Open => assert!(
                            book.by_ref(&reference).any(BookOrder::working),
                            "found open but nothing works"
                        ),
                        ReconcileOrderState::Completed | ReconcileOrderState::Executed => {
                            assert!(listed)
                        }
                    }
                    let found = !matches!(
                        response.state,
                        ReconcileOrderState::NotFound | ReconcileOrderState::Released
                    );
                    if (found || release) && blocked.as_deref() == Some(reference.as_str()) {
                        assert_eq!(still_blocked, None, "a match or release clears the block");
                    } else {
                        assert_eq!(still_blocked, blocked, "the block stays without a match");
                    }
                }
                Err(error) => {
                    assert!(!release, "a release never fails: {error}");
                    assert_eq!(still_blocked, blocked, "errors never clear a block");
                }
            }
        }
        Step::Preview => {
            let shape = Shape::random(prng);
            let request = order_request(prng, account, shape);
            let orders_before = fake.book().orders.len();
            let preview = tws::drive(gateway.preview_order(request.clone())).await;
            let book = fake.book();
            assert_eq!(book.orders.len(), orders_before, "a preview places nothing");
            assert_eq!(places_of(&book, from, &request.customer_order_id), 0);
            if let Ok(preview) = preview {
                assert_eq!(preview.account_ref, account);
                for amount in [
                    preview.commission,
                    preview.min_commission,
                    preview.max_commission,
                    preview.initial_margin_change,
                    preview.maintenance_margin_after,
                ]
                .into_iter()
                .flatten()
                {
                    assert!(amount.is_finite() && amount.abs() < 1e15, "{amount}");
                }
                assert!(
                    preview
                        .warning
                        .as_ref()
                        .is_none_or(|warning| !warning.trim().is_empty())
                );
            }
        }
        Step::AccountState => {
            let state = tws::drive(gateway.account_state(AccountStateRequest {
                version: PROTOCOL_VERSION,
                account_ref: Some(account.to_string()),
            }))
            .await;
            if let Ok(state) = state {
                let book = fake.book();
                let mut positions: Vec<(i32, f64)> = book
                    .positions
                    .iter()
                    .filter(|position| position.account == account && position.size != 0.0)
                    .map(|position| (position.conid, position.size))
                    .collect();
                positions.sort_by_key(|(conid, _)| *conid);
                let mut reported: Vec<(i32, f64)> = state
                    .positions
                    .iter()
                    .map(|position| (position.contract_id, position.size))
                    .collect();
                reported.sort_by_key(|(conid, _)| *conid);
                assert_eq!(
                    reported, positions,
                    "account state lists the book's positions"
                );
                let mut working: Vec<i32> = book
                    .working()
                    .filter(|order| order.client_id == CLIENT_ID && order.account == account)
                    .map(|order| order.order_id)
                    .collect();
                working.sort_unstable();
                let listed: Vec<i32> = state.orders.iter().map(|order| order.order_id).collect();
                assert_eq!(
                    listed, working,
                    "account state lists this client's working orders"
                );
            }
        }
        Step::MarketFill => {
            let target = {
                let book = fake.book();
                let working: Vec<(i32, i32, f64)> = book
                    .working()
                    .map(|order| (order.client_id, order.order_id, order.remaining()))
                    .collect();
                (!working.is_empty()).then(|| *prng.pick(&working))
            };
            if let Some((client_id, order_id, remaining)) = target {
                let quantity = if prng.coin() {
                    remaining
                } else {
                    (remaining / 2.0).floor().max(1.0)
                };
                fake.market_fill(client_id, order_id, quantity);
            }
        }
    }
}

async fn place_and_check(
    fake: &Tws,
    gateway: &Gateway,
    account: &str,
    request: OrderRequest,
    blocked: Option<String>,
    from: usize,
    step: Step,
) {
    let reference = request.customer_order_id.clone();
    let exposure_before = book_exposure(&fake.book(), account, STOCK);
    let position_before = fake.book().position(account, STOCK);
    let started = tokio::time::Instant::now();
    let result = tws::drive(gateway.order(request.clone())).await;
    assert!(
        started.elapsed() < ORDER_CALLER_TIMEOUT_FLOOR,
        "the order took {:?}, past the caller's deadline",
        started.elapsed()
    );
    let still_blocked = gateway.pending_orders.lock().await.get(account).cloned();
    let book = fake.book();
    let places = places_of(&book, from, &reference);
    assert!(places <= 1, "the order was sent {places} times");
    let response = match result {
        Ok(response) => response,
        Err(error) => {
            assert_eq!(places, 0, "an error means nothing was sent: {error}");
            assert!(
                book.received[from..].iter().all(|received| !matches!(
                    received,
                    Received::Place(_, false) | Received::Cancel(..)
                )),
                "an error means nothing changed at IBKR: {error}"
            );
            assert_eq!(still_blocked, blocked, "an error leaves the block");
            if step == Step::Exit && matches!(error, GatewayError::Input(_)) {
                assert!(error.to_string().contains("linked exit refused"), "{error}");
            }
            return;
        }
    };
    if let Some(earlier) = blocked {
        assert_eq!(response.status.as_str(), "indeterminate");
        assert_eq!(
            response.customer_order_id.as_deref(),
            Some(earlier.as_str())
        );
        assert_eq!(places, 0, "a blocked account sends nothing");
        assert!(
            book.received[from..].iter().all(|received| !matches!(
                received,
                Received::Place(_, false) | Received::Cancel(..)
            )),
            "a blocked account changes nothing"
        );
        assert_eq!(still_blocked, Some(earlier));
        return;
    }
    if response.status.as_str() == "indeterminate" {
        assert_eq!(
            still_blocked,
            Some(reference.clone()),
            "an unknown outcome blocks the account"
        );
    } else {
        assert_eq!(still_blocked, None, "a definitive outcome leaves no block");
    }
    let sent = places == 1;
    if sent && step == Step::Plain {
        check_wire(&book, from, &request, account);
    }
    if response.order_id.is_some() || response.ok {
        assert!(
            sent,
            "a response naming an order means it was sent: {response:?}"
        );
    }
    if sent {
        check_outcome(&book, &reference, &response, "order");
    } else {
        assert!(!response.ok, "nothing was sent, yet {response:?}");
    }
    if let Some(protection) = &response.protection {
        let parent = book
            .by_ref(&reference)
            .next()
            .expect("a bracket parent in the book")
            .clone();
        for leg in &protection.legs {
            let child = book
                .by_ref(&leg.customer_order_id)
                .next()
                .expect("a bracket child in the book");
            assert_eq!(child.parent_id, parent.order_id);
            assert_eq!(child.quantity, parent.quantity);
            assert_ne!(child.action, parent.action);
            assert_eq!(child.oca_type, 2);
            assert_eq!(child.oca_group, format!("oca-{reference}"));
            match leg.status {
                ProtectionStatus::Attached | ProtectionStatus::Pending => assert!(
                    child.working() || child.filled > 0.0,
                    "a protecting child must work: {child:?} in {response:?}"
                ),
                ProtectionStatus::Rejected => assert!(
                    !child.working(),
                    "a rejected child must not work: {child:?} in {response:?}"
                ),
                ProtectionStatus::Unknown => {}
            }
        }
        // Only the last bracket order transmits.
        let sent: Vec<&BookOrder> = book.received[from..]
            .iter()
            .filter_map(|received| match received {
                Received::Place(order, false) => Some(order.as_ref()),
                _ => None,
            })
            .collect();
        for (index, order) in sent.iter().enumerate() {
            assert_eq!(order.transmit, index + 1 == sent.len(), "{sent:?}");
        }
    }
    if step == Step::Exit && sent {
        check_exit(
            &book,
            account,
            &reference,
            &response,
            from,
            exposure_before,
            position_before,
        );
    }
}

/// The order IBKR received carries exactly what the request asked for.
fn check_wire(book: &Book, from: usize, request: &OrderRequest, account: &str) {
    let sent = book.received[from..]
        .iter()
        .find_map(|received| match received {
            Received::Place(order, false) if order.order_ref == request.customer_order_id => {
                Some(order)
            }
            _ => None,
        })
        .expect("the placed order");
    let order_type = OrderType::parse(&request.order_type).unwrap();
    assert_eq!(sent.order_type, order_type.tws_order_type());
    assert_eq!(
        sent.action,
        if request.side == "buy" { "BUY" } else { "SELL" }
    );
    assert_eq!(sent.limit_price, request.limit_price);
    assert_eq!(sent.aux_price, request.stop_price);
    assert_eq!(sent.trailing_percent, request.trailing_percent);
    assert_eq!(sent.limit_offset, request.limit_offset);
    match request.quantity {
        Some(quantity) => assert_eq!((sent.quantity, sent.cash_qty), (quantity, None)),
        None => assert_eq!(sent.cash_qty, Some(request.size_usd)),
    }
    let tif = if order_type.is_on_open() {
        "OPG"
    } else {
        match request.time_in_force.as_str() {
            "day" => "DAY",
            "ioc" => "IOC",
            "fok" => "FOK",
            _ => "GTC",
        }
    };
    assert_eq!(sent.tif, tif);
    assert_eq!(sent.outside_rth, request.outside_rth);
    assert_eq!(sent.account, account);
    assert!(sent.transmit);
    match request.algo {
        Some(algo) => {
            assert_eq!(sent.algo_strategy, "Adaptive");
            assert_eq!(
                sent.algo_params,
                vec![(
                    "adaptivePriority".to_string(),
                    algo.priority.tws_value().to_string()
                )]
            );
        }
        None => assert!(sent.algo_strategy.is_empty()),
    }
}

/// Linked-exit safety: copies before cancels, cancels before the exit, never over the position.
fn check_exit(
    book: &Book,
    account: &str,
    reference: &str,
    response: &OrderResponse,
    from: usize,
    exposure_before: f64,
    position_before: f64,
) {
    let events = &book.received[from..];
    let exit_at = events
        .iter()
        .position(|received| matches!(received, Received::Place(order, false) if order.order_ref == reference))
        .expect("the exit was sent");
    let Received::Place(exit, _) = &events[exit_at] else {
        unreachable!()
    };
    assert_eq!(exit.oca_type, 2, "an exit is linked: {exit:?}");
    assert!(
        exit.quantity <= position_before.abs() + EPSILON,
        "the exit {} exceeds the {position_before} position",
        exit.quantity
    );
    for (at, received) in events.iter().enumerate() {
        let Received::Cancel(client_id, order_id) = received else {
            continue;
        };
        assert!(at < exit_at, "a cancellation followed the exit: {events:?}");
        let original = book
            .orders
            .iter()
            .find(|order| order.client_id == *client_id && order.order_id == *order_id)
            .expect("cancelled order in the book");
        assert!(
            events[..at].iter().any(|earlier| matches!(
                earlier,
                Received::Place(copy, false) if copy.order_ref == original.order_ref && copy.order_id != original.order_id
            )),
            "original #{order_id} was cancelled before its copy was placed: {events:?}"
        );
    }
    if response.ok {
        let exposure = book_exposure(book, account, STOCK);
        let position = book.position(account, STOCK).abs();
        assert!(
            exposure <= position + EPSILON || exposure <= exposure_before + EPSILON,
            "linked exits could close {exposure} of the {position} position (before: {exposure_before})"
        );
        let linked = response
            .exit
            .as_ref()
            .expect("an accepted exit names its group");
        assert_eq!(linked.oca_group, exit.oca_group);
    }
}

async fn cancel_and_check(
    fake: &Tws,
    gateway: &Gateway,
    account: &str,
    order_id: i32,
    from: usize,
) {
    let (was_working, siblings) = {
        let book = fake.book();
        let target = book
            .working()
            .find(|order| order.client_id == CLIENT_ID && order.order_id == order_id)
            .cloned();
        let siblings: Vec<String> = target
            .as_ref()
            .filter(|target| !target.oca_group.is_empty())
            .map(|target| {
                book.working()
                    .filter(|other| {
                        other.client_id == CLIENT_ID
                            && other.oca_group == target.oca_group
                            && other.order_id != target.order_id
                    })
                    .map(|other| other.order_ref.clone())
                    .collect()
            })
            .unwrap_or_default();
        (target.is_some(), siblings)
    };
    let started = tokio::time::Instant::now();
    let response = tws::drive(gateway.cancel_order(CancelOrderRequest {
        version: PROTOCOL_VERSION,
        connection_id: None,
        provider: "ibkr".to_string(),
        account_ref: Some(account.to_string()),
        order_id,
    }))
    .await;
    assert!(
        started.elapsed() < ORDER_CALLER_TIMEOUT_FLOOR,
        "the cancellation took {:?}, past the caller's deadline",
        started.elapsed()
    );
    let book = fake.book();
    let Ok(response) = response else {
        assert!(
            book.received[from..].iter().all(|received| !matches!(
                received,
                Received::Place(_, false) | Received::Cancel(..)
            )),
            "a failed cancellation changed nothing"
        );
        return;
    };
    let target = book
        .orders
        .iter()
        .rfind(|order| order.client_id == CLIENT_ID && order.order_id == order_id);
    let working_now = target.is_some_and(|target| target.transmitted && target.working());
    match response.status.as_str() {
        "cancelled" => {
            assert!(response.ok);
            assert!(
                was_working && !working_now,
                "reported cancelled but {target:?}"
            );
            if !response.message.contains("Warning")
                && response.message.contains("Kept its linked exits")
            {
                for sibling in &siblings {
                    assert!(
                        book.by_ref(sibling).any(BookOrder::working),
                        "sibling exit {sibling} was lost: {:?}",
                        book.orders
                    );
                }
            }
        }
        "filled" => assert!(
            target.is_some_and(|target| target.filled > 0.0),
            "{target:?}"
        ),
        "rejected" => {
            assert!(!response.ok);
            assert!(
                working_now || !was_working,
                "reported not cancelled but the order is gone: {target:?}"
            );
            if !was_working {
                assert!(
                    book.received[from..]
                        .iter()
                        .all(|received| !matches!(received, Received::Cancel(..))),
                    "an order that is not open is never cancelled"
                );
            }
        }
        "indeterminate" => assert!(!response.ok),
        other => panic!("unexpected cancellation status {other}"),
    }
}

fn connections_are_reused_until_they_fail(prng: &mut Prng) {
    let answered = if prng.coin() {
        usize::MAX
    } else {
        prng.between(1, 4) as usize
    };
    let mut script = Script::calm(&["U1234567"]);
    script.account_answers = answered;
    // IB Gateway 1045 warns before every accounts answer; the warning hides nothing.
    script.upgrade_notice = prng.coin();
    tws::run(|| async move {
        let fake = start_fake(prng, script).await;
        // A refused candidate before the Gateway: an unbound loopback port.
        let refused = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let addresses = if prng.coin() {
            vec![refused, fake.address]
        } else {
            vec![fake.address]
        };
        let gateway = Gateway::new(GatewayConfig::new(addresses, CLIENT_ID).unwrap()).unwrap();
        let first = tws::drive(gateway.connect_for_account(Some("U1234567"))).await;
        let Ok((first, accounts)) = first else {
            panic!("the first connection must succeed: {:?}", first.err());
        };
        assert_eq!(accounts, ["U1234567"]);
        let requests = fake.book().account_requests;
        for _ in 0..prng.between(1, 4) {
            let (client, _) = tws::drive(gateway.connect_for_account(Some("U1234567")))
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&client, &first), "a live client is reused");
        }
        assert_eq!(
            fake.book().account_requests,
            requests,
            "reuse asks nothing again"
        );
        assert_eq!(fake.book().connections, 1);
        // An account the Gateway does not list forces a refresh and then a new client.
        let other = tws::drive(gateway.connect_for_account(Some("U0000000"))).await;
        assert!(other.is_err(), "an unknown account is unavailable");
        for _ in 0..prng.between(1, 5) {
            tws::pass(MANAGED_ACCOUNTS_REFRESH).await;
            let lookup = tws::drive(gateway.connect_for_account(None)).await;
            let book_answers = fake.book().script.account_answers;
            if answered == usize::MAX {
                assert!(lookup.is_ok(), "{:?}", lookup.err());
            } else if book_answers == 0 && lookup.is_err() {
                assert!(
                    gateway.active.lock().await.is_none(),
                    "a failed lookup keeps no client"
                );
                break;
            }
        }
        // A read retries once, and only after its connection dropped.
        if let Ok((client, _)) = tws::drive(gateway.connect_for_account(None)).await {
            let attempts = AtomicUsize::new(0);
            let failed = tws::drive(gateway.read_reconnecting_once(|| async {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(GatewayError::Unavailable("IBKR read timed out".to_string()))
            }))
            .await;
            assert!(failed.is_err());
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                1,
                "a live connection is not retried"
            );
            let attempts = AtomicUsize::new(0);
            let dropped = tws::drive(gateway.read_reconnecting_once(|| async {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    client.disconnect().await;
                    return Err(GatewayError::Unavailable(
                        "IBKR read failed: reset".to_string(),
                    ));
                }
                Ok(())
            }))
            .await;
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                2,
                "a dropped connection is retried once"
            );
            assert!(dropped.is_ok());
            let attempts = AtomicUsize::new(0);
            let provider = tws::drive(gateway.read_reconnecting_once(|| async {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(GatewayError::Provider("IBKR refused".to_string()))
            }))
            .await;
            assert!(matches!(provider, Err(GatewayError::Provider(_))));
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                1,
                "a provider failure is not retried"
            );
        }
        // Detection and probes never wait for the operation lock.
        let operation = Arc::clone(&gateway.operation);
        let _held = operation.lock().await;
        let detection = tws::drive(gateway.detect()).await;
        if answered == usize::MAX {
            assert!(
                matches!(&detection, Ok(GatewayDetection::Connected { accounts, .. }) if accounts == &["U1234567"]),
                "{detection:?}"
            );
            let probe = tws::drive(gateway.probe(Some("U1234567".to_string()))).await;
            assert_eq!(probe.unwrap().account_ref.as_deref(), Some("U1234567"));
            let mismatch = tws::drive(gateway.probe(Some("U0000000".to_string()))).await;
            assert!(mismatch.is_err());
        }
    });
}
