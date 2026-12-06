//! Simulations of order-event normalization, execution times and the event hub.
//!
//! Normalizer scenarios feed random TWS order messages from two API clients (open and
//! completed order details, what-if echoes, statuses before and after their details,
//! repeated statuses from open-order reads, executions repeated by snapshots, partial
//! fills, executions known only by permanent id, commissions before and after their
//! execution, other accounts, and fields outside the renderer bounds) to the real
//! normalizer and to a reference model kept in plain vectors. Every call must emit
//! exactly the model's events, every event must fit the renderer contract, and each
//! account's replay must be its latest forwarded statuses then its executions, oldest
//! first. A separate scenario overflows the bounded caches.
//!
//! Time scenarios format random instants in every TWS shape (named zones, Windows and
//! localized aliases, the session zone, UTC) and check the parser returns the instant
//! (or the earlier reading of an ambiguous hour), and never guesses for malformed text
//! or unknown zones.
//!
//! Hub scenarios pump a scripted provider stream (data, warning notices, an error or
//! the end) under paused time while consumers of different accounts subscribe at random
//! moments: each consumer sees its replay, then exactly its account's live events, then
//! the outage; a consumer arriving after the end is told at once; a consumer that falls
//! a full channel behind is told to resubscribe; priming reads feed details and other
//! clients' fills once.

use super::*;
use crate::sim_harness::{Prng, Simulation};
use ibapi::contracts::{Contract, SecurityType};
use ibapi::orders::{Execution, Order, OrderState, OrderStatusKind};
use ibapi::prelude::Notice;
use time::OffsetDateTime;
use time_tz::OffsetDateTimeExt;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "order_events::normalizer_matches_reference_model",
        normalizer_matches_reference_model,
    )
    .seeds(384),
    Simulation::new(
        "order_events::normalizer_caches_stay_bounded",
        normalizer_caches_stay_bounded,
    )
    .seeds(4),
    Simulation::new(
        "order_events::execution_times_round_trip_every_format",
        execution_times_round_trip_every_format,
    )
    .seeds(256),
    Simulation::new(
        "order_events::hub_delivers_replay_then_live_events_per_account",
        hub_delivers_replay_then_live_events_per_account,
    )
    .seeds(128),
];

const CLIENTS: [i32; 2] = [17_654, 17_655];
const ACCOUNTS: [&str; 2] = ["DU1234567", "DU7654321"];

// ------------------------------------------------------------------ bounds

fn fits(text: &str, units: usize) -> bool {
    !text.is_empty() && text == text.trim() && text.encode_utf16().count() <= units
}

fn check_bounds(event: &IbkrOrderEvent) {
    let quantity = |value: f64| (0.0..=1e9).contains(&value);
    let price = |value: Option<f64>| value.is_none_or(|value| value > 0.0 && value <= 1e9);
    let amount = |value: Option<f64>| value.is_none_or(|value| value.abs() <= 1e15);
    let optional =
        |value: &Option<String>, units: usize| value.as_ref().is_none_or(|text| fits(text, units));
    match event {
        IbkrOrderEvent::Status(status) => {
            assert!(fits(&status.account_ref, 512) && fits(&status.symbol, 100));
            assert!(fits(&status.security_type, 32) && fits(&status.currency, 16));
            assert!(fits(&status.order_type, 32) && fits(&status.status, 32));
            assert!(optional(&status.order_ref, 512) && optional(&status.oca_group, 512));
            assert!(optional(&status.local_symbol, 100));
            assert!(quantity(status.filled) && quantity(status.remaining));
            assert!(price(status.avg_fill_price) && price(status.last_fill_price));
            assert!((0..=MAX_SAFE_INTEGER).contains(&status.perm_id));
            assert!(status.order_id > 0 && status.conid > 0);
            assert!(status.parent_id.is_none_or(|id| id > 0));
        }
        IbkrOrderEvent::Execution(execution) => {
            assert!(fits(&execution.account_ref, 512) && fits(&execution.exec_id, 512));
            assert!(fits(&execution.symbol, 100) && fits(&execution.security_type, 32));
            assert!(fits(&execution.currency, 16));
            assert!(optional(&execution.order_ref, 512) && optional(&execution.oca_group, 512));
            assert!(optional(&execution.local_symbol, 100) && optional(&execution.order_type, 32));
            assert!(optional(&execution.commission_currency, 16));
            assert!(execution.quantity > 0.0 && execution.quantity <= 1e9);
            assert!(execution.price > 0.0 && execution.price <= 1e9);
            assert!(quantity(execution.cumulative_quantity) && quantity(execution.avg_price));
            assert!(amount(execution.commission) && amount(execution.realized_pnl));
            assert!((0..=MAX_SAFE_INTEGER).contains(&execution.perm_id));
            assert!(execution.conid > 0);
            assert!(
                execution
                    .executed_at_ms
                    .is_none_or(|ms| (1..=MAX_SAFE_INTEGER).contains(&ms))
            );
        }
    }
}

// ------------------------------------------------------------------ model

fn text(value: &str, units: usize) -> Option<String> {
    let trimmed = value.trim();
    let length: usize = trimmed.chars().map(char::len_utf16).sum();
    (!trimmed.is_empty() && length <= units).then(|| trimmed.to_owned())
}

fn quantity(value: f64) -> f64 {
    if value.is_finite() && (0.0..=1e9).contains(&value) {
        value
    } else {
        0.0
    }
}

fn price(value: Option<f64>) -> Option<f64> {
    value.filter(|value| value.is_finite() && *value > 0.0 && *value <= 1e9)
}

fn amount(value: Option<f64>) -> Option<f64> {
    value.filter(|value| value.is_finite() && value.abs() <= 1e15)
}

fn safe(value: i64) -> i64 {
    if (0..=MAX_SAFE_INTEGER).contains(&value) {
        value
    } else {
        0
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Details {
    account: String,
    perm: i64,
    parent: Option<i32>,
    oca: Option<String>,
    reference: Option<String>,
    conid: i64,
    symbol: String,
    local: Option<String>,
    security: String,
    currency: String,
    side: OrderEventSide,
    kind: String,
}

/// Insertion-ordered list that drops its oldest entries past a limit.
struct Ordered<K, V> {
    entries: Vec<(K, V)>,
    limit: usize,
}

impl<K: PartialEq + Clone, V> Ordered<K, V> {
    fn new(limit: usize) -> Self {
        Self {
            entries: Vec::new(),
            limit,
        }
    }
    fn get(&self, key: &K) -> Option<&V> {
        self.entries
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, value)| value)
    }
    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.entries
            .iter_mut()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, value)| value)
    }
    fn put(&mut self, key: K, value: V) {
        match self.get_mut(&key) {
            Some(slot) => *slot = value,
            None => self.entries.push((key, value)),
        }
        while self.entries.len() > self.limit {
            self.entries.remove(0);
        }
    }
    fn take(&mut self, key: &K) -> Option<V> {
        let index = self
            .entries
            .iter()
            .position(|(candidate, _)| candidate == key)?;
        Some(self.entries.remove(index).1)
    }
}

struct Model {
    zone: Option<&'static Tz>,
    orders: Ordered<(i32, i32), Details>,
    by_perm: Ordered<i64, Details>,
    statuses: Ordered<(i32, i32), (OrderStatus, Option<IbkrOrderStatusEvent>)>,
    executions: Ordered<String, IbkrExecutionEvent>,
    commissions: Ordered<String, CommissionReport>,
}

impl Model {
    fn new(zone: Option<&'static Tz>) -> Self {
        Self {
            zone,
            orders: Ordered::new(1_024),
            by_perm: Ordered::new(1_024),
            statuses: Ordered::new(1_024),
            executions: Ordered::new(2_048),
            commissions: Ordered::new(256),
        }
    }

    fn details(order: &OrderData) -> Option<Details> {
        if order.order.what_if || (order.order_id <= 0 && order.order.perm_id <= 0) {
            return None;
        }
        if order.contract.contract_id <= 0 {
            return None;
        }
        let blocking = matches!(
            order.order.oca_type,
            OcaType::CancelWithBlock | OcaType::ReduceWithBlock
        );
        Some(Details {
            account: text(&order.order.account, 512)?,
            perm: safe(order.order.perm_id),
            parent: (order.order.parent_id > 0).then_some(order.order.parent_id),
            oca: if blocking {
                text(&order.order.oca_group, 512)
            } else {
                None
            },
            reference: text(&order.order.order_ref, 512),
            conid: i64::from(order.contract.contract_id),
            symbol: text(&order.contract.symbol.to_string(), 100)?,
            local: text(&order.contract.local_symbol, 100),
            security: text(&order.contract.security_type.to_string(), 32)?,
            currency: text(&order.contract.currency.to_string(), 16)?,
            side: if matches!(order.order.action, Action::Buy) {
                OrderEventSide::Buy
            } else {
                OrderEventSide::Sell
            },
            kind: text(&order.order.order_type, 32)?.to_uppercase(),
        })
    }

    fn enrich(execution: &mut IbkrExecutionEvent, details: &Details) {
        execution.parent_id = execution.parent_id.or(details.parent);
        if execution.order_type.is_none() {
            execution.order_type = Some(details.kind.clone());
        }
        execution.oca_group = execution.oca_group.clone().or_else(|| details.oca.clone());
        execution.order_ref = execution
            .order_ref
            .clone()
            .or_else(|| details.reference.clone());
        if execution.perm_id == 0 {
            execution.perm_id = details.perm;
        }
    }

    fn commission(execution: &mut IbkrExecutionEvent, report: &CommissionReport) {
        execution.commission = amount(Some(report.commission));
        execution.commission_currency = text(&report.currency, 16);
        execution.realized_pnl = amount(report.realized_pnl);
    }

    fn forward(&mut self, key: (i32, i32), status: &OrderStatus) -> Vec<IbkrOrderEvent> {
        let Some(details) = self.orders.get(&key).cloned() else {
            return Vec::new();
        };
        let Some(label) = text(status.status.as_str(), 32) else {
            return Vec::new();
        };
        let event = IbkrOrderStatusEvent {
            account_ref: details.account.clone(),
            order_id: status.order_id,
            perm_id: safe(status.perm_id).max(details.perm),
            parent_id: (status.parent_id > 0)
                .then_some(status.parent_id)
                .or(details.parent),
            oca_group: details.oca.clone(),
            client_id: status.client_id,
            order_ref: details.reference.clone(),
            conid: details.conid,
            symbol: details.symbol.clone(),
            local_symbol: details.local.clone(),
            security_type: details.security.clone(),
            currency: details.currency.clone(),
            side: details.side,
            order_type: details.kind.clone(),
            status: label,
            filled: quantity(status.filled),
            remaining: quantity(status.remaining),
            avg_fill_price: price(status.average_fill_price),
            last_fill_price: price(status.last_fill_price),
        };
        let Some((_, forwarded)) = self.statuses.get_mut(&key) else {
            return Vec::new();
        };
        let unchanged = forwarded.as_ref().is_some_and(|previous| {
            (
                previous.status.as_str(),
                previous.filled,
                previous.remaining,
                previous.avg_fill_price,
            ) == (
                event.status.as_str(),
                event.filled,
                event.remaining,
                event.avg_fill_price,
            ) && (previous.parent_id, &previous.oca_group, previous.perm_id)
                == (event.parent_id, &event.oca_group, event.perm_id)
        });
        if unchanged {
            return Vec::new();
        }
        *forwarded = Some(event.clone());
        vec![IbkrOrderEvent::Status(event)]
    }

    fn observe(&mut self, update: &OrderUpdate) -> Vec<IbkrOrderEvent> {
        match update {
            OrderUpdate::OpenOrder(order) => self.observe_details(order),
            OrderUpdate::OrderStatus(status) => {
                if status.order_id <= 0 {
                    return Vec::new();
                }
                let key = (status.client_id, status.order_id);
                let forwarded = self
                    .statuses
                    .get(&key)
                    .and_then(|(_, forwarded)| forwarded.clone());
                self.statuses.put(key, (status.clone(), forwarded));
                self.forward(key, status)
            }
            OrderUpdate::ExecutionData(data) => self.observe_execution(data),
            OrderUpdate::CommissionReport(report) => {
                let exec_id = report.execution_id.trim().to_owned();
                if exec_id.is_empty() {
                    return Vec::new();
                }
                let Some(execution) = self.executions.get_mut(&exec_id) else {
                    self.commissions.put(exec_id, report.clone());
                    return Vec::new();
                };
                let before = execution.clone();
                Self::commission(execution, report);
                if *execution == before {
                    Vec::new()
                } else {
                    vec![IbkrOrderEvent::Execution(execution.clone())]
                }
            }
            OrderUpdate::OrderBound(_) => Vec::new(),
        }
    }

    fn observe_details(&mut self, order: &OrderData) -> Vec<IbkrOrderEvent> {
        let Some(details) = Self::details(order) else {
            return Vec::new();
        };
        let key = (order.order.client_id, order.order_id);
        if order.order_id > 0 {
            self.orders.put(key, details.clone());
        }
        if details.perm > 0 {
            self.by_perm.put(details.perm, details.clone());
        }
        let mut events = Vec::new();
        if let (true, Some((status, _))) = (order.order_id > 0, self.statuses.get(&key).cloned()) {
            events.extend(self.forward(key, &status));
        }
        for (_, execution) in &mut self.executions.entries {
            let by_id = order.order_id > 0 && (execution.client_id, execution.order_id) == key;
            let by_perm = details.perm > 0 && execution.perm_id == details.perm;
            if !(by_id || by_perm) || execution.account_ref != details.account {
                continue;
            }
            let before = execution.clone();
            Self::enrich(execution, &details);
            if *execution != before {
                events.push(IbkrOrderEvent::Execution(execution.clone()));
            }
        }
        events
    }

    fn observe_execution(&mut self, data: &ExecutionData) -> Vec<IbkrOrderEvent> {
        let execution = &data.execution;
        let (Some(exec_id), Some(account), Some(shares), Some(fill_price)) = (
            text(&execution.execution_id, 512),
            text(&execution.account_number, 512),
            price(Some(execution.shares)),
            price(Some(execution.price)),
        ) else {
            return Vec::new();
        };
        let (Some(symbol), Some(security), Some(currency)) = (
            text(&data.contract.symbol.to_string(), 100),
            text(&data.contract.security_type.to_string(), 32),
            text(&data.contract.currency.to_string(), 16),
        ) else {
            return Vec::new();
        };
        if self.executions.get(&exec_id).is_some() || data.contract.contract_id <= 0 {
            return Vec::new();
        }
        let mut event = IbkrExecutionEvent {
            account_ref: account,
            order_id: execution.order_id,
            perm_id: safe(execution.perm_id),
            parent_id: None,
            oca_group: None,
            client_id: execution.client_id,
            order_ref: text(&execution.order_reference, 512),
            order_type: None,
            conid: i64::from(data.contract.contract_id),
            symbol,
            local_symbol: text(&data.contract.local_symbol, 100),
            security_type: security,
            currency,
            side: if matches!(execution.side, ExecutionSide::Bought) {
                OrderEventSide::Buy
            } else {
                OrderEventSide::Sell
            },
            exec_id: exec_id.clone(),
            executed_at_ms: parse_execution_time(&execution.time, self.zone),
            quantity: shares,
            price: fill_price,
            cumulative_quantity: quantity(execution.cumulative_quantity),
            avg_price: quantity(execution.average_price),
            liquidation: execution.liquidation != 0,
            commission: None,
            commission_currency: None,
            realized_pnl: None,
        };
        let by_id = (execution.order_id > 0)
            .then(|| {
                self.orders
                    .get(&(execution.client_id, execution.order_id))
                    .cloned()
            })
            .flatten();
        let details = by_id
            .or_else(|| {
                (event.perm_id > 0)
                    .then(|| self.by_perm.get(&event.perm_id).cloned())
                    .flatten()
            })
            .filter(|details| details.account == event.account_ref);
        if let Some(details) = details {
            Self::enrich(&mut event, &details);
        }
        if let Some(report) = self.commissions.take(&exec_id) {
            Self::commission(&mut event, &report);
        }
        self.executions.put(exec_id, event.clone());
        vec![IbkrOrderEvent::Execution(event)]
    }

    fn replay(&self, account: &str) -> Vec<IbkrOrderEvent> {
        let mut events: Vec<IbkrOrderEvent> = self
            .statuses
            .entries
            .iter()
            .filter_map(|(_, (_, forwarded))| forwarded.clone())
            .filter(|status| status.account_ref == account)
            .map(IbkrOrderEvent::Status)
            .collect();
        events.extend(
            self.executions
                .entries
                .iter()
                .filter(|(_, execution)| execution.account_ref == account)
                .map(|(_, execution)| IbkrOrderEvent::Execution(execution.clone())),
        );
        events
    }
}

// ------------------------------------------------------------------ generators

fn contract(prng: &mut Prng) -> Contract {
    let symbol = match prng.weighted(&[8, 1, 1]) {
        0 => prng.pick(&["SPY", "AAPL", "TSLA"]).to_string(),
        1 => "S".repeat(101),
        _ => "  ".to_owned(),
    };
    let mut contract = Contract::stock(symbol.as_str()).build();
    contract.contract_id = *prng.pick(&[756_733, 265_598, 756_733, 0, -4]);
    contract.local_symbol = prng
        .pick(&["SPY", "", "L".repeat(101).as_str()])
        .to_string();
    if prng.chance(1, 8) {
        contract.security_type = SecurityType::Option;
    }
    if prng.chance(1, 12) {
        contract.currency = "C".repeat(17).as_str().into();
    }
    contract
}

fn account(prng: &mut Prng) -> String {
    match prng.weighted(&[10, 1, 1, 1]) {
        0 => prng.pick(&ACCOUNTS).to_string(),
        1 => " ".to_owned(),
        2 => "é".repeat(300),
        _ => "A".repeat(513),
    }
}

fn order_id(prng: &mut Prng) -> i32 {
    match prng.weighted(&[10, 1]) {
        0 => prng.between(100, 105) as i32,
        _ => *prng.pick(&[0, -1]),
    }
}

fn perm(prng: &mut Prng, order_id: i32) -> i64 {
    match prng.weighted(&[10, 1, 1]) {
        0 => 900_000 + i64::from(order_id.max(0)),
        1 => 0,
        _ => i64::MAX,
    }
}

fn open_order(prng: &mut Prng) -> OrderUpdate {
    let id = order_id(prng);
    let order = Order {
        order_id: id,
        client_id: *prng.pick(&CLIENTS),
        perm_id: perm(prng, id),
        action: *prng.pick(&[Action::Buy, Action::Sell, Action::SellShort]),
        total_quantity: 10.0,
        order_type: prng
            .pick(&["LMT", "stp", " TRAIL LIMIT ", "", "T".repeat(33).as_str()])
            .to_string(),
        parent_id: *prng.pick(&[0, 100, -3]),
        order_ref: prng
            .pick(&["sunk-1b2c3d4e", "", "r".repeat(513).as_str()])
            .to_string(),
        account: account(prng),
        what_if: prng.chance(1, 10),
        oca_group: prng
            .pick(&["oca-sunk-0a1b", "", "g".repeat(513).as_str()])
            .to_string(),
        oca_type: *prng.pick(&[
            OcaType::None,
            OcaType::CancelWithBlock,
            OcaType::ReduceWithBlock,
            OcaType::ReduceWithoutBlock,
        ]),
        ..Order::default()
    };
    OrderUpdate::OpenOrder(OrderData {
        order_id: id,
        contract: contract(prng),
        order,
        order_state: OrderState::default(),
    })
}

fn status_kind(prng: &mut Prng) -> OrderStatusKind {
    prng.pick(&[
        OrderStatusKind::Submitted,
        OrderStatusKind::PreSubmitted,
        OrderStatusKind::Filled,
        OrderStatusKind::Cancelled,
        OrderStatusKind::Unknown("S".repeat(33)),
        OrderStatusKind::Unknown("Weird".to_owned()),
    ])
    .clone()
}

fn amount_value(prng: &mut Prng) -> f64 {
    *prng.pick(&[0.0, 5.0, 10.0, -1.0, 2e9, f64::MAX, f64::NAN])
}

fn order_status(prng: &mut Prng) -> OrderUpdate {
    let id = order_id(prng);
    let filled = amount_value(prng);
    OrderUpdate::OrderStatus(OrderStatus {
        order_id: id,
        status: status_kind(prng),
        filled,
        remaining: amount_value(prng),
        average_fill_price: prng.coin().then(|| amount_value(prng)),
        perm_id: perm(prng, id),
        parent_id: *prng.pick(&[0, 100]),
        last_fill_price: prng.coin().then(|| amount_value(prng)),
        client_id: *prng.pick(&CLIENTS),
        ..OrderStatus::default()
    })
}

fn time_text(prng: &mut Prng) -> String {
    let seconds = prng.between(1_700_000_000, 1_900_000_000) as i64;
    let instant = OffsetDateTime::from_unix_timestamp(seconds).expect("valid instant");
    let date = format!(
        "{:04}{:02}{:02}",
        instant.year(),
        instant.month() as u8,
        instant.day()
    );
    let clock = format!(
        "{:02}:{:02}:{:02}",
        instant.hour(),
        instant.minute(),
        instant.second()
    );
    match prng.below(4) {
        0 => format!("{date}-{clock}"),
        1 => format!("{date} {clock} UTC"),
        2 => format!("{date}  {clock}"),
        _ => prng
            .pick(&["", "yesterday", "20260230 10:00:00 UTC"])
            .to_string(),
    }
}

fn execution(prng: &mut Prng) -> OrderUpdate {
    let id = order_id(prng);
    OrderUpdate::ExecutionData(ExecutionData {
        request_id: -1,
        contract: contract(prng),
        execution: Execution {
            order_id: id,
            client_id: *prng.pick(&CLIENTS),
            execution_id: match prng.weighted(&[10, 1, 1]) {
                0 => format!("e{}.0{}", prng.below(6), prng.below(3)),
                1 => " ".to_owned(),
                _ => "x".repeat(513),
            },
            time: time_text(prng),
            account_number: account(prng),
            side: if prng.coin() {
                ExecutionSide::Bought
            } else {
                ExecutionSide::Sold
            },
            shares: *prng.pick(&[10.0, 5.0, 0.0, -2.0, 2e9]),
            price: *prng.pick(&[700.0, 0.0, 1e10]),
            perm_id: perm(prng, id),
            liquidation: *prng.pick(&[0, 0, 1]),
            cumulative_quantity: amount_value(prng),
            average_price: amount_value(prng),
            order_reference: prng
                .pick(&["sunk-1b2c3d4e", "", "r".repeat(513).as_str()])
                .to_string(),
            ..Execution::default()
        },
    })
}

fn commission(prng: &mut Prng) -> OrderUpdate {
    let exec_id = format!("e{}.0{}", prng.below(6), prng.below(3));
    OrderUpdate::CommissionReport(CommissionReport {
        execution_id: match prng.weighted(&[10, 1, 1]) {
            0 => exec_id,
            1 => format!("  {exec_id} "),
            _ => "   ".to_owned(),
        },
        commission: *prng.pick(&[1.0, 2.5, 1e16]),
        currency: prng.pick(&["USD", "", "C".repeat(17).as_str()]).to_string(),
        realized_pnl: *prng.pick(&[None, Some(12.5), Some(1e300), Some(-3.0)]),
        ..CommissionReport::default()
    })
}

fn random_update(prng: &mut Prng) -> OrderUpdate {
    match prng.weighted(&[4, 5, 4, 2]) {
        0 => open_order(prng),
        1 => order_status(prng),
        2 => execution(prng),
        _ => commission(prng),
    }
}

fn normalizer_matches_reference_model(prng: &mut Prng) {
    let zone = if prng.coin() {
        timezones::get_by_name("America/New_York")
    } else {
        None
    };
    let mut normalizer = OrderEventNormalizer::new(zone);
    let mut model = Model::new(zone);
    for _ in 0..prng.between(1, 80) {
        let update = random_update(prng);
        let expected = model.observe(&update);
        let actual = normalizer.observe(update.clone());
        assert_eq!(actual, expected, "{update:?}");
        for event in &actual {
            check_bounds(event);
        }
        if let OrderUpdate::OpenOrder(order) = &update {
            let again = normalizer.observe_order_details(order);
            assert_eq!(again, model.observe_details(order), "repeated details");
        }
    }
    for account in ACCOUNTS {
        assert_eq!(normalizer.replay(account), model.replay(account));
    }
}

fn normalizer_caches_stay_bounded(prng: &mut Prng) {
    let mut normalizer = OrderEventNormalizer::new(None);
    let mut model = Model::new(None);
    let orders = prng.between(1_025, 1_100) as i32;
    for id in 1..=orders {
        let mut contract = Contract::stock("SPY").build();
        contract.contract_id = 756_733;
        let update = OrderUpdate::OpenOrder(OrderData {
            order_id: id,
            contract,
            order: Order {
                order_id: id,
                client_id: CLIENTS[0],
                perm_id: 900_000 + i64::from(id),
                order_type: "LMT".to_owned(),
                account: ACCOUNTS[0].to_owned(),
                ..Order::default()
            },
            order_state: OrderState::default(),
        });
        assert_eq!(normalizer.observe(update.clone()), model.observe(&update));
        let status = OrderUpdate::OrderStatus(OrderStatus {
            order_id: id,
            client_id: CLIENTS[0],
            status: OrderStatusKind::Submitted,
            remaining: 10.0,
            ..OrderStatus::default()
        });
        assert_eq!(normalizer.observe(status.clone()), model.observe(&status));
    }
    let replay = normalizer.replay(ACCOUNTS[0]);
    assert_eq!(replay.len(), 1_024, "only the newest orders are remembered");
    assert_eq!(replay, model.replay(ACCOUNTS[0]));
    let oldest = OrderUpdate::OrderStatus(OrderStatus {
        order_id: 1,
        client_id: CLIENTS[0],
        status: OrderStatusKind::Filled,
        filled: 10.0,
        ..OrderStatus::default()
    });
    assert!(
        normalizer.observe(oldest).is_empty(),
        "a forgotten order has no details"
    );
}

const ZONES: &[&str] = &[
    "US/Eastern",
    "America/New_York",
    "Europe/London",
    "Asia/Shanghai",
    "Asia/Tokyo",
    "Australia/Sydney",
    "China Standard Time",
    "Central European Summer Time",
    "GMT Standard Time",
    "中国标准时间",
    "\u{FFFD}\u{FFFD}",
];

fn alias(name: &str) -> &str {
    match name {
        "China Standard Time" | "中国标准时间" | "\u{FFFD}\u{FFFD}" => "Asia/Shanghai",
        "Central European Summer Time" => "Europe/Warsaw",
        "GMT Standard Time" => "Europe/London",
        other => other,
    }
}

fn execution_times_round_trip_every_format(prng: &mut Prng) {
    let seconds = prng.between(1_000_000_000, 2_000_000_000) as i64;
    let instant = OffsetDateTime::from_unix_timestamp(seconds).expect("valid instant");
    let zone_name = *prng.pick(ZONES);
    let zone = timezones::get_by_name(alias(zone_name)).expect("known zone");
    let local = instant.to_timezone(zone);
    let date = format!(
        "{:04}{:02}{:02}",
        local.year(),
        local.month() as u8,
        local.day()
    );
    let clock = format!(
        "{:02}:{:02}:{:02}",
        local.hour(),
        local.minute(),
        local.second()
    );
    let expected = seconds * 1_000;
    let check = |text: &str, session: Option<&'static Tz>| {
        let parsed =
            parse_execution_time(text, session).unwrap_or_else(|| panic!("{text:?} parses"));
        let earlier = parsed == expected - 3_600_000 || parsed == expected - 1_800_000;
        assert!(
            parsed == expected || earlier,
            "{text:?}: {parsed} vs {expected}"
        );
        if parsed != expected {
            let other = OffsetDateTime::from_unix_timestamp(parsed / 1_000)
                .expect("instant")
                .to_timezone(zone);
            assert_eq!(
                (other.hour(), other.minute()),
                (local.hour(), local.minute()),
                "an ambiguous hour reads first"
            );
        }
    };
    check(&format!("{date} {clock} {zone_name}"), None);
    check(&format!(" {date}  {clock}  "), Some(zone));
    let utc = instant.to_offset(time::UtcOffset::UTC);
    let utc_date = format!("{:04}{:02}{:02}", utc.year(), utc.month() as u8, utc.day());
    let utc_clock = format!("{:02}:{:02}:{:02}", utc.hour(), utc.minute(), utc.second());
    for text in [
        format!("{utc_date}-{utc_clock}"),
        format!("{utc_date} {utc_clock} UTC"),
        format!("{utc_date} {utc_clock} GMT"),
        format!("{utc_date} {utc_clock} Etc/UTC"),
    ] {
        assert_eq!(parse_execution_time(&text, None), Some(expected), "{text}");
    }
    let broken = [
        format!("{date} {clock}"),
        format!("{date} {clock} Mars/Olympus"),
        format!("{date}T{clock}"),
        format!("{}{} {clock}", &date[..6], "32"),
        format!("{date} 25:00:00 UTC"),
        format!("{date} {clock}:00 UTC"),
        format!("{date} 1:2 UTC"),
        "short".to_owned(),
        String::new(),
    ];
    for text in broken {
        assert_eq!(
            parse_execution_time(&text, None),
            None,
            "{text:?} must not be guessed"
        );
    }
}

fn notice() -> Notice {
    Notice {
        request_id: None,
        code: 399,
        message: "Order Message: Warning: your order will not be placed at the exchange until 2026-10-01 09:30:00 US/Eastern".to_owned(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }
}

enum Step {
    Update(Box<OrderUpdate>),
    Notice,
    Subscribe(usize),
    Read(usize),
    Flood,
}

fn hub_delivers_replay_then_live_events_per_account(prng: &mut Prng) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime builds")
        .block_on(hub_scenario(prng));
}

struct Consumer {
    account: &'static str,
    subscription: OrderEventSubscription,
    expected: std::collections::VecDeque<Result<IbkrOrderEvent, String>>,
    lagged: bool,
}

async fn drain(consumer: &mut Consumer) {
    while let Some(want) = consumer.expected.front().cloned() {
        let got =
            tokio::time::timeout(Duration::from_millis(1), consumer.subscription.next()).await;
        let Ok(got) = got else {
            panic!("{} expected {want:?} but nothing arrived", consumer.account);
        };
        match (got, want) {
            (Some(Ok(event)), Ok(want)) => assert_eq!(event, want),
            (Some(Err(GatewayError::Unavailable(message))), Err(want)) => assert_eq!(message, want),
            (other, want) => panic!("{} got {other:?}, wanted {want:?}", consumer.account),
        }
        consumer.expected.pop_front();
    }
}

async fn hub_scenario(prng: &mut Prng) {
    let state = Arc::new(Mutex::new(HubState::new(None)));
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<
        Option<Result<SubscriptionItem<OrderUpdate>, ibapi::Error>>,
    >();
    let stream = futures::stream::unfold(receiver, |mut receiver| async move {
        match receiver.recv().await {
            Some(Some(item)) => Some((item, receiver)),
            _ => None,
        }
    });
    let pump = tokio::spawn(pump_order_updates(Box::pin(stream), Arc::clone(&state)));
    let mut model = Model::new(None);
    let mut consumers: Vec<Consumer> = Vec::new();
    let mut flooded = false;
    let steps = prng.between(4, 40);
    let mut script = Vec::new();
    for _ in 0..steps {
        script.push(
            match prng.weighted(&[8, 1, 2, 3, if flooded { 0 } else { 1 }]) {
                0 => Step::Update(Box::new(random_update(prng))),
                1 => Step::Notice,
                2 => Step::Subscribe(prng.index(2)),
                3 => Step::Read(prng.below(4) as usize),
                _ => {
                    flooded = true;
                    Step::Flood
                }
            },
        );
    }
    for step in script {
        match step {
            Step::Update(update) => {
                let update = *update;
                let events = model.observe(&update);
                sender
                    .send(Some(Ok(SubscriptionItem::Data(update))))
                    .expect("pump alive");
                tokio::time::sleep(Duration::from_millis(1)).await;
                for consumer in &mut consumers {
                    for event in &events {
                        if event.account_ref() == consumer.account && !consumer.lagged {
                            consumer.expected.push_back(Ok(event.clone()));
                        }
                    }
                }
            }
            Step::Notice => {
                sender
                    .send(Some(Ok(SubscriptionItem::Notice(notice()))))
                    .expect("pump alive");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Step::Subscribe(index) => {
                let account = ACCOUNTS[index];
                let subscription = lock_state(&state).subscribe(account.to_owned());
                assert_eq!(subscription.account_ref(), account);
                consumers.push(Consumer {
                    account,
                    subscription,
                    expected: model.replay(account).into_iter().map(Ok).collect(),
                    lagged: false,
                });
            }
            Step::Read(index) => {
                if let Some(consumer) = consumers.get_mut(index).filter(|consumer| !consumer.lagged)
                {
                    drain(consumer).await;
                }
            }
            Step::Flood => {
                let mut contract = Contract::stock("SPY").build();
                contract.contract_id = 756_733;
                for index in 0..1_100 {
                    let update = OrderUpdate::ExecutionData(ExecutionData {
                        request_id: -1,
                        contract: contract.clone(),
                        execution: Execution {
                            execution_id: format!("flood-{index}"),
                            account_number: ACCOUNTS[1].to_owned(),
                            shares: 1.0,
                            price: 1.0,
                            time: "20260930-18:30:01".to_owned(),
                            ..Execution::default()
                        },
                    });
                    model.observe(&update);
                    sender
                        .send(Some(Ok(SubscriptionItem::Data(update))))
                        .expect("pump alive");
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                for consumer in &mut consumers {
                    consumer.lagged = true;
                }
            }
        }
    }
    let lagged: Vec<usize> = consumers
        .iter()
        .enumerate()
        .filter(|(_, consumer)| consumer.lagged)
        .map(|(index, _)| index)
        .collect();
    if let Some(index) = lagged.first().copied() {
        let consumer = &mut consumers[index];
        let mut saw_lag = false;
        for _ in 0..3_000 {
            match consumer.subscription.next().await {
                Some(Err(GatewayError::Unavailable(message))) => {
                    assert!(message.contains("behind; resubscribing"), "{message}");
                    saw_lag = true;
                    break;
                }
                Some(Ok(_)) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(
            saw_lag,
            "a consumer a full channel behind is told to resubscribe"
        );
        consumers.remove(index);
    }
    consumers.retain(|consumer| !consumer.lagged);
    let failure = prng.coin();
    let ended = if failure {
        sender
            .send(Some(Err(ibapi::Error::Simple("socket closed".to_owned()))))
            .expect("pump alive");
        format!(
            "IBKR order updates failed: {}",
            ibapi::Error::Simple("socket closed".to_owned())
        )
    } else {
        sender.send(None).expect("pump alive");
        "IBKR order updates ended; reconnecting".to_owned()
    };
    pump.await.expect("pump finishes");
    for consumer in &mut consumers {
        consumer.expected.push_back(Err(ended.clone()));
        drain(consumer).await;
    }
    let account = *prng.pick(&ACCOUNTS);
    let mut late = Consumer {
        account,
        subscription: lock_state(&state).subscribe(account.to_owned()),
        expected: model.replay(account).into_iter().map(Ok).collect(),
        lagged: false,
    };
    late.expected.push_back(Err(ended));
    drain(&mut late).await;

    let primed = Arc::new(Mutex::new(HubState::new(None)));
    let mut prime_model = Model::new(None);
    let mut orders = Vec::new();
    let mut executions = Vec::new();
    for _ in 0..prng.between(0, 12) {
        match random_update(prng) {
            OrderUpdate::OpenOrder(order) => {
                prime_model.observe_details(&order);
                orders.push(Ok(SubscriptionItem::Data(Orders::OrderData(order))));
            }
            OrderUpdate::ExecutionData(data) => {
                prime_model.observe(&OrderUpdate::ExecutionData(data.clone()));
                executions.push(Ok(SubscriptionItem::Data(Executions::ExecutionData(data))));
            }
            OrderUpdate::CommissionReport(report) => {
                prime_model.observe(&OrderUpdate::CommissionReport(report.clone()));
                executions.push(Ok(SubscriptionItem::Data(Executions::CommissionReport(
                    report,
                ))));
            }
            _ => executions.push(Ok(SubscriptionItem::Notice(notice()))),
        }
    }
    let orders_failed = prng.chance(1, 4);
    if orders_failed {
        orders.push(Err(ibapi::Error::Simple("read failed".to_owned())));
    }
    let order_result = prime_orders(futures::stream::iter(orders), &primed).await;
    assert_eq!(order_result.is_err(), orders_failed);
    prime_executions(futures::stream::iter(executions), &primed)
        .await
        .expect("execution read");
    for account in ACCOUNTS {
        assert_eq!(
            lock_state(&primed).normalizer.replay(account),
            prime_model.replay(account)
        );
    }
    let slow = bounded_prime("open orders", std::future::pending()).await;
    assert_eq!(slow, Err("IBKR open orders priming timed out".to_owned()));
    let failed = bounded_prime("executions", async {
        Err(ibapi::Error::Simple("x".to_owned()))
    })
    .await;
    assert!(
        failed
            .expect_err("fails")
            .starts_with("IBKR executions priming failed")
    );
    for (error, retry) in [
        (GatewayError::Input("ambiguous account".to_owned()), false),
        (GatewayError::Configuration("bad".to_owned()), false),
        (GatewayError::Contract("bad".to_owned()), false),
        (GatewayError::Unavailable("down".to_owned()), true),
        (GatewayError::Provider("refused".to_owned()), true),
    ] {
        assert_eq!(should_retry_order_events(&error), retry);
    }
}
