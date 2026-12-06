//! Simulations of the IB Gateway facade, one file per area.
//!
//! `tws` is the scripted fake IB Gateway the end-to-end simulations connect to; the other
//! modules drive the facade's pure policies (account values, order validation and
//! construction, brackets, quotes, option chains) with generated inputs and models. The
//! generators every module shares live here.

pub(crate) mod accounts;
pub(crate) mod brackets;
pub(crate) mod leg_events;
pub(crate) mod market_data;
pub(crate) mod orders;
pub(crate) mod session;
pub(crate) mod streams;
pub(crate) mod tws;

use crate::contract::{
    AdaptivePriority, AlgoStrategy, InstrumentKind, OrderAlgo, OrderProtection, OrderRequest,
    OrderType, PROTOCOL_VERSION, ProtectionLegRequest,
};
use crate::sim_harness::Prng;

/// A fresh `sunk-<lowercase uuid>` order reference.
pub(crate) fn customer_order_id(prng: &mut Prng) -> String {
    let hex = prng.string_from("0123456789abcdef", 32, 32);
    format!(
        "sunk-{}-{}-4{}-{}{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[13..16],
        *prng.pick(&["8", "9", "a", "b"]),
        &hex[17..20],
        &hex[20..32]
    )
}

/// A price on a `tick` grid near `level`.
pub(crate) fn on_grid(prng: &mut Prng, level: f64, tick: f64) -> f64 {
    let steps = (level / tick).round() as i64 + prng.between_i64(-50, 50);
    ((steps.max(1) as f64) * tick * 1e8).round() / 1e8
}

/// How [`valid_request`] shapes one order.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Shape {
    pub(crate) order_type: OrderType,
    pub(crate) kind: InstrumentKind,
    pub(crate) reduce_only: bool,
    pub(crate) protected: bool,
}

impl Shape {
    /// A random shape of a valid order.
    pub(crate) fn random(prng: &mut Prng) -> Self {
        let order_type = *prng.pick(&OrderType::ALL);
        let kind = if order_type.is_auction() || prng.chance(3, 4) {
            InstrumentKind::Stock
        } else {
            InstrumentKind::Option
        };
        Self {
            order_type,
            kind,
            reduce_only: false,
            protected: false,
        }
    }
}

/// A request `validate_order_request` accepts, on the `tick` grid around `level`.
pub(crate) fn valid_request(
    prng: &mut Prng,
    shape: Shape,
    instrument: &str,
    account: &str,
    level: f64,
    tick: f64,
) -> OrderRequest {
    let order_type = shape.order_type;
    let long = prng.coin();
    let mut time_in_force = (*prng.pick(&["day", "gtc", "ioc", "fok"])).to_string();
    if order_type.is_auction() || (shape.protected && time_in_force == "ioc") {
        time_in_force = "day".to_string();
    }
    let cash = !shape.reduce_only
        && !shape.protected
        && shape.kind == InstrumentKind::Stock
        && order_type.accepts_cash_quantity()
        && prng.chance(1, 5);
    let quantity = (!cash).then(|| prng.between(1, 20) as f64);
    let mut limit_price = order_type
        .needs_limit_price()
        .then(|| on_grid(prng, level, tick));
    let stop_price = order_type
        .needs_stop_price()
        .then(|| on_grid(prng, level, tick));
    let algo = (matches!(order_type, OrderType::Market | OrderType::Limit)
        && time_in_force == "day"
        && prng.chance(1, 4))
    .then(|| OrderAlgo {
        strategy: AlgoStrategy::Adaptive,
        priority: *prng.pick(&[
            AdaptivePriority::Urgent,
            AdaptivePriority::Normal,
            AdaptivePriority::Patient,
        ]),
    });
    let protection = shape.protected.then(|| {
        let entry = limit_price.unwrap_or(level);
        let gap = (prng.between(5, 200) as f64) * tick;
        let take_profit = (!prng.chance(1, 4)).then(|| ProtectionLegRequest {
            price: if long { entry + gap } else { entry - gap },
            customer_order_id: customer_order_id(prng),
        });
        let stop_loss = (take_profit.is_none() || prng.coin()).then(|| ProtectionLegRequest {
            price: if long {
                entry - gap / 2.0
            } else {
                entry + gap / 2.0
            },
            customer_order_id: customer_order_id(prng),
        });
        OrderProtection {
            take_profit,
            stop_loss,
        }
    });
    if shape.protected
        && let Some(limit) = limit_price.as_mut()
    {
        *limit = (*limit * 1e8).round() / 1e8;
    }
    OrderRequest {
        version: PROTOCOL_VERSION,
        connection_id: prng
            .coin()
            .then(|| format!("connection-{}", prng.below(1000))),
        provider: "ibkr".to_string(),
        instrument: instrument.to_string(),
        instrument_kind: shape.kind,
        side: if long { "buy" } else { "sell" }.to_string(),
        size_usd: prng.between(50, 50_000) as f64,
        quantity,
        order_type: order_type.wire_name().to_string(),
        limit_price,
        stop_price,
        time_in_force,
        market_slippage_bps: (!order_type.fills_at_market() && prng.coin())
            .then(|| prng.below(500) as u32),
        trailing_percent: order_type
            .is_trailing()
            .then(|| prng.between(1, 99) as f64 / 10.0),
        limit_offset: (order_type == OrderType::TrailingStopLimit)
            .then(|| prng.between(1, 100) as f64 / 100.0),
        outside_rth: !order_type.is_auction() && prng.coin(),
        algo,
        reduce_only: shape.reduce_only,
        post_only: false,
        account_ref: Some(account.to_string()),
        customer_order_id: customer_order_id(prng),
        protection,
    }
}
