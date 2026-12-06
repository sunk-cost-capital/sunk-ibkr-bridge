//! Simulations of IBKR bracket orders: layout and the outcome tracker.
//!
//! Each scenario builds a random valid bracket (market or limit parent, one or two
//! children, long or short, extended hours or not) and checks its TWS layout: children
//! take the next ids, the opposite action and the parent's exact quantity, share one
//! reduce-with-block OCA group, are GTC and inherit outside-RTH, and only the last order
//! transmits.
//!
//! It then decides a ground truth for each leg (working, filled, rejected, cancelled by
//! IBKR, or still pending) and generates what each leg's stream says about it: statuses
//! for other orders, a pending status first, a stale working status before a
//! cancellation, the truthful status or open-order report or execution (or none), 399
//! holds that end the stream or leave it open, 202 cancellations, 201 rejections of
//! rejected legs, unknown notices and failed streams. The streams are interleaved at
//! random through the real tracker, then a provider snapshot (which may omit legs) is
//! applied when the tracker asks for one. Whatever it answers must be sound against the
//! truth: a working or filled parent is never reported rejected and vice versa, a
//! protecting child works, a rejected child does not. A bracket whose every leg reports
//! its definitive status without noise is answered completely; an inactive status without
//! its 201 rejection, or an `openOrder` that only says a leg is ending, is not definitive.

use super::{Shape, valid_request};
use crate::contract::{OrderType, PriceIncrementRule, ProtectionStatus};
use crate::gateway::order_messages::ProviderOrders;
use crate::gateway::*;
use crate::sim_harness::{Prng, Simulation};
use ibapi::orders::{
    Action, ExecutionData, OcaType, Order, OrderData, OrderState, OrderStatus, OrderStatusKind,
    PlaceOrder, TimeInForce,
};
use ibapi::prelude::SubscriptionItem;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[Simulation::new(
    "gateway::brackets::tracker_is_sound_against_the_truth",
    tracker_is_sound_against_the_truth,
)
.seeds(4096)];

const ACCOUNT: &str = "U1234567";

/// What IBKR actually did with one leg.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Truth {
    Working,
    Filled,
    Rejected,
    /// IBKR cancelled it after it was working (202).
    Cancelled,
    Pending,
}

impl Truth {
    fn status(self) -> OrderStatusKind {
        match self {
            Truth::Working => OrderStatusKind::PreSubmitted,
            Truth::Filled => OrderStatusKind::Filled,
            Truth::Rejected => OrderStatusKind::Inactive,
            Truth::Cancelled => OrderStatusKind::Cancelled,
            Truth::Pending => OrderStatusKind::PendingSubmit,
        }
    }
}

fn notice(code: i32, message: &str) -> ibapi::Notice {
    ibapi::Notice {
        request_id: None,
        code,
        message: message.to_string(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }
}

type Item = Result<SubscriptionItem<PlaceOrder>, ibapi::Error>;

fn status_item(order_id: i32, status: OrderStatusKind, quantity: f64) -> Item {
    let filled = if status == OrderStatusKind::Filled {
        quantity
    } else {
        0.0
    };
    Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
        OrderStatus {
            order_id,
            status,
            filled,
            remaining: quantity - filled,
            ..Default::default()
        },
    )))
}

/// One leg's stream, whether it said everything without noise, and whether it
/// reported the leg accepted or working before IBKR cancelled or deactivated it.
fn leg_stream(
    prng: &mut Prng,
    order_id: i32,
    truth: Truth,
    quantity: f64,
) -> (Vec<Item>, bool, bool, bool) {
    let mut items = Vec::new();
    let mut clean = true;
    let mut worked_first = false;
    let mut accepted_first = false;
    if prng.chance(1, 5) {
        items.push(status_item(
            order_id + 50,
            OrderStatusKind::Cancelled,
            quantity,
        ));
    }
    if prng.chance(1, 5) {
        // IBKR's acceptance of a parent, though the order may still fail.
        items.push(status_item(
            order_id,
            OrderStatusKind::PendingSubmit,
            quantity,
        ));
        accepted_first = true;
    }
    if prng.chance(1, 6) {
        items.push(Ok(SubscriptionItem::Notice(notice(
            10_999,
            "An unclassified notice",
        ))));
        clean = false;
    }
    let hold = "Order Message:\nBUY 1 SPY\nWarning: your order will not be placed at the exchange until the open";
    match truth {
        Truth::Cancelled => {
            if prng.coin() {
                items.push(status_item(
                    order_id,
                    OrderStatusKind::PreSubmitted,
                    quantity,
                ));
                worked_first = true;
            }
            items.push(Ok(SubscriptionItem::Notice(notice(
                202,
                "Order Canceled - reason:",
            ))));
            if prng.coin() {
                // A stale working report after the cancellation.
                items.push(status_item(order_id, OrderStatusKind::Submitted, quantity));
            }
            if prng.coin() {
                items.push(status_item(order_id, OrderStatusKind::Cancelled, quantity));
            }
            clean = false;
        }
        Truth::Rejected if prng.coin() => {
            items.push(Err(ibapi::Error::Notice(notice(
                201,
                "Order rejected - reason: margin",
            ))));
            return (items, clean, false, accepted_first);
        }
        _ => {}
    }
    match prng.below(8) {
        0 => {
            items.push(Ok(SubscriptionItem::Notice(notice(399, hold))));
            clean = false;
        }
        1 => {
            items.push(Err(ibapi::Error::Notice(notice(399, hold))));
            return (items, false, worked_first, accepted_first);
        }
        2 if truth != Truth::Cancelled => {
            // Says nothing definitive.
            return (items, false, false, accepted_first);
        }
        _ => {}
    }
    if truth == Truth::Rejected {
        // Without its 201, an inactive order is not provably rejected: TWS can transmit
        // it again once corrected, so a parent is indeterminate and a child unknown.
        clean = false;
    }
    if truth != Truth::Cancelled {
        match prng.below(4) {
            0 if truth != Truth::Pending => {
                // An `openOrder` with a final status says the order is ending, not how.
                clean &= !truth.status().is_terminal() || truth == Truth::Filled;
                items.push(Ok(SubscriptionItem::Data(PlaceOrder::OpenOrder(
                    OrderData {
                        order_id,
                        order: Order {
                            total_quantity: quantity,
                            ..Default::default()
                        },
                        order_state: OrderState {
                            status: truth.status(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                ))));
                if truth == Truth::Filled {
                    // An open-order report alone does not prove a full fill.
                    items.push(status_item(order_id, truth.status(), quantity));
                }
            }
            1 if truth == Truth::Filled => {
                items.push(Ok(SubscriptionItem::Data(PlaceOrder::ExecutionData(
                    ExecutionData {
                        execution: ibapi::orders::Execution {
                            order_id,
                            shares: quantity,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                ))));
                items.push(status_item(order_id, truth.status(), quantity));
            }
            _ => items.push(status_item(order_id, truth.status(), quantity)),
        }
    }
    if prng.chance(1, 8) {
        items.push(Err(ibapi::Error::ConnectionReset));
        clean = false;
    } else if prng.chance(1, 8) {
        items.push(Err(ibapi::Error::Notice(notice(10_999, "Ended oddly"))));
        clean = false;
    }
    (
        items,
        clean && truth != Truth::Pending,
        worked_first,
        accepted_first,
    )
}

fn tracker_is_sound_against_the_truth(prng: &mut Prng) {
    let order_type = *prng.pick(&[OrderType::Market, OrderType::Limit]);
    let mut request = valid_request(
        prng,
        Shape {
            order_type,
            kind: crate::contract::InstrumentKind::Stock,
            reduce_only: false,
            protected: true,
        },
        "756733",
        ACCOUNT,
        650.0,
        0.01,
    );
    request.algo = None;
    let rules = vec![PriceIncrementRule {
        lower_edge: 0.0,
        increment: 0.01,
    }];
    let legs = align_protection(&request, request.protection.as_ref().unwrap(), &rules)
        .expect("valid protection aligns");
    let parent_id = 100;
    let plan = build_bracket(&request, ACCOUNT, parent_id, &legs);
    // Layout.
    let parent = &plan.orders[0];
    assert_eq!(parent.order_id, parent_id);
    assert!(!parent.order.transmit || plan.orders.len() == 1);
    assert_eq!(plan.orders.len(), legs.len() + 1);
    for (index, child) in plan.orders.iter().enumerate().skip(1) {
        assert_eq!(child.order_id, parent_id + index as i32);
        assert_eq!(child.order.parent_id, parent_id);
        assert_eq!(child.order.total_quantity, parent.order.total_quantity);
        assert_eq!(child.order.action, parent.order.action.reverse());
        assert_eq!(
            child.order.oca_group,
            format!("oca-{}", request.customer_order_id)
        );
        assert_eq!(child.order.oca_type, OcaType::ReduceWithBlock);
        assert_eq!(child.order.tif, TimeInForce::GoodTillCanceled);
        assert_eq!(child.order.outside_rth, request.outside_rth);
        assert_eq!(child.order.transmit, index + 1 == plan.orders.len());
        assert_eq!(child.order.order_ref, legs[index - 1].customer_order_id);
        let leg = &legs[index - 1];
        match child.order.order_type.as_str() {
            "LMT" => assert_eq!(child.order.limit_price, Some(leg.price)),
            "STP" => assert_eq!(child.order.aux_price, Some(leg.price)),
            other => panic!("unexpected child type {other}"),
        }
    }
    assert_eq!(
        parent.order.action,
        if request.side == "buy" {
            Action::Buy
        } else {
            Action::Sell
        }
    );

    // Ground truth.
    let quantity = parent.order.total_quantity;
    let parent_truth = *prng.pick(&[
        Truth::Working,
        Truth::Working,
        Truth::Filled,
        Truth::Filled,
        Truth::Rejected,
        Truth::Cancelled,
        Truth::Pending,
    ]);
    let child_truths: Vec<Truth> = legs
        .iter()
        .map(|_| match parent_truth {
            Truth::Rejected | Truth::Cancelled => Truth::Cancelled,
            _ => *prng.pick(&[
                Truth::Working,
                Truth::Working,
                Truth::Working,
                Truth::Rejected,
                Truth::Cancelled,
                Truth::Pending,
            ]),
        })
        .collect();
    let truths: Vec<Truth> = std::iter::once(parent_truth)
        .chain(child_truths.iter().copied())
        .collect();
    let mut streams: Vec<std::collections::VecDeque<Item>> = Vec::new();
    let mut clean = true;
    let mut worked_first = Vec::new();
    let mut parent_accepted_first = false;
    for (leg, truth) in truths.iter().enumerate() {
        let (items, leg_clean, worked, accepted) =
            leg_stream(prng, parent_id + leg as i32, *truth, quantity);
        clean &= leg_clean;
        worked_first.push(worked);
        parent_accepted_first |= leg == 0 && accepted;
        streams.push(items.into());
    }
    // A snapshot that lists some legs as they truly are.
    let mut snapshot = ProviderOrders::default();
    let references: Vec<String> = std::iter::once(request.customer_order_id.clone())
        .chain(legs.iter().map(|leg| leg.customer_order_id.clone()))
        .collect();
    for (leg, truth) in truths.iter().enumerate() {
        if prng.chance(1, 5) {
            continue;
        }
        let order = OrderData {
            order_id: parent_id + leg as i32,
            order: Order {
                order_ref: references[leg].clone(),
                account: ACCOUNT.to_string(),
                total_quantity: quantity,
                filled_quantity: if *truth == Truth::Filled {
                    quantity
                } else {
                    0.0
                },
                ..Default::default()
            },
            order_state: OrderState {
                status: truth.status(),
                completed_status: if matches!(truth, Truth::Rejected | Truth::Cancelled) {
                    "Cancelled by the exchange".to_string()
                } else {
                    String::new()
                },
                ..Default::default()
            },
            ..Default::default()
        };
        if truth.status().is_terminal() {
            snapshot.completed.push(order);
        } else {
            snapshot.open.push(order);
        }
    }

    // Interleave the streams through the tracker as `submit_bracket` does.
    let mut tracker = BracketTracker::new(ACCOUNT, &plan);
    let mut outcome = None;
    loop {
        let live: Vec<usize> = (0..streams.len())
            .filter(|leg| !streams[*leg].is_empty())
            .collect();
        if live.is_empty() {
            break;
        }
        let leg = *prng.pick(&live);
        let item = streams[leg].pop_front().unwrap();
        if let Some(done) = tracker.apply(leg, bracket_event(item)) {
            outcome = Some(done);
            break;
        }
        if tracker.streams_exhausted() {
            break;
        }
    }
    let response = match outcome {
        Some(response) => response,
        None if tracker.needs_follow_up() => tracker
            .apply_provider_orders(&snapshot)
            .unwrap_or_else(|| tracker.finish()),
        None => tracker.finish(),
    };

    // Soundness against the truth.
    // A leg IBKR cancelled after reporting it working may still be answered as working.
    let parent_working = matches!(parent_truth, Truth::Working | Truth::Pending)
        || worked_first[0]
        || parent_accepted_first;
    match response.status.as_str() {
        "filled" => assert_eq!(parent_truth, Truth::Filled, "{response:?}"),
        "resting" => assert!(parent_working, "{parent_truth:?}: {response:?}"),
        "accepted" => assert!(
            parent_working || parent_truth == Truth::Filled,
            "{parent_truth:?}: {response:?}"
        ),
        "rejected" => assert!(
            matches!(parent_truth, Truth::Rejected | Truth::Cancelled),
            "{parent_truth:?}: {response:?}"
        ),
        "indeterminate" => {
            assert!(!clean, "a clean bracket is answered: {response:?}");
            assert!(response.protection.is_none());
        }
        other => panic!("unexpected status {other}"),
    }
    if let Some(protection) = &response.protection {
        assert!(response.ok);
        assert_eq!(protection.legs.len(), legs.len());
        for ((leg, truth), worked) in protection
            .legs
            .iter()
            .zip(&child_truths)
            .zip(&worked_first[1..])
        {
            let working = matches!(truth, Truth::Working | Truth::Filled) || *worked;
            match leg.status {
                ProtectionStatus::Attached => {
                    assert_eq!(response.status.as_str(), "filled");
                    assert!(working, "{truth:?}: {response:?}");
                }
                ProtectionStatus::Pending => {
                    assert_ne!(response.status.as_str(), "filled");
                    assert!(working, "{truth:?}: {response:?}");
                }
                ProtectionStatus::Rejected => {
                    assert!(
                        matches!(truth, Truth::Rejected | Truth::Cancelled),
                        "{truth:?}: {response:?}"
                    );
                }
                ProtectionStatus::Unknown => {
                    assert!(!clean, "a clean child is decided: {response:?}")
                }
            }
        }
        let worst = [
            ProtectionStatus::Rejected,
            ProtectionStatus::Unknown,
            ProtectionStatus::Pending,
        ]
        .into_iter()
        .find(|status| protection.legs.iter().any(|leg| leg.status == *status))
        .unwrap_or(ProtectionStatus::Attached);
        assert_eq!(protection.status, worst);
    } else if response.ok {
        panic!("an accepted bracket reports its protection: {response:?}");
    }
    assert_eq!(
        response.customer_order_id.as_deref(),
        Some(request.customer_order_id.as_str())
    );
}
