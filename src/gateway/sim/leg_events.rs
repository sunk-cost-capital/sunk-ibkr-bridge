//! Scenario simulations of IBKR bracket legs as monotonic state machines.
//!
//! Parent and child legs never revive once ended, never mask a fill, and answer the same
//! whatever order their status, open-order, execution and cancellation messages arrive in:
//! inactive legs stay inactive, pending cancels can still fill and are read back, reduced and
//! cash-sized orders complete only at their reported size, and a settling bracket restarts its
//! grace window on each change.

use crate::sim_harness::{Prng, Simulation};

use super::super::*;

fn order_request() -> OrderRequest {
    OrderRequest {
        version: PROTOCOL_VERSION,
        connection_id: Some("connection-1".to_string()),
        provider: "ibkr".to_string(),
        instrument: "756733".to_string(),
        instrument_kind: InstrumentKind::Stock,
        side: "buy".to_string(),
        size_usd: 1_000.0,
        quantity: Some(1.0),
        order_type: "limit".to_string(),
        limit_price: Some(650.25),
        stop_price: None,
        time_in_force: "ioc".to_string(),
        market_slippage_bps: Some(25),
        trailing_percent: None,
        limit_offset: None,
        outside_rth: false,
        algo: None,
        reduce_only: false,
        post_only: false,
        account_ref: Some("U1234567".to_string()),
        customer_order_id: CUSTOMER_ORDER_ID.to_string(),
        protection: None,
    }
}

const CUSTOMER_ORDER_ID: &str = "sunk-0f8b6f1e-4c1d-4a53-9a3e-2d7f5c9b8e21";

const TAKE_PROFIT_ORDER_ID: &str = "sunk-1b2c3d4e-5f60-4a71-8b92-a3b4c5d6e7f8";

const STOP_LOSS_ORDER_ID: &str = "sunk-2c3d4e5f-6071-4b82-9ca3-b4c5d6e7f809";

fn bracket_request() -> OrderRequest {
    OrderRequest {
        quantity: Some(10.0),
        limit_price: Some(650.25),
        time_in_force: "gtc".to_string(),
        protection: Some(OrderProtection {
            take_profit: Some(ProtectionLegRequest {
                price: 700.0,
                customer_order_id: TAKE_PROFIT_ORDER_ID.to_string(),
            }),
            stop_loss: Some(ProtectionLegRequest {
                price: 620.0,
                customer_order_id: STOP_LOSS_ORDER_ID.to_string(),
            }),
        }),
        ..order_request()
    }
}

fn penny_rules() -> Vec<PriceIncrementRule> {
    vec![PriceIncrementRule {
        lower_edge: 0.0,
        increment: 0.01,
    }]
}

fn aligned_bracket(request: &OrderRequest) -> Vec<AlignedProtectionLeg> {
    align_protection(
        request,
        request.protection.as_ref().expect("protection"),
        &penny_rules(),
    )
    .expect("aligned protection")
}

fn child_status(order_id: i32, status: OrderStatusKind) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::OrderStatus(
        ibapi::orders::OrderStatus {
            order_id,
            status,
            ..Default::default()
        },
    )))
}

fn parent_filled() -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::OrderStatus(
        ibapi::orders::OrderStatus {
            order_id: 100,
            status: OrderStatusKind::Filled,
            filled: 10.0,
            remaining: 0.0,
            ..Default::default()
        },
    )))
}

fn tracker() -> BracketTracker {
    let request = bracket_request();
    let plan = build_bracket(&request, "U1234567", 100, &aligned_bracket(&request));
    BracketTracker::new("U1234567", &plan)
}

/// A bracket whose parent is sent as `order_type` with `tif`.
fn tracker_with(order_type: &str, tif: TimeInForce) -> BracketTracker {
    let request = bracket_request();
    let mut plan = build_bracket(&request, "U1234567", 100, &aligned_bracket(&request));
    plan.orders[0].order.order_type = order_type.to_string();
    plan.orders[0].order.tif = tif;
    BracketTracker::new("U1234567", &plan)
}

/// The tracker for simulation seed `seed`: odd seeds send a market or
/// FOK parent, which IBKR can fill or cancel as soon as it arrives.
fn simulated_tracker(seed: u64) -> BracketTracker {
    match seed % 4 {
        1 => tracker_with("MKT", TimeInForce::Day),
        3 => tracker_with("LMT", TimeInForce::FillOrKill),
        _ => tracker(),
    }
}

fn stop_size(remaining: f64) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::OrderStatus(
        ibapi::orders::OrderStatus {
            order_id: 102,
            status: OrderStatusKind::PreSubmitted,
            filled: 0.0,
            remaining,
            ..Default::default()
        },
    )))
}

fn stop_executed(cumulative_quantity: f64) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::ExecutionData(
        ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id: 102,
                shares: cumulative_quantity,
                cumulative_quantity,
                ..Default::default()
            },
            ..Default::default()
        },
    )))
}

fn reduced_stop_tracker() -> BracketTracker {
    let mut tracker = tracker();
    tracker.apply(0, parent_filled());
    tracker.apply(1, status_with_fill(101, OrderStatusKind::Submitted, 4.0));
    tracker.apply(1, execution(101));
    tracker.apply(2, child_status(102, OrderStatusKind::PreSubmitted));
    tracker
}

/// IBKR's 399 text for a bracket parent sent outside regular hours.
const BRACKET_HELD_UNTIL_OPEN: &str = "Order Message:\nBUY 10 SPY SMART\nWarning: Your order will not be placed at the exchange until 2026-10-01 09:30:00 US/Eastern.";

fn stream_error(code: i32, message: &str) -> Result<SubscriptionItem<PlaceOrder>, ibapi::Error> {
    Err(ibapi::Error::Notice(ibapi::Notice {
        request_id: None,
        code,
        message: message.to_string(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }))
}

fn listed_order(order_ref: &str, status: OrderStatusKind, completed: &str) -> OrderData {
    let mut order = OrderData::default();
    order.order.order_ref = order_ref.to_string();
    order.order.account = "U1234567".to_string();
    order.order.total_quantity = 10.0;
    order.order_state.status = status;
    order.order_state.completed_status = completed.to_string();
    order
}

fn status_with_fill(order_id: i32, status: OrderStatusKind, filled: f64) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::OrderStatus(
        ibapi::orders::OrderStatus {
            order_id,
            status,
            filled,
            remaining: 10.0 - filled,
            ..Default::default()
        },
    )))
}

fn open_order(order_id: i32, status: OrderStatusKind, filled: f64) -> PlaceOrder {
    let mut order = OrderData {
        order_id,
        ..Default::default()
    };
    order.order.total_quantity = 10.0;
    order.order.filled_quantity = filled;
    order.order_state.status = status;
    PlaceOrder::OpenOrder(order)
}

fn execution(order_id: i32) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::ExecutionData(
        ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id,
                shares: 4.0,
                cumulative_quantity: 4.0,
                ..Default::default()
            },
            ..Default::default()
        },
    )))
}

fn full_execution(order_id: i32) -> BracketEvent {
    BracketEvent::Data(Box::new(PlaceOrder::ExecutionData(
        ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id,
                shares: 6.0,
                cumulative_quantity: 10.0,
                ..Default::default()
            },
            ..Default::default()
        },
    )))
}

fn cancelled_notice() -> Result<SubscriptionItem<PlaceOrder>, ibapi::Error> {
    Ok(SubscriptionItem::Notice(ibapi::Notice {
        request_id: None,
        code: 202,
        message: "Order Canceled - reason:".to_string(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }))
}

fn stop_loss_after(events: Vec<BracketEvent>) -> ProtectionStatus {
    let mut tracker = tracker();
    tracker.apply(0, parent_filled());
    for event in events {
        assert!(
            tracker.apply(2, event).is_none(),
            "the take profit is undecided"
        );
    }
    let response = tracker
        .apply(1, child_status(101, OrderStatusKind::Submitted))
        .unwrap_or_else(|| tracker.finish());
    response.protection.expect("protection outcome").legs[1].status
}

/// What one simulated event told IBKR's caller about a leg.
#[derive(Clone, Copy, Debug, Default)]
struct Evidence {
    full_fill: bool,
    execution: bool,
    ending: bool,
    inactive: bool,
    rejection: bool,
}

const SIMULATED_STATUSES: [OrderStatusKind; 9] = [
    OrderStatusKind::PendingSubmit,
    OrderStatusKind::PreSubmitted,
    OrderStatusKind::Submitted,
    OrderStatusKind::Filled,
    OrderStatusKind::Cancelled,
    OrderStatusKind::ApiCancelled,
    OrderStatusKind::Inactive,
    OrderStatusKind::PendingCancel,
    OrderStatusKind::ApiPending,
];

fn status_evidence(status: &OrderStatusKind, filled: f64) -> Evidence {
    Evidence {
        full_fill: *status == OrderStatusKind::Filled && filled >= 10.0,
        execution: filled > 0.0,
        ending: matches!(
            status,
            OrderStatusKind::Cancelled
                | OrderStatusKind::ApiCancelled
                | OrderStatusKind::Inactive
                | OrderStatusKind::PendingCancel
        ),
        inactive: *status == OrderStatusKind::Inactive,
        rejection: false,
    }
}

fn open_order_evidence(status: &OrderStatusKind, filled: f64) -> Evidence {
    Evidence {
        full_fill: false,
        inactive: false,
        ..status_evidence(status, filled)
    }
}

fn simulated_event(rng: &mut rand::rngs::StdRng, order_id: i32) -> (BracketEvent, Evidence) {
    use rand::Rng;
    let status = SIMULATED_STATUSES[rng.gen_range(0..SIMULATED_STATUSES.len())].clone();
    let filled = [0.0, 4.0, 10.0][rng.gen_range(0..3)];
    match rng.gen_range(0..12) {
        0..=3 => {
            let evidence = status_evidence(&status, filled);
            (status_with_fill(order_id, status, filled), evidence)
        }
        4 => {
            let filled = filled.min(4.0);
            let evidence = open_order_evidence(&status, filled);
            (
                BracketEvent::Data(Box::new(open_order(order_id, status, filled))),
                evidence,
            )
        }
        5 if rng.gen_bool(0.3) => (
            full_execution(order_id),
            Evidence {
                full_fill: true,
                execution: true,
                ..Evidence::default()
            },
        ),
        5 => (
            execution(order_id),
            Evidence {
                execution: true,
                ..Evidence::default()
            },
        ),
        6 => (
            bracket_event(stream_error(201, "Order rejected - Reason: margin")),
            Evidence {
                ending: true,
                rejection: true,
                ..Evidence::default()
            },
        ),
        7 if rng.gen_bool(0.5) => (
            bracket_event(stream_error(202, "Order cancelled - Reason: ")),
            Evidence {
                ending: true,
                ..Evidence::default()
            },
        ),
        7 => (
            bracket_event(cancelled_notice()),
            Evidence {
                ending: true,
                ..Evidence::default()
            },
        ),
        8 if rng.gen_bool(0.5) => (
            bracket_event(stream_error(399, BRACKET_HELD_UNTIL_OPEN)),
            Evidence::default(),
        ),
        8 => (
            bracket_event(Ok(SubscriptionItem::Notice(ibapi::Notice {
                request_id: None,
                code: 2109,
                message: "Order Event Warning: outside RTH ignored".to_string(),
                error_time: None,
                advanced_order_reject_json: String::new(),
            }))),
            Evidence::default(),
        ),
        9 => (
            BracketEvent::Unexpected("[2100] later".to_string()),
            Evidence::default(),
        ),
        10 => (
            bracket_event(Ok(SubscriptionItem::Notice(ibapi::Notice {
                request_id: None,
                code: 399,
                message: BRACKET_HELD_UNTIL_OPEN.to_string(),
                error_time: None,
                advanced_order_reject_json: String::new(),
            }))),
            Evidence::default(),
        ),
        _ => (
            BracketEvent::StreamFailed("[10148] unknown".to_string()),
            Evidence::default(),
        ),
    }
}

/// A random read-back of the bracket and, per leg, what it told the
/// caller. Every listed entry counts, whether or not the leg was
/// waiting for a read-back.
fn simulated_snapshot(rng: &mut rand::rngs::StdRng) -> (ProviderOrders, [Evidence; 3]) {
    use rand::Rng;
    let statuses = [
        OrderStatusKind::PendingSubmit,
        OrderStatusKind::PreSubmitted,
        OrderStatusKind::Submitted,
        OrderStatusKind::PendingCancel,
        OrderStatusKind::Cancelled,
        OrderStatusKind::Inactive,
        OrderStatusKind::Filled,
    ];
    let mut orders = ProviderOrders::default();
    let mut seen = [Evidence::default(); 3];
    let references = [CUSTOMER_ORDER_ID, TAKE_PROFIT_ORDER_ID, STOP_LOSS_ORDER_ID];
    for (leg, reference) in references.into_iter().enumerate() {
        if rng.gen_bool(0.6) {
            let status = statuses[rng.gen_range(0..statuses.len())].clone();
            let completed = status.is_terminal();
            let mut order = listed_order(reference, status.clone(), "Cancelled by System");
            order.order.filled_quantity = match status {
                OrderStatusKind::Filled => 10.0,
                _ => [0.0, 4.0][rng.gen_range(0..2)],
            };
            seen[leg] = Evidence {
                full_fill: status == OrderStatusKind::Filled,
                execution: order.order.filled_quantity > 0.0,
                ending: matches!(
                    status,
                    OrderStatusKind::PendingCancel
                        | OrderStatusKind::Cancelled
                        | OrderStatusKind::Inactive
                ),
                inactive: status == OrderStatusKind::Inactive,
                rejection: false,
            };
            if completed {
                if order.order.filled_quantity == 0.0 && rng.gen_bool(0.3) {
                    let mut earlier = listed_order(reference, OrderStatusKind::Submitted, "");
                    earlier.order.filled_quantity = 4.0;
                    orders.open.push(earlier);
                    seen[leg].execution = true;
                }
                orders.completed.push(order);
            } else {
                orders.open.push(order);
            }
        }
    }
    (orders, seen)
}

/// Check one observed bracket response against everything IBKR reported.
fn assert_bracket_invariants(seed: u64, response: &OrderResponse, seen: &[Evidence; 3]) {
    if seen[0].full_fill {
        assert_eq!(
            response.status,
            OrderOutcomeStatus::Filled,
            "seed {seed}: the parent's fill was masked: {response:?}"
        );
    }
    if seen[0].execution {
        assert!(
            response.ok
                && matches!(
                    response.status,
                    OrderOutcomeStatus::Accepted | OrderOutcomeStatus::Filled
                ),
            "seed {seed}: the parent's execution was masked: {response:?}"
        );
    }
    if seen[0].inactive && !seen[0].rejection {
        assert_ne!(
            response.status,
            OrderOutcomeStatus::Rejected,
            "seed {seed}: an inactive parent was reported rejected: {response:?}"
        );
    }
    let Some(protection) = &response.protection else {
        return;
    };
    for (leg, outcome) in protection.legs.iter().enumerate() {
        let evidence = seen[leg + 1];
        if evidence.full_fill {
            assert!(
                !matches!(
                    outcome.status,
                    ProtectionStatus::Pending | ProtectionStatus::Attached
                ),
                "seed {seed}: child {leg} executed completely but reports {:?}",
                outcome.status
            );
        }
        if evidence.ending && !evidence.full_fill {
            assert!(
                !matches!(
                    outcome.status,
                    ProtectionStatus::Pending | ProtectionStatus::Attached
                ),
                "seed {seed}: child {leg} stopped working but reports {:?}",
                outcome.status
            );
        }
    }
}

fn bracket_answer(events: Vec<(usize, BracketEvent)>) -> OrderResponse {
    let mut tracker = tracker();
    for (leg, event) in events {
        if let Some(response) = tracker.apply(leg, event) {
            return response;
        }
    }
    tracker.finish()
}

fn working_children() -> Vec<(usize, BracketEvent)> {
    vec![
        (1, child_status(101, OrderStatusKind::PreSubmitted)),
        (2, child_status(102, OrderStatusKind::PreSubmitted)),
    ]
}

fn held_stop_loss_tracker() -> BracketTracker {
    let mut tracker = tracker();
    tracker.apply(0, child_status(100, OrderStatusKind::Submitted));
    tracker.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
    tracker.apply(2, bracket_event(stream_error(399, BRACKET_HELD_UNTIL_OPEN)));
    assert!(tracker.needs_follow_up(), "the stop loss is read back");
    tracker
}

fn timed_bracket_events(
    events: Vec<(u64, usize, BracketEvent)>,
) -> impl Stream<Item = (usize, BracketEvent)> + Unpin {
    stream::iter(events)
        .then(|(after, leg, event)| async move {
            tokio::time::sleep(Duration::from_millis(after)).await;
            (leg, event)
        })
        .chain(stream::pending())
        .boxed()
}

fn provisional(state: LegState) -> bool {
    matches!(
        state,
        LegState::Executing
            | LegState::ExecutedPendingCancel
            | LegState::EndedAfterFill
            | LegState::Cancelled
            | LegState::Inactive
    )
}

fn executed_state(state: LegState) -> bool {
    matches!(
        state,
        LegState::Executing
            | LegState::ExecutedPendingCancel
            | LegState::EndedAfterFill
            | LegState::Filled
    )
}

/// One order's IBKR messages as independent, causally ordered channels:
/// `orderStatus`, `openOrder`, `execDetails`, and order errors. TWS
/// keeps each channel in order but interleaves them freely.
fn simulated_story(rng: &mut rand::rngs::StdRng, order_id: i32) -> Vec<Vec<BracketEvent>> {
    use rand::Rng;
    let mut statuses = Vec::new();
    let mut opens = Vec::new();
    let mut executions = Vec::new();
    let mut errors = Vec::new();
    let mut report = |rng: &mut rand::rngs::StdRng, status: OrderStatusKind, filled: f64| {
        if rng.gen_bool(0.5) {
            opens.push(BracketEvent::Data(Box::new(open_order(
                order_id,
                status.clone(),
                filled,
            ))));
        }
        statuses.push(status_with_fill(order_id, status, filled));
    };
    if rng.gen_bool(0.3) {
        report(rng, OrderStatusKind::PendingSubmit, 0.0);
    }
    if rng.gen_bool(0.8) {
        let working = [OrderStatusKind::PreSubmitted, OrderStatusKind::Submitted];
        let status = working[rng.gen_range(0..2)].clone();
        report(rng, status, 0.0);
    }
    let partial = rng.gen_bool(0.4);
    let filled = if partial { 4.0 } else { 0.0 };
    if partial {
        report(rng, OrderStatusKind::Submitted, 4.0);
        executions.push(execution(order_id));
    }
    match rng.gen_range(0..6) {
        0 => {}
        1 => {
            report(rng, OrderStatusKind::Filled, 10.0);
            executions.push(execution(order_id));
        }
        2 => {
            if rng.gen_bool(0.5) {
                errors.push(bracket_event(cancelled_notice()));
            }
            report(rng, OrderStatusKind::Cancelled, filled);
        }
        3 => {
            report(rng, OrderStatusKind::Inactive, filled);
            if !partial && rng.gen_bool(0.6) {
                errors.push(bracket_event(stream_error(
                    201,
                    "Order rejected - Reason: margin",
                )));
            }
        }
        4 if !partial => errors.push(bracket_event(stream_error(
            201,
            "Order rejected - Reason: margin",
        ))),
        _ => {
            errors.push(bracket_event(cancelled_notice()));
            report(rng, OrderStatusKind::PendingCancel, filled);
            if rng.gen_bool(0.5) {
                report(rng, OrderStatusKind::Cancelled, filled);
            }
        }
    }
    vec![statuses, opens, executions, errors]
}

/// Interleave channels at random, keeping each channel's own order.
fn interleave<T>(rng: &mut rand::rngs::StdRng, channels: Vec<(usize, Vec<T>)>) -> Vec<(usize, T)> {
    use rand::Rng;
    let mut channels = channels
        .into_iter()
        .map(|(leg, events)| {
            (
                leg,
                events
                    .into_iter()
                    .collect::<std::collections::VecDeque<_>>(),
            )
        })
        .filter(|(_, events)| !events.is_empty())
        .collect::<Vec<_>>();
    let mut merged = Vec::new();
    while !channels.is_empty() {
        let pick = rng.gen_range(0..channels.len());
        let (leg, events) = &mut channels[pick];
        merged.push((*leg, events.pop_front().expect("non-empty channel")));
        if events.is_empty() {
            channels.swap_remove(pick);
        }
    }
    merged
}

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new("gateway::leg_events::market_and_fok_parents_wait_past_their_acknowledgement", market_and_fok_parents_wait_past_their_acknowledgement).seeds(1),
    Simulation::new("gateway::leg_events::a_parent_ended_after_a_live_fill_but_listed_working_is_not_stopped", a_parent_ended_after_a_live_fill_but_listed_working_is_not_stopped).seeds(1),
    Simulation::new("gateway::leg_events::an_oca_reduced_stop_is_filled_by_its_reduced_size", an_oca_reduced_stop_is_filled_by_its_reduced_size).seeds(1),
    Simulation::new("gateway::leg_events::a_reduced_stop_completes_whichever_of_size_and_execution_arrives_first", a_reduced_stop_completes_whichever_of_size_and_execution_arrives_first).seeds(1),
    Simulation::new("gateway::leg_events::a_cash_sized_order_grows_and_never_completes_early", a_cash_sized_order_grows_and_never_completes_early).seeds(1),
    Simulation::new("gateway::leg_events::a_reduced_stop_read_back_filled_is_not_attached", a_reduced_stop_read_back_filled_is_not_attached).seeds(1),
    Simulation::new("gateway::leg_events::an_inactive_child_never_works_again_in_the_same_submission", an_inactive_child_never_works_again_in_the_same_submission).seeds(1),
    Simulation::new("gateway::leg_events::an_inactive_parent_is_indeterminate_not_rejected", an_inactive_parent_is_indeterminate_not_rejected).seeds(1),
    Simulation::new("gateway::leg_events::a_partially_filled_child_pending_cancel_is_not_protection", a_partially_filled_child_pending_cancel_is_not_protection).seeds(1),
    Simulation::new("gateway::leg_events::inactive_and_a_late_execution_agree_in_either_order", inactive_and_a_late_execution_agree_in_either_order).seeds(1),
    Simulation::new("gateway::leg_events::a_cancellation_notice_keeps_reading_the_parent_status", a_cancellation_notice_keeps_reading_the_parent_status).seeds(1),
    Simulation::new("gateway::leg_events::a_working_snapshot_with_fills_does_not_settle_a_cancelled_leg", a_working_snapshot_with_fills_does_not_settle_a_cancelled_leg).seeds(1),
    Simulation::new("gateway::leg_events::an_open_order_never_ends_an_order_as_rejected", an_open_order_never_ends_an_order_as_rejected).seeds(1),
    Simulation::new("gateway::leg_events::random_bracket_event_orders_never_revive_ended_legs_or_mask_fills", random_bracket_event_orders_never_revive_ended_legs_or_mask_fills).seeds(1),
    Simulation::new("gateway::leg_events::a_parent_rejection_queued_behind_its_status_is_not_lost", a_parent_rejection_queued_behind_its_status_is_not_lost).seeds(1),
    Simulation::new("gateway::leg_events::an_order_ending_without_a_cancellation_notice_is_read_back", an_order_ending_without_a_cancellation_notice_is_read_back).seeds(1),
    Simulation::new("gateway::leg_events::a_partially_filled_entry_that_was_cancelled_protects_what_filled", a_partially_filled_entry_that_was_cancelled_protects_what_filled).seeds(1),
    Simulation::new("gateway::leg_events::a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities", a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities).seeds(1),
    Simulation::new("gateway::leg_events::a_take_profit_that_executed_is_not_reported_working", a_take_profit_that_executed_is_not_reported_working).seeds(1),
    Simulation::new("gateway::leg_events::a_child_cancellation_queued_behind_its_working_status_is_not_lost", a_child_cancellation_queued_behind_its_working_status_is_not_lost).seeds(1),
    Simulation::new("gateway::leg_events::a_child_execution_and_its_status_agree_in_either_order", a_child_execution_and_its_status_agree_in_either_order).seeds(1),
    Simulation::new("gateway::leg_events::a_child_inactive_status_waits_for_its_queued_rejection", a_child_inactive_status_waits_for_its_queued_rejection).seeds(1),
    Simulation::new("gateway::leg_events::a_partially_filled_parent_with_a_pending_cancel_keeps_its_children_pending", a_partially_filled_parent_with_a_pending_cancel_keeps_its_children_pending).seeds(1),
    Simulation::new("gateway::leg_events::a_pending_cancel_is_read_back_past_a_stale_working_entry", a_pending_cancel_is_read_back_past_a_stale_working_entry).seeds(1),
    Simulation::new("gateway::leg_events::a_read_back_folds_into_legs_the_stream_already_decided", a_read_back_folds_into_legs_the_stream_already_decided).seeds(1),
    Simulation::new("gateway::leg_events::a_stop_loss_executed_in_full_by_executions_alone_is_not_attached", a_stop_loss_executed_in_full_by_executions_alone_is_not_attached).seeds(1),
    Simulation::new("gateway::leg_events::a_partially_filled_parent_with_a_live_pending_cancel_is_read_back", a_partially_filled_parent_with_a_live_pending_cancel_is_read_back).seeds(1),
    Simulation::new("gateway::leg_events::a_parent_still_listed_working_keeps_working_children_pending", a_parent_still_listed_working_keeps_working_children_pending).seeds(1),
    Simulation::new("gateway::leg_events::a_settling_bracket_restarts_its_grace_window_on_each_change", a_settling_bracket_restarts_its_grace_window_on_each_change).seeds(1),
    Simulation::new("gateway::leg_events::random_bracket_bursts_answer_the_same_whatever_arrives_after", random_bracket_bursts_answer_the_same_whatever_arrives_after).seeds(1),
];

fn run_paused<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime")
        .block_on(future)
}

fn market_and_fok_parents_wait_past_their_acknowledgement(prng: &mut Prng) {
    let _ = prng;
    for (order_type, tif) in [
        ("MKT", TimeInForce::Day),
        ("MKT", TimeInForce::GoodTillCanceled),
        ("LMT", TimeInForce::FillOrKill),
    ] {
        let mut filled = tracker_with(order_type, tif.clone());
        assert!(filled.parent_changes_on_arrival);
        assert!(
            filled
                .apply(0, child_status(100, OrderStatusKind::Submitted))
                .is_none()
        );
        assert!(
            filled
                .apply(1, child_status(101, OrderStatusKind::PreSubmitted))
                .is_none()
        );
        assert!(
            filled
                .apply(2, child_status(102, OrderStatusKind::PreSubmitted))
                .is_none(),
            "{order_type} {tif:?}: an acknowledged parent that changes on arrival is not answered"
        );
        assert!(filled.settling());
        assert!(filled.apply(0, parent_filled()).is_none());
        let response = filled.finish();
        assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
        assert_eq!(
            response.protection.expect("protection").status,
            ProtectionStatus::Attached
        );

        let mut killed = tracker_with(order_type, tif.clone());
        killed.apply(0, child_status(100, OrderStatusKind::PendingSubmit));
        killed.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
        assert!(
            killed
                .apply(2, child_status(102, OrderStatusKind::PreSubmitted))
                .is_none()
        );
        assert!(
            killed
                .apply(0, child_status(100, OrderStatusKind::Cancelled))
                .is_none()
        );
        let response = killed.finish();
        assert_eq!(
            response.status,
            OrderOutcomeStatus::Rejected,
            "{response:?}"
        );
        assert!(response.protection.is_none());
    }
    let resting = tracker_with("LMT", TimeInForce::GoodTillCanceled);
    assert!(!resting.parent_changes_on_arrival);
    assert!(!tracker_with("MKT", TimeInForce::OnOpen).parent_changes_on_arrival);
}

fn a_parent_ended_after_a_live_fill_but_listed_working_is_not_stopped(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    tracker.apply(0, execution(100));
    tracker.apply(0, bracket_event(cancelled_notice()));
    assert_eq!(tracker.legs[0].state, LegState::EndedAfterFill);
    tracker.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
    assert!(
        tracker
            .apply(2, bracket_event(stream_error(399, BRACKET_HELD_UNTIL_OPEN)))
            .is_none()
    );
    assert!(tracker.needs_follow_up());
    let mut parent = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, "");
    parent.order.filled_quantity = 4.0;
    let listed = ProviderOrders {
        open: vec![
            parent,
            listed_order(STOP_LOSS_ORDER_ID, OrderStatusKind::PreSubmitted, ""),
        ],
        completed: Vec::new(),
    };
    assert!(
        tracker.apply_provider_orders(&listed).is_none(),
        "a parent still listed working after its 202 is read again"
    );
    assert!(tracker.legs[0].awaiting_final);
    let response = tracker.finish();
    assert!(response.ok, "{response:?}");
    assert!(
        response.message.contains("may still be working at IBKR"),
        "{}",
        response.message
    );
    let protection = response.protection.expect("protection");
    assert!(
        protection
            .legs
            .iter()
            .all(|leg| leg.status != ProtectionStatus::Attached),
        "{protection:?}"
    );
}

/// A take profit filling 4 of 10 makes IBKR's OCA group reduce the stop
/// to 6, so the stop's execution of 6 completes it.
fn an_oca_reduced_stop_is_filled_by_its_reduced_size(prng: &mut Prng) {
    let _ = prng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};
    for seed in 0..500_u64 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let take_profit = vec![
            child_status(101, OrderStatusKind::PreSubmitted),
            status_with_fill(101, OrderStatusKind::Submitted, 4.0),
            execution(101),
        ];
        let stop_execution = BracketEvent::Data(Box::new(PlaceOrder::ExecutionData(
            ibapi::orders::ExecutionData {
                execution: ibapi::orders::Execution {
                    order_id: 102,
                    shares: 6.0,
                    cumulative_quantity: 6.0,
                    ..Default::default()
                },
                ..Default::default()
            },
        )));
        let mut sized = vec![stop_size(6.0), stop_execution];
        if rng.gen_bool(0.5) {
            sized.push(stop_size(10.0));
        }
        sized.shuffle(&mut rng);
        let mut stop = vec![child_status(102, OrderStatusKind::PreSubmitted)];
        stop.extend(sized);
        let parent = if rng.gen_bool(0.5) {
            vec![parent_filled()]
        } else {
            vec![
                child_status(100, OrderStatusKind::Submitted),
                parent_filled(),
            ]
        };
        let mut tracker = tracker();
        for (leg, event) in interleave(&mut rng, vec![(0, parent), (1, take_profit), (2, stop)]) {
            tracker.apply(leg, event);
        }
        assert_eq!(tracker.legs[2].fill.size(), 6.0, "seed {seed}");
        assert_eq!(tracker.legs[2].state, LegState::Filled, "seed {seed}");
        let response = tracker.finish();
        let protection = response.protection.expect("protection");
        assert_ne!(
            protection.legs[1].status,
            ProtectionStatus::Attached,
            "seed {seed}: {protection:?}"
        );
        assert!(
            protection.message.contains("IBKR executed the stop loss"),
            "seed {seed}: {}",
            protection.message
        );
    }
}

fn a_reduced_stop_completes_whichever_of_size_and_execution_arrives_first(prng: &mut Prng) {
    let _ = prng;
    let mut execution_first = reduced_stop_tracker();
    execution_first.apply(2, stop_executed(6.0));
    execution_first.apply(2, stop_size(6.0));
    assert_eq!(execution_first.legs[2].state, LegState::Filled);
    let mut stale_size = reduced_stop_tracker();
    stale_size.apply(2, stop_size(6.0));
    stale_size.apply(2, stop_size(10.0));
    stale_size.apply(2, stop_executed(6.0));
    assert_eq!(stale_size.legs[2].fill.size(), 6.0);
    assert_eq!(stale_size.legs[2].state, LegState::Filled);
}

fn a_cash_sized_order_grows_and_never_completes_early(prng: &mut Prng) {
    let _ = prng;
    let status = |remaining: f64| {
        PlaceOrder::OrderStatus(ibapi::orders::OrderStatus {
            order_id: 7,
            status: OrderStatusKind::PreSubmitted,
            filled: 0.0,
            remaining,
            ..Default::default()
        })
    };
    let executed = |cumulative_quantity: f64| {
        PlaceOrder::ExecutionData(ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id: 7,
                shares: cumulative_quantity,
                cumulative_quantity,
                ..Default::default()
            },
            ..Default::default()
        })
    };
    let mut fill = super::super::leg_state::LegFill::new(0.0);
    assert!(!fill.observe(7, &status(6.0)));
    assert!(!fill.observe(7, &status(10.0)));
    assert_eq!(fill.size(), 10.0);
    assert!(!fill.observe(7, &executed(6.0)));
    assert!(!fill.observe(7, &status(6.0)));
    assert!(fill.observe(7, &executed(10.0)));
}

fn a_reduced_stop_read_back_filled_is_not_attached(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = reduced_stop_tracker();
    let mut completed = listed_order(STOP_LOSS_ORDER_ID, OrderStatusKind::Filled, "Filled");
    completed.order.total_quantity = 6.0;
    completed.order.filled_quantity = 6.0;
    let orders = ProviderOrders {
        open: vec![listed_order(
            STOP_LOSS_ORDER_ID,
            OrderStatusKind::Submitted,
            "",
        )],
        completed: vec![completed],
    };
    let found = orders.find("U1234567", STOP_LOSS_ORDER_ID).expect("listed");
    assert_eq!(found.order.total_quantity, 6.0);
    tracker.apply_provider_orders(&orders);
    assert_eq!(tracker.legs[2].state, LegState::Filled);
    let protection = tracker.finish().protection.expect("protection");
    assert_ne!(
        protection.legs[1].status,
        ProtectionStatus::Attached,
        "{protection:?}"
    );
}

fn an_inactive_child_never_works_again_in_the_same_submission(prng: &mut Prng) {
    let _ = prng;
    let revived = stop_loss_after(vec![
        child_status(102, OrderStatusKind::Inactive),
        child_status(102, OrderStatusKind::PreSubmitted),
        child_status(102, OrderStatusKind::Submitted),
    ]);
    assert_eq!(revived, ProtectionStatus::Rejected);
}

fn an_inactive_parent_is_indeterminate_not_rejected(prng: &mut Prng) {
    let _ = prng;
    let mut inactive = tracker();
    assert!(
        inactive
            .apply(0, child_status(100, OrderStatusKind::Inactive))
            .is_none(),
        "an inactive parent waits for a queued rejection or fill"
    );
    assert!(inactive.settling());
    let response = inactive.finish();
    assert!(!response.ok);
    assert_eq!(response.status, OrderOutcomeStatus::Indeterminate);
    assert!(response.protection.is_none());
    let plain = order_event_outcome(
        100,
        "U1234567",
        CUSTOMER_ORDER_ID,
        PlaceOrder::OrderStatus(ibapi::orders::OrderStatus {
            order_id: 100,
            status: OrderStatusKind::Inactive,
            ..Default::default()
        }),
    )
    .expect("inactive outcome");
    assert_eq!(plain.status, OrderOutcomeStatus::Indeterminate);
}

fn a_partially_filled_child_pending_cancel_is_not_protection(prng: &mut Prng) {
    let _ = prng;
    assert_eq!(
        stop_loss_after(vec![status_with_fill(
            102,
            OrderStatusKind::PendingCancel,
            4.0
        )]),
        ProtectionStatus::Unknown
    );
    assert_ne!(
        stop_loss_after(vec![status_with_fill(
            102,
            OrderStatusKind::PendingCancel,
            0.0
        )]),
        ProtectionStatus::Attached
    );
}

fn inactive_and_a_late_execution_agree_in_either_order(prng: &mut Prng) {
    let _ = prng;
    let inactive_first = stop_loss_after(vec![
        child_status(102, OrderStatusKind::Inactive),
        execution(102),
    ]);
    let execution_first = stop_loss_after(vec![
        execution(102),
        child_status(102, OrderStatusKind::Inactive),
    ]);
    assert_eq!(inactive_first, execution_first);
    assert_eq!(inactive_first, ProtectionStatus::Rejected);
}

fn a_cancellation_notice_keeps_reading_the_parent_status(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    tracker.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
    tracker.apply(2, child_status(102, OrderStatusKind::PreSubmitted));
    tracker.apply(0, child_status(100, OrderStatusKind::Submitted));
    assert!(
        tracker
            .apply(0, bracket_event(cancelled_notice()))
            .is_none()
    );
    assert!(
        !tracker.streams_exhausted(),
        "a 202 notice leaves the parent stream open"
    );
    assert!(
        tracker
            .apply(0, status_with_fill(100, OrderStatusKind::Cancelled, 5.0))
            .is_none(),
        "a cancelled parent waits for queued executions"
    );
    let response = tracker.finish();
    assert!(response.ok, "{}", response.message);
    assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    assert_eq!(
        response.protection.expect("protection outcome").status,
        ProtectionStatus::Attached,
        "the cancelled rest of the entry will not fill"
    );
}

fn a_working_snapshot_with_fills_does_not_settle_a_cancelled_leg(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    tracker.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
    tracker.apply(2, child_status(102, OrderStatusKind::PreSubmitted));
    tracker.apply(0, child_status(100, OrderStatusKind::Submitted));
    tracker.apply(0, bracket_event(stream_error(202, "Order cancelled")));
    let mut working = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, "");
    working.order.filled_quantity = 5.0;
    let stale = ProviderOrders {
        open: vec![working],
        completed: Vec::new(),
    };
    assert!(
        tracker.apply_provider_orders(&stale).is_none(),
        "a working snapshot cannot settle a cancelled order"
    );
    let mut filled = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Filled, "");
    filled.order.filled_quantity = 10.0;
    let response = tracker
        .apply_provider_orders(&ProviderOrders {
            open: Vec::new(),
            completed: vec![filled],
        })
        .expect("the completed fill settles the parent");
    assert_eq!(response.status, OrderOutcomeStatus::Filled);
}

fn an_open_order_never_ends_an_order_as_rejected(prng: &mut Prng) {
    let _ = prng;
    let partial = order_event_outcome(
        100,
        "U1234567",
        CUSTOMER_ORDER_ID,
        open_order(100, OrderStatusKind::Cancelled, 4.0),
    )
    .expect("the reported fill decides");
    assert!(partial.ok);
    assert_eq!(partial.status, OrderOutcomeStatus::Accepted);
    for status in [
        OrderStatusKind::Cancelled,
        OrderStatusKind::ApiCancelled,
        OrderStatusKind::Inactive,
    ] {
        assert!(
            order_event_outcome(
                100,
                "U1234567",
                CUSTOMER_ORDER_ID,
                open_order(100, status, 0.0)
            )
            .is_none(),
            "orderStatus carries the fill quantities"
        );
    }
    let mut tracker = tracker();
    tracker.apply(1, child_status(101, OrderStatusKind::PreSubmitted));
    tracker.apply(2, child_status(102, OrderStatusKind::PreSubmitted));
    assert!(
        tracker
            .apply(
                0,
                BracketEvent::Data(Box::new(open_order(100, OrderStatusKind::Cancelled, 0.0)))
            )
            .is_none()
    );
    assert!(
        tracker
            .apply(0, status_with_fill(100, OrderStatusKind::Cancelled, 4.0))
            .is_none()
    );
    let response = tracker.finish();
    assert!(response.ok);
    assert_eq!(response.status, OrderOutcomeStatus::Accepted);
}

/// Replays random IBKR event orders across a bracket's three streams and
/// read-backs: no leg leaves a terminal state, a child IBKR ended or
/// executed completely (by status, execution or read-back of any leg) is
/// never reported working, a parent execution or fill is never masked
/// (also when one read-back lists it open with a fill and completed
/// without quantities), a parent IBKR is ending is always read back, and
/// a parent a read-back still lists working after IBKR reported it ending
/// or ended after a fill never makes its children `attached`.
fn random_bracket_event_orders_never_revive_ended_legs_or_mask_fills(prng: &mut Prng) {
    let _ = prng;
    use rand::{Rng, SeedableRng};
    for seed in 0..10_000_u64 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let mut tracker = simulated_tracker(seed);
        let mut seen = [Evidence::default(); 3];
        let mut terminal = [false; 3];
        let mut parent_listed_working_after_end = false;
        for _ in 0..rng.gen_range(1..30) {
            let returned = if rng.gen_ratio(1, 8) {
                let (orders, listed) = simulated_snapshot(&mut rng);
                let parent = tracker.legs[0].state;
                let ended = parent.is_ending()
                    || parent == LegState::EndedAfterFill
                    || parent_listed_working_after_end;
                if let Some(entry) = orders.find("U1234567", CUSTOMER_ORDER_ID) {
                    parent_listed_working_after_end =
                        ended && !entry.order_state.status.is_terminal();
                }
                for (seen, listed) in seen.iter_mut().zip(listed) {
                    seen.full_fill |= listed.full_fill;
                    seen.execution |= listed.execution || listed.full_fill;
                    seen.ending |= listed.ending;
                    seen.inactive |= listed.inactive;
                }
                tracker.apply_provider_orders(&orders)
            } else {
                let leg = rng.gen_range(0..3);
                let (event, evidence) = simulated_event(&mut rng, 100 + leg as i32);
                let returned = tracker.apply(leg, event);
                let seen = &mut seen[leg];
                seen.full_fill |= evidence.full_fill;
                seen.execution |= evidence.execution || evidence.full_fill;
                seen.ending |= evidence.ending;
                seen.inactive |= evidence.inactive;
                seen.rejection |= evidence.rejection;
                returned
            };
            for (leg, was_terminal) in terminal.iter_mut().enumerate() {
                let state = tracker.legs[leg].state;
                assert!(
                    !*was_terminal || leg_state::sim::is_terminal(state),
                    "seed {seed}: leg {leg} left a terminal state for {state:?}"
                );
                *was_terminal = leg_state::sim::is_terminal(state);
            }
            if let Some(response) = returned {
                assert_bracket_invariants(seed, &response, &seen);
                break;
            }
            if tracker.legs[0].state.is_ending() {
                assert!(
                    tracker.needs_follow_up(),
                    "seed {seed}: the parent is {:?} but is not read back",
                    tracker.legs[0].state
                );
            }
            let response = tracker.finish();
            assert_bracket_invariants(seed, &response, &seen);
            if parent_listed_working_after_end && let Some(protection) = &response.protection {
                assert!(
                    protection
                        .legs
                        .iter()
                        .all(|leg| leg.status != ProtectionStatus::Attached),
                    "seed {seed}: a parent still listed working reports {protection:?}"
                );
            }
        }
    }
}

fn a_parent_rejection_queued_behind_its_status_is_not_lost(prng: &mut Prng) {
    let _ = prng;
    let margin = "Order rejected - Reason: insufficient margin";
    for status in [OrderStatusKind::Inactive, OrderStatusKind::Cancelled] {
        let mut events = working_children();
        events.push((0, child_status(100, status.clone())));
        events.push((0, bracket_event(stream_error(201, margin))));
        let response = bracket_answer(events);
        assert_eq!(
            response.status,
            OrderOutcomeStatus::Rejected,
            "{status:?}: {response:?}"
        );
        assert!(
            response.message.contains("insufficient margin"),
            "{status:?}: {}",
            response.message
        );
    }
    let mut events = working_children();
    events.push((0, child_status(100, OrderStatusKind::Inactive)));
    events.push((0, execution(100)));
    let executed = bracket_answer(events);
    assert!(executed.ok, "{executed:?}");
    assert_eq!(executed.status, OrderOutcomeStatus::Accepted);
    let alone = bracket_answer(vec![(0, child_status(100, OrderStatusKind::Inactive))]);
    assert_eq!(alone.status, OrderOutcomeStatus::Indeterminate);
}

fn an_order_ending_without_a_cancellation_notice_is_read_back(prng: &mut Prng) {
    let _ = prng;
    let ending = [
        BracketEvent::Data(Box::new(open_order(100, OrderStatusKind::Cancelled, 0.0))),
        child_status(100, OrderStatusKind::PendingCancel),
    ];
    for event in ending {
        let mut tracker = tracker();
        for (leg, event) in working_children() {
            tracker.apply(leg, event);
        }
        assert!(tracker.apply(0, event).is_none());
        assert!(
            tracker.needs_follow_up(),
            "an ending parent without a 202 is read back"
        );
        let undecided = tracker.finish();
        assert_eq!(undecided.status, OrderOutcomeStatus::Indeterminate);
        assert!(
            undecided
                .message
                .contains("ending but did not confirm its final state"),
            "{}",
            undecided.message
        );
        let response = tracker
            .apply_provider_orders(&ProviderOrders {
                open: Vec::new(),
                completed: vec![listed_order(
                    CUSTOMER_ORDER_ID,
                    OrderStatusKind::Cancelled,
                    "Cancelled by System",
                )],
            })
            .expect("the final entry settles the parent");
        assert_eq!(response.status, OrderOutcomeStatus::Rejected);
    }
}

fn a_partially_filled_entry_that_was_cancelled_protects_what_filled(prng: &mut Prng) {
    let _ = prng;
    let mut events = vec![
        (0, status_with_fill(100, OrderStatusKind::Submitted, 4.0)),
        (0, bracket_event(cancelled_notice())),
    ];
    events.extend(working_children());
    let response = bracket_answer(events);
    assert!(response.ok, "{response:?}");
    let protection = response.protection.expect("protection outcome");
    assert_eq!(protection.status, ProtectionStatus::Attached);
    assert!(
        protection
            .legs
            .iter()
            .all(|leg| leg.status == ProtectionStatus::Attached)
    );

    let response = bracket_answer(vec![
        (0, status_with_fill(100, OrderStatusKind::Submitted, 4.0)),
        (0, bracket_event(cancelled_notice())),
        (1, child_status(101, OrderStatusKind::PreSubmitted)),
        (2, child_status(102, OrderStatusKind::PendingSubmit)),
    ]);
    let protection = response.protection.expect("protection outcome");
    assert_eq!(protection.status, ProtectionStatus::Unknown);
    assert_eq!(protection.legs[1].status, ProtectionStatus::Unknown);
}

fn a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    for (leg, event) in working_children() {
        tracker.apply(leg, event);
    }
    tracker.apply(0, child_status(100, OrderStatusKind::Submitted));
    tracker.apply(0, bracket_event(cancelled_notice()));
    let mut working = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, "");
    working.order.filled_quantity = 4.0;
    assert!(
        tracker
            .apply_provider_orders(&ProviderOrders {
                open: vec![working],
                completed: Vec::new(),
            })
            .is_none(),
        "a working entry does not settle a cancelled order"
    );
    let response = tracker
        .apply_provider_orders(&ProviderOrders {
            open: Vec::new(),
            completed: vec![listed_order(
                CUSTOMER_ORDER_ID,
                OrderStatusKind::Cancelled,
                "",
            )],
        })
        .unwrap_or_else(|| tracker.finish());
    assert!(response.ok, "{response:?}");
    assert_eq!(response.status, OrderOutcomeStatus::Accepted);
}

fn a_take_profit_that_executed_is_not_reported_working(prng: &mut Prng) {
    let _ = prng;
    for stop_loss in [OrderStatusKind::Cancelled, OrderStatusKind::PreSubmitted] {
        let response = bracket_answer(vec![
            (0, parent_filled()),
            (1, status_with_fill(101, OrderStatusKind::Filled, 10.0)),
            (2, child_status(102, stop_loss.clone())),
        ]);
        let protection = response.protection.expect("protection outcome");
        assert!(
            !matches!(
                protection.legs[0].status,
                ProtectionStatus::Attached | ProtectionStatus::Pending
            ),
            "{stop_loss:?}: {protection:?}"
        );
        assert_ne!(protection.status, ProtectionStatus::Attached);
        assert!(
            protection.message.contains("executed the take profit"),
            "{}",
            protection.message
        );
    }
}

fn a_child_cancellation_queued_behind_its_working_status_is_not_lost(prng: &mut Prng) {
    let _ = prng;
    let stop_loss_cancelled = [
        (0, parent_filled()),
        (1, child_status(101, OrderStatusKind::Submitted)),
        (2, child_status(102, OrderStatusKind::Submitted)),
        (2, child_status(102, OrderStatusKind::Cancelled)),
    ];
    let working_first = [
        (1, child_status(101, OrderStatusKind::PreSubmitted)),
        (2, child_status(102, OrderStatusKind::PreSubmitted)),
        (0, parent_filled()),
        (2, child_status(102, OrderStatusKind::Cancelled)),
    ];
    for events in [stop_loss_cancelled, working_first] {
        let response = bracket_answer(events.into_iter().collect());
        let protection = response.protection.expect("protection outcome");
        assert_eq!(
            protection.status,
            ProtectionStatus::Rejected,
            "{protection:?}"
        );
        assert_eq!(protection.legs[0].status, ProtectionStatus::Attached);
        assert_eq!(protection.legs[1].status, ProtectionStatus::Rejected);
    }
}

fn a_child_execution_and_its_status_agree_in_either_order(prng: &mut Prng) {
    let _ = prng;
    let answer = |take_profit: [BracketEvent; 2]| {
        let mut events = vec![
            (0, parent_filled()),
            (2, child_status(102, OrderStatusKind::Submitted)),
        ];
        events.extend(take_profit.into_iter().map(|event| (1, event)));
        bracket_answer(events)
            .protection
            .expect("protection outcome")
    };
    for (status, filled) in [
        (OrderStatusKind::Filled, 10.0),
        (OrderStatusKind::Cancelled, 4.0),
    ] {
        let end = || status_with_fill(101, status.clone(), filled);
        let execution_first = answer([execution(101), end()]);
        let status_first = answer([end(), execution(101)]);
        assert_eq!(execution_first.status, status_first.status, "{status:?}");
        assert_eq!(execution_first.message, status_first.message);
        assert!(
            !matches!(
                execution_first.legs[0].status,
                ProtectionStatus::Attached | ProtectionStatus::Pending
            ),
            "{status:?}: {execution_first:?}"
        );
    }
}

fn a_child_inactive_status_waits_for_its_queued_rejection(prng: &mut Prng) {
    let _ = prng;
    let response = bracket_answer(vec![
        (0, parent_filled()),
        (1, child_status(101, OrderStatusKind::Submitted)),
        (2, child_status(102, OrderStatusKind::Inactive)),
        (
            2,
            bracket_event(stream_error(
                201,
                "Order rejected - Reason: stop price invalid",
            )),
        ),
    ]);
    let protection = response.protection.expect("protection outcome");
    assert_eq!(protection.legs[1].status, ProtectionStatus::Rejected);
    assert!(
        protection.message.contains("stop price invalid"),
        "{}",
        protection.message
    );
}

fn a_partially_filled_parent_with_a_pending_cancel_keeps_its_children_pending(prng: &mut Prng) {
    let _ = prng;
    let mut events = vec![(
        0,
        status_with_fill(100, OrderStatusKind::PendingCancel, 4.0),
    )];
    events.extend(working_children());
    let response = bracket_answer(events);
    assert!(response.ok, "{response:?}");
    assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    let protection = response.protection.expect("protection outcome");
    assert_eq!(
        protection.status,
        ProtectionStatus::Pending,
        "{protection:?}"
    );

    let mut events = vec![(
        0,
        status_with_fill(100, OrderStatusKind::PendingCancel, 4.0),
    )];
    events.extend(working_children());
    events.push((0, status_with_fill(100, OrderStatusKind::Cancelled, 4.0)));
    let protection = bracket_answer(events)
        .protection
        .expect("protection outcome");
    assert_eq!(
        protection.status,
        ProtectionStatus::Attached,
        "{protection:?}"
    );
}

fn a_pending_cancel_is_read_back_past_a_stale_working_entry(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    for (leg, event) in working_children() {
        tracker.apply(leg, event);
    }
    assert!(
        tracker
            .apply(0, child_status(100, OrderStatusKind::PendingCancel))
            .is_none()
    );
    assert!(tracker.needs_follow_up());
    let mut working = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, "");
    working.order.filled_quantity = 4.0;
    let stale = ProviderOrders {
        open: vec![working],
        completed: Vec::new(),
    };
    assert!(
        tracker.apply_provider_orders(&stale).is_none(),
        "a working entry does not settle an order IBKR is cancelling"
    );
    let expired = tracker.finish();
    assert!(expired.ok, "{expired:?}");
    assert_eq!(expired.status, OrderOutcomeStatus::Accepted);
    assert!(
        expired.message.contains("may still be working at IBKR")
            && !expired.message.contains("stopped working"),
        "{}",
        expired.message
    );
    assert_eq!(
        expired.protection.expect("protection outcome").status,
        ProtectionStatus::Pending
    );
    let mut filled = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Filled, "");
    filled.order.filled_quantity = 10.0;
    let response = tracker
        .apply_provider_orders(&ProviderOrders {
            open: Vec::new(),
            completed: vec![filled],
        })
        .expect("the final entry settles the parent");
    assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
    assert_eq!(
        response.protection.expect("protection outcome").status,
        ProtectionStatus::Attached
    );
}

fn a_read_back_folds_into_legs_the_stream_already_decided(prng: &mut Prng) {
    let _ = prng;
    let mut cancelled = held_stop_loss_tracker();
    let mut take_profit = listed_order(
        TAKE_PROFIT_ORDER_ID,
        OrderStatusKind::Cancelled,
        "Cancelled by System",
    );
    take_profit.order_id = 101;
    let response = cancelled
        .apply_provider_orders(&ProviderOrders {
            open: vec![
                listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, ""),
                listed_order(STOP_LOSS_ORDER_ID, OrderStatusKind::PreSubmitted, ""),
            ],
            completed: vec![take_profit],
        })
        .expect("every leg is decided");
    let protection = response.protection.expect("protection outcome");
    assert_eq!(protection.legs[0].status, ProtectionStatus::Rejected);
    assert_eq!(protection.status, ProtectionStatus::Rejected);
    assert!(
        protection.message.contains("Cancelled by System"),
        "{}",
        protection.message
    );

    let mut filled_parent = held_stop_loss_tracker();
    let mut parent = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Filled, "");
    parent.order.filled_quantity = 10.0;
    let response = filled_parent
        .apply_provider_orders(&ProviderOrders {
            open: vec![listed_order(
                STOP_LOSS_ORDER_ID,
                OrderStatusKind::PreSubmitted,
                "",
            )],
            completed: vec![parent],
        })
        .expect("every leg is decided");
    assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
    assert_eq!(
        response.protection.expect("protection outcome").status,
        ProtectionStatus::Attached
    );
}

fn a_stop_loss_executed_in_full_by_executions_alone_is_not_attached(prng: &mut Prng) {
    let _ = prng;
    let response = bracket_answer(vec![
        (0, parent_filled()),
        (1, child_status(101, OrderStatusKind::Submitted)),
        (2, child_status(102, OrderStatusKind::Submitted)),
        (2, execution(102)),
        (2, full_execution(102)),
    ]);
    let protection = response.protection.expect("protection outcome");
    assert_ne!(protection.legs[1].status, ProtectionStatus::Attached);
    assert_ne!(protection.status, ProtectionStatus::Attached);
    assert!(
        protection.message.contains("executed the stop loss"),
        "{}",
        protection.message
    );
    let parent = bracket_answer(vec![
        (1, child_status(101, OrderStatusKind::PreSubmitted)),
        (2, child_status(102, OrderStatusKind::PreSubmitted)),
        (0, full_execution(100)),
    ]);
    assert_eq!(parent.status, OrderOutcomeStatus::Filled, "{parent:?}");
}

fn a_partially_filled_parent_with_a_live_pending_cancel_is_read_back(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    for (leg, event) in working_children() {
        tracker.apply(leg, event);
    }
    assert!(
        tracker
            .apply(
                0,
                status_with_fill(100, OrderStatusKind::PendingCancel, 4.0)
            )
            .is_none()
    );
    assert!(!tracker.settling());
    assert!(tracker.needs_follow_up(), "the parent can still fill");
    let mut cancelled = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Cancelled, "");
    cancelled.order.filled_quantity = 4.0;
    let response = tracker
        .apply_provider_orders(&ProviderOrders {
            open: Vec::new(),
            completed: vec![cancelled],
        })
        .expect("the final entry settles the parent");
    assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    assert_eq!(
        response.protection.expect("protection outcome").status,
        ProtectionStatus::Attached
    );
}

fn a_parent_still_listed_working_keeps_working_children_pending(prng: &mut Prng) {
    let _ = prng;
    let mut tracker = tracker();
    for (leg, event) in working_children() {
        tracker.apply(leg, event);
    }
    tracker.apply(0, child_status(100, OrderStatusKind::Submitted));
    tracker.apply(0, bracket_event(cancelled_notice()));
    assert!(tracker.needs_follow_up());
    let mut working = listed_order(CUSTOMER_ORDER_ID, OrderStatusKind::Submitted, "");
    working.order.filled_quantity = 4.0;
    assert!(
        tracker
            .apply_provider_orders(&ProviderOrders {
                open: vec![working],
                completed: Vec::new(),
            })
            .is_none()
    );
    assert_eq!(tracker.legs[0].state, LegState::EndedAfterFill);
    let response = tracker.finish();
    assert!(response.ok, "{response:?}");
    assert!(
        response.message.contains("may still be working at IBKR"),
        "{}",
        response.message
    );
    let protection = response.protection.expect("protection outcome");
    assert_eq!(
        protection.status,
        ProtectionStatus::Pending,
        "{protection:?}"
    );
    assert!(
        protection
            .legs
            .iter()
            .all(|leg| leg.status == ProtectionStatus::Pending)
    );
}

fn a_settling_bracket_restarts_its_grace_window_on_each_change(prng: &mut Prng) {
    let _ = prng;
    run_paused(async {
        let settle = Duration::from_millis(750);
        let mut tracker = tracker();
        let mut events = timed_bracket_events(vec![
            (0, 0, parent_filled()),
            (0, 1, child_status(101, OrderStatusKind::Submitted)),
            (0, 2, child_status(102, OrderStatusKind::Submitted)),
            (600, 2, child_status(102, OrderStatusKind::Inactive)),
            (
                600,
                2,
                bracket_event(stream_error(
                    201,
                    "Order rejected - Reason: stop price invalid",
                )),
            ),
        ]);
        let started = tokio::time::Instant::now();
        let answered =
            read_bracket_streams(&mut events, &mut tracker, Duration::from_secs(6), settle).await;
        assert!(
            answered.is_none(),
            "a settling bracket is answered by finish"
        );
        assert_eq!(started.elapsed(), Duration::from_millis(1_200) + settle);
        let protection = tracker.finish().protection.expect("protection outcome");
        assert!(
            protection.message.contains("stop price invalid"),
            "{}",
            protection.message
        );

        let mut tracker = self::tracker();
        let mut events = timed_bracket_events(vec![
            (0, 0, parent_filled()),
            (0, 1, child_status(101, OrderStatusKind::Submitted)),
            (0, 2, child_status(102, OrderStatusKind::Submitted)),
            (600, 2, child_status(102, OrderStatusKind::Inactive)),
        ]);
        let started = tokio::time::Instant::now();
        let acknowledgement = Duration::from_millis(1_000);
        let answered =
            read_bracket_streams(&mut events, &mut tracker, acknowledgement, settle).await;
        assert!(answered.is_none());
        assert_eq!(
            started.elapsed(),
            acknowledgement,
            "the grace window never outlasts the acknowledgement deadline"
        );

        let mut tracker = self::tracker();
        let mut events = timed_bracket_events(vec![
            (0, 0, child_status(100, OrderStatusKind::Submitted)),
            (0, 1, child_status(101, OrderStatusKind::PreSubmitted)),
            (0, 2, child_status(102, OrderStatusKind::PreSubmitted)),
        ]);
        let started = tokio::time::Instant::now();
        let answered =
            read_bracket_streams(&mut events, &mut tracker, Duration::from_secs(6), settle)
                .await
                .expect("a resting bracket is answered at once");
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(
            answered.protection.expect("protection outcome").status,
            ProtectionStatus::Pending
        );
    });
}

/// Replays random interleavings of a consistent IBKR story across a
/// bracket's three streams, and keeps feeding the tracker after it
/// answers. Whatever arrived after the answer must not contradict it: a
/// parent execution is never answered as not accepted, an answer on a
/// state a queued message could strengthen (inactive, cancelled,
/// executing) is never given while that message is still queued, for the
/// parent or for a child, a child working behind a parent that stopped
/// after a fill is not answered while its cancellation is still queued,
/// a market or FOK parent (seeds 1 and 3 mod 4) is not answered on its
/// acknowledgement while its fill or cancellation is still queued, a
/// child is `pending` only while its parent can still fill, and an
/// executed child is never working protection.
fn random_bracket_bursts_answer_the_same_whatever_arrives_after(prng: &mut Prng) {
    let _ = prng;
    use rand::SeedableRng;
    for seed in 0..10_000_u64 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let channels = (0..3)
            .flat_map(|leg| {
                simulated_story(&mut rng, 100 + leg as i32)
                    .into_iter()
                    .map(move |channel| (leg, channel))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let burst = interleave(&mut rng, channels);
        let mut tracker = simulated_tracker(seed);
        let immediate = tracker.parent_changes_on_arrival;
        let mut ended = [false; 3];
        let mut answer = None;
        for (leg, event) in burst {
            if ended[leg] {
                continue;
            }
            ended[leg] = matches!(event, BracketEvent::Rejected(_));
            let returned = tracker.apply(leg, event);
            if answer.is_none()
                && let Some(response) = returned
            {
                let states = [0, 1, 2].map(|leg| tracker.legs[leg].state);
                answer = Some((response, states));
            }
        }
        let (response, decided) = answer.unwrap_or_else(|| {
            (
                tracker.finish(),
                [0, 1, 2].map(|leg| tracker.legs[leg].state),
            )
        });
        let last = [0, 1, 2].map(|leg| tracker.legs[leg].state);
        assert!(
            !executed_state(last[0]) || response.ok,
            "seed {seed}: the parent executed but the answer was {response:?}"
        );
        let acknowledged = matches!(decided[0], LegState::Submitting | LegState::Working);
        assert!(
            !(provisional(decided[0]) || (immediate && acknowledged)) || decided[0] == last[0],
            "seed {seed}: answered on {:?}, but the queued messages made it {:?}: {response:?}",
            decided[0],
            last[0]
        );
        let Some(protection) = &response.protection else {
            continue;
        };
        let parent_done = matches!(decided[0], LegState::Filled | LegState::EndedAfterFill);
        for (child, outcome) in protection.legs.iter().enumerate() {
            let (at, end) = (decided[child + 1], last[child + 1]);
            assert!(
                !provisional(at) || at == end,
                "seed {seed}: child {child} answered on {at:?}, but the queued messages made it {end:?}: {response:?}"
            );
            assert!(
                !parent_done || at != LegState::Working || end == LegState::Working,
                "seed {seed}: child {child} answered working behind a filled parent, but the queued messages made it {end:?}: {response:?}"
            );
            if outcome.status == ProtectionStatus::Pending {
                assert!(
                    matches!(
                        decided[0],
                        LegState::Submitting
                            | LegState::Working
                            | LegState::Executing
                            | LegState::ExecutedPendingCancel
                    ),
                    "seed {seed}: child {child} pending behind a parent that ended as {:?}",
                    decided[0]
                );
            }
            if end == LegState::Filled && executed_state(at) {
                assert!(
                    !matches!(
                        outcome.status,
                        ProtectionStatus::Attached | ProtectionStatus::Pending
                    ),
                    "seed {seed}: executed child {child} reported {:?}",
                    outcome.status
                );
            }
        }
    }
}
