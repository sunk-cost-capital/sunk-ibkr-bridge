//! Scenario simulations of plain IBKR orders whose messages arrive in any order.
//!
//! An order waits for the status that carries its fills, a rejection or execution queued
//! behind its status decides it, an inactive order is answered after its grace window, an
//! order that changes on arrival waits past its acknowledgement, executions that reach the
//! order quantity fill it, and pending cancels and orders ending without a notice are read
//! back; random bursts answer the same whatever arrives after.

use crate::sim_harness::{Prng, Simulation};

use super::super::*;

use crate::gateway::leg_state::reported_total;

use futures::stream;

use ibapi::Notice;

use std::sync::atomic::{AtomicUsize, Ordering};

const ACCOUNT: &str = "DU1234528";

const REFERENCE: &str = "sunk-dff9dd49-06ba-4c61-9e4a-8a6ea3fb2a3f";

const ORDER_ID: i32 = 41;

/// The 399 text the owner's paper Gateway sent on 2026-09-30.
const HELD_UNTIL_OPEN: &str = "Order Message:\nSELL 130 SPY ARCA\nWarning: Your order will not be placed at the exchange until 2026-10-01 09:30:00 US/Eastern.";

type Item = Result<SubscriptionItem<PlaceOrder>, ibapi::Error>;

fn notice(code: i32, message: &str) -> Notice {
    Notice {
        request_id: None,
        code,
        message: message.to_string(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }
}

fn stream_error(code: i32, message: &str) -> Item {
    Err(ibapi::Error::Notice(notice(code, message)))
}

fn status(status: OrderStatusKind) -> Item {
    Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
        OrderStatus {
            order_id: ORDER_ID,
            status,
            ..Default::default()
        },
    )))
}

fn provider_order(status: OrderStatusKind, filled: f64, completed: &str) -> OrderData {
    let mut order = OrderData {
        order_id: ORDER_ID,
        ..Default::default()
    };
    order.order.order_ref = REFERENCE.to_string();
    order.order.account = ACCOUNT.to_string();
    order.order.total_quantity = 130.0;
    order.order.filled_quantity = filled;
    order.order_state.status = status;
    order.order_state.completed_status = completed.to_string();
    order
}

fn submitted() -> SubmittedOrder<'static> {
    SubmittedOrder {
        order_id: ORDER_ID,
        account: ACCOUNT,
        customer_order_id: REFERENCE,
        quantity: 130.0,
        changes_on_arrival: false,
    }
}

fn deadlines() -> OutcomeDeadlines {
    OutcomeDeadlines {
        acknowledgement: Duration::from_millis(500),
        settle: Duration::from_millis(100),
        follow_up: Duration::from_millis(400),
    }
}

/// Run the single-order outcome over fixed events and snapshot replies.
async fn outcome(events: Vec<Item>, snapshots: Vec<ProviderOrders>) -> (OrderResponse, usize) {
    outcome_for(submitted(), events, snapshots).await
}

async fn outcome_for(
    order: SubmittedOrder<'static>,
    events: Vec<Item>,
    snapshots: Vec<ProviderOrders>,
) -> (OrderResponse, usize) {
    let reads = AtomicUsize::new(0);
    let snapshots = std::sync::Mutex::new(snapshots.into_iter());
    let response = single_order_outcome(stream::iter(events), order, deadlines(), || {
        reads.fetch_add(1, Ordering::SeqCst);
        let next = snapshots.lock().expect("snapshot fixture").next();
        async move { next.ok_or_else(|| GatewayError::Unavailable("no snapshot".to_string())) }
    })
    .await;
    (response, reads.load(Ordering::SeqCst))
}

fn open(order: OrderData) -> ProviderOrders {
    ProviderOrders {
        open: vec![order],
        completed: Vec::new(),
    }
}

fn completed(order: OrderData) -> ProviderOrders {
    ProviderOrders {
        open: Vec::new(),
        completed: vec![order],
    }
}

fn status_filled(status: OrderStatusKind, filled: f64) -> Item {
    Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
        OrderStatus {
            order_id: ORDER_ID,
            status,
            filled,
            remaining: 130.0 - filled,
            ..Default::default()
        },
    )))
}

fn open_order_item(status: OrderStatusKind, filled: f64) -> Item {
    Ok(SubscriptionItem::Data(PlaceOrder::OpenOrder(
        provider_order(status, filled, ""),
    )))
}

fn execution_item() -> Item {
    Ok(SubscriptionItem::Data(PlaceOrder::ExecutionData(
        ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id: ORDER_ID,
                shares: 40.0,
                cumulative_quantity: 40.0,
                ..Default::default()
            },
            ..Default::default()
        },
    )))
}

fn full_execution_item() -> Item {
    Ok(SubscriptionItem::Data(PlaceOrder::ExecutionData(
        ibapi::orders::ExecutionData {
            execution: ibapi::orders::Execution {
                order_id: ORDER_ID,
                shares: 90.0,
                cumulative_quantity: 130.0,
                ..Default::default()
            },
            ..Default::default()
        },
    )))
}

fn cancelled_item() -> Item {
    Ok(SubscriptionItem::Notice(notice(
        202,
        "Order Canceled - reason:",
    )))
}

const MARGIN: &str = "Order rejected - Reason: YOUR ORDER IS NOT ACCEPTED. IN ORDER TO OBTAIN THE DESIRED POSITION YOUR EQUITY WITH LOAN VALUE MUST EXCEED THE INITIAL MARGIN";

/// One plain order's IBKR messages as causally ordered channels
/// (`orderStatus`, `openOrder`, `execDetails`, errors) that TWS
/// interleaves freely.
fn plain_story(rng: &mut rand::rngs::StdRng) -> Vec<Vec<Item>> {
    use rand::Rng;
    let mut statuses = Vec::new();
    let mut opens = Vec::new();
    let mut executions = Vec::new();
    let mut errors = Vec::new();
    let mut report = |rng: &mut rand::rngs::StdRng, status: OrderStatusKind, filled: f64| {
        if rng.gen_bool(0.5) {
            opens.push(open_order_item(status.clone(), filled));
        }
        statuses.push(status_filled(status, filled));
    };
    if rng.gen_bool(0.3) {
        report(rng, OrderStatusKind::PendingSubmit, 0.0);
    }
    if rng.gen_bool(0.5) {
        report(rng, OrderStatusKind::Submitted, 0.0);
    }
    let partial = rng.gen_bool(0.4);
    let filled = if partial { 40.0 } else { 0.0 };
    if partial {
        report(rng, OrderStatusKind::Submitted, 40.0);
        executions.push(execution_item());
    }
    match rng.gen_range(0..7) {
        0 => {}
        1 => {
            report(rng, OrderStatusKind::Filled, 130.0);
            executions.push(if rng.gen_bool(0.5) {
                full_execution_item()
            } else {
                execution_item()
            });
        }
        6 => executions.push(full_execution_item()),
        2 => {
            if rng.gen_bool(0.5) {
                errors.push(cancelled_item());
            }
            report(rng, OrderStatusKind::Cancelled, filled);
        }
        3 => {
            report(rng, OrderStatusKind::Inactive, filled);
            if !partial && rng.gen_bool(0.6) {
                errors.push(stream_error(201, MARGIN));
            }
        }
        4 if !partial => errors.push(stream_error(201, MARGIN)),
        _ => {
            if rng.gen_bool(0.5) {
                errors.push(cancelled_item());
            }
            report(rng, OrderStatusKind::PendingCancel, filled);
            if rng.gen_bool(0.5) {
                report(rng, OrderStatusKind::Cancelled, filled);
            }
        }
    }
    let mut unknown = Vec::new();
    if rng.gen_bool(0.3) {
        unknown.push(if rng.gen_bool(0.5) {
            Ok(SubscriptionItem::Notice(notice(
                2100,
                "New account data requested",
            )))
        } else {
            stream_error(
                10148,
                "OrderId 41 that needs to be cancelled can not be cancelled",
            )
        });
    }
    vec![statuses, opens, executions, errors, unknown]
}

fn plain_fact(item: &Item) -> Option<LegEvent> {
    let notice = match item {
        Ok(SubscriptionItem::Data(event)) => {
            return LegEvent::from_provider(ORDER_ID, 130.0, event);
        }
        Ok(SubscriptionItem::Notice(notice)) | Err(ibapi::Error::Notice(notice)) => notice,
        Err(_) => return None,
    };
    match classify_order_message(notice.code, &notice.message) {
        OrderMessage::FollowUp(note) if note.is_cancellation() => {
            Some(LegEvent::Ending { executed: false })
        }
        OrderMessage::Rejected(_) => Some(LegEvent::Rejected),
        OrderMessage::FollowUp(_) | OrderMessage::Unknown => None,
    }
}

fn plain_fold(items: &[Item]) -> LegState {
    items
        .iter()
        .filter_map(plain_fact)
        .fold(LegState::default(), LegState::after)
}

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new("gateway::order_messages::arrival::an_open_order_waits_for_the_status_that_carries_fills", an_open_order_waits_for_the_status_that_carries_fills).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_rejection_or_execution_queued_behind_the_status_decides_the_order", a_rejection_or_execution_queued_behind_the_status_decides_the_order).seeds(1),
    Simulation::new("gateway::order_messages::arrival::an_inactive_order_without_more_news_is_answered_after_the_grace_window", an_inactive_order_without_more_news_is_answered_after_the_grace_window).seeds(1),
    Simulation::new("gateway::order_messages::arrival::an_order_ending_without_a_cancellation_notice_is_read_back", an_order_ending_without_a_cancellation_notice_is_read_back).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities", a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_cancel_still_listed_working_is_not_reported_stopped", a_cancel_still_listed_working_is_not_reported_stopped).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_filled_open_order_waits_for_or_matches_the_filled_status", a_filled_open_order_waits_for_or_matches_the_filled_status).seeds(1),
    Simulation::new("gateway::order_messages::arrival::an_order_that_changes_on_arrival_waits_past_its_acknowledgement", an_order_that_changes_on_arrival_waits_past_its_acknowledgement).seeds(1),
    Simulation::new("gateway::order_messages::arrival::only_immediate_time_in_force_and_market_orders_change_on_arrival", only_immediate_time_in_force_and_market_orders_change_on_arrival).seeds(1),
    Simulation::new("gateway::order_messages::arrival::executions_that_reach_the_order_quantity_fill_it", executions_that_reach_the_order_quantity_fill_it).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_live_pending_cancel_after_an_execution_is_read_back", a_live_pending_cancel_after_an_execution_is_read_back).seeds(1),
    Simulation::new("gateway::order_messages::arrival::random_plain_bursts_answer_the_same_whatever_arrives_after", random_plain_bursts_answer_the_same_whatever_arrives_after).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_pending_cancel_read_back_after_an_execution_keeps_reading", a_pending_cancel_read_back_after_an_execution_keeps_reading).seeds(1),
    Simulation::new("gateway::order_messages::arrival::an_unknown_message_on_a_decided_order_waits_like_any_other_item", an_unknown_message_on_a_decided_order_waits_like_any_other_item).seeds(1),
    Simulation::new("gateway::order_messages::arrival::a_fill_listed_open_survives_a_completed_entry_without_quantities", a_fill_listed_open_survives_a_completed_entry_without_quantities).seeds(1),
    Simulation::new("gateway::order_messages::arrival::an_execution_completes_the_order_at_its_reduced_size", an_execution_completes_the_order_at_its_reduced_size).seeds(1),
];

fn run_async<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(future)
}

fn run_paused<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime")
        .block_on(future)
}

fn an_open_order_waits_for_the_status_that_carries_fills(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let partial = OrderStatus {
            order_id: ORDER_ID,
            status: OrderStatusKind::Cancelled,
            filled: 4.0,
            remaining: 126.0,
            ..Default::default()
        };
        let (response, reads) = outcome(
            vec![
                Ok(SubscriptionItem::Data(PlaceOrder::OpenOrder(
                    provider_order(OrderStatusKind::Cancelled, 0.0, ""),
                ))),
                Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(partial))),
            ],
            Vec::new(),
        )
        .await;
        assert_eq!(reads, 0);
        assert!(response.ok, "{}", response.message);
        assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    });
}

fn a_rejection_or_execution_queued_behind_the_status_decides_the_order(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        for status in [OrderStatusKind::Inactive, OrderStatusKind::Cancelled] {
            let (response, _) = outcome(
                vec![
                    status_filled(status.clone(), 0.0),
                    stream_error(201, MARGIN),
                ],
                Vec::new(),
            )
            .await;
            assert_eq!(response.status, OrderOutcomeStatus::Rejected, "{status:?}");
            assert!(
                response
                    .message
                    .starts_with("IBKR rejected the order: [201]"),
                "{status:?}: {}",
                response.message
            );
        }
        let (response, _) = outcome(
            vec![
                status_filled(OrderStatusKind::Inactive, 0.0),
                execution_item(),
            ],
            Vec::new(),
        )
        .await;
        assert!(response.ok, "{response:?}");
        assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    });
}

fn an_inactive_order_without_more_news_is_answered_after_the_grace_window(prng: &mut Prng) {
    let _ = prng;
    run_paused(async {
        let started = tokio::time::Instant::now();
        let response = single_order_outcome(
            stream::iter(vec![status_filled(OrderStatusKind::Inactive, 0.0)])
                .chain(stream::pending()),
            submitted(),
            deadlines(),
            || async { Ok(ProviderOrders::default()) },
        )
        .await;
        assert_eq!(response.status, OrderOutcomeStatus::Indeterminate);
        assert!(started.elapsed() < deadlines().acknowledgement);
    });
}

fn an_order_ending_without_a_cancellation_notice_is_read_back(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        for ending in [
            open_order_item(OrderStatusKind::Cancelled, 0.0),
            status(OrderStatusKind::PendingCancel),
        ] {
            let (response, reads) = outcome(
                vec![ending],
                vec![completed(provider_order(
                    OrderStatusKind::Cancelled,
                    0.0,
                    "Cancelled by System",
                ))],
            )
            .await;
            assert_eq!(reads, 1, "an ending order is read back");
            assert_eq!(
                response.status,
                OrderOutcomeStatus::Rejected,
                "{response:?}"
            );

            let (silent, _) = outcome(
                vec![status(OrderStatusKind::PendingCancel)],
                vec![ProviderOrders::default()],
            )
            .await;
            assert_eq!(silent.status, OrderOutcomeStatus::Indeterminate);
            assert!(
                silent
                    .message
                    .contains("ending but did not confirm its final state"),
                "{}",
                silent.message
            );
        }
    });
}

fn a_fill_in_a_working_snapshot_survives_a_final_snapshot_without_quantities(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (response, reads) = outcome(
            vec![cancelled_item()],
            vec![
                open(provider_order(OrderStatusKind::Submitted, 40.0, "")),
                completed(provider_order(OrderStatusKind::Cancelled, 0.0, "")),
            ],
        )
        .await;
        assert_eq!(reads, 2);
        assert!(response.ok, "{response:?}");
        assert_eq!(response.status, OrderOutcomeStatus::Accepted);
    });
}

fn a_cancel_still_listed_working_is_not_reported_stopped(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (executed, reads) = outcome(
            vec![cancelled_item()],
            vec![open(provider_order(OrderStatusKind::Submitted, 40.0, ""))],
        )
        .await;
        assert!(reads >= 1);
        assert!(executed.ok, "{executed:?}");
        assert_eq!(executed.status, OrderOutcomeStatus::Accepted);
        assert!(
            executed.message.contains("may still be working at IBKR")
                && !executed.message.contains("stopped working"),
            "{}",
            executed.message
        );
        let (unfilled, _) = outcome(
            vec![status(OrderStatusKind::PendingCancel)],
            vec![open(provider_order(OrderStatusKind::Submitted, 0.0, ""))],
        )
        .await;
        assert_eq!(unfilled.status, OrderOutcomeStatus::Indeterminate);
        assert!(
            unfilled.message.contains("may still be working at IBKR"),
            "{}",
            unfilled.message
        );
    });
}

fn a_filled_open_order_waits_for_or_matches_the_filled_status(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (response, _) = outcome(
            vec![
                open_order_item(OrderStatusKind::Filled, 130.0),
                status_filled(OrderStatusKind::Filled, 130.0),
            ],
            Vec::new(),
        )
        .await;
        assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
        let (response, _) = outcome(
            vec![
                execution_item(),
                status_filled(OrderStatusKind::Filled, 130.0),
            ],
            Vec::new(),
        )
        .await;
        assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
    });
}

fn an_order_that_changes_on_arrival_waits_past_its_acknowledgement(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let immediate = SubmittedOrder {
            changes_on_arrival: true,
            ..submitted()
        };
        for (events, expected) in [
            (
                vec![
                    status(OrderStatusKind::Submitted),
                    status_filled(OrderStatusKind::Cancelled, 4.0),
                ],
                OrderOutcomeStatus::Accepted,
            ),
            (
                vec![
                    status(OrderStatusKind::Submitted),
                    status_filled(OrderStatusKind::Cancelled, 0.0),
                ],
                OrderOutcomeStatus::Rejected,
            ),
            (
                vec![
                    status(OrderStatusKind::PendingSubmit),
                    status(OrderStatusKind::Submitted),
                    status_filled(OrderStatusKind::Filled, 130.0),
                ],
                OrderOutcomeStatus::Filled,
            ),
            (
                vec![
                    status(OrderStatusKind::PendingSubmit),
                    full_execution_item(),
                ],
                OrderOutcomeStatus::Filled,
            ),
            (
                vec![status(OrderStatusKind::Submitted)],
                OrderOutcomeStatus::Resting,
            ),
        ] {
            let (response, _) = outcome_for(immediate, events, Vec::new()).await;
            assert_eq!(response.status, expected, "{response:?}");
        }
        let (resting, _) = outcome(
            vec![
                status(OrderStatusKind::Submitted),
                status_filled(OrderStatusKind::Cancelled, 4.0),
            ],
            Vec::new(),
        )
        .await;
        assert_eq!(resting.status, OrderOutcomeStatus::Resting, "{resting:?}");
    });
}

fn only_immediate_time_in_force_and_market_orders_change_on_arrival(prng: &mut Prng) {
    let _ = prng;
    let order = |order_type: &str, tif: TimeInForce| Order {
        order_type: order_type.to_string(),
        tif,
        ..Default::default()
    };
    assert!(changes_on_arrival(&order(
        "LMT",
        TimeInForce::ImmediateOrCancel
    )));
    assert!(changes_on_arrival(&order("LMT", TimeInForce::FillOrKill)));
    assert!(changes_on_arrival(&order("MKT", TimeInForce::Day)));
    assert!(changes_on_arrival(&order(
        "MKT",
        TimeInForce::GoodTillCanceled
    )));
    assert!(!changes_on_arrival(&order("MKT", TimeInForce::OnOpen)));
    assert!(!changes_on_arrival(&order("LMT", TimeInForce::Day)));
    assert!(!changes_on_arrival(&order(
        "LMT",
        TimeInForce::GoodTillCanceled
    )));
    assert!(!changes_on_arrival(&order(
        "STP",
        TimeInForce::GoodTillCanceled
    )));
}

fn executions_that_reach_the_order_quantity_fill_it(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (response, _) =
            outcome(vec![execution_item(), full_execution_item()], Vec::new()).await;
        assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
        let (partial, _) = outcome(vec![execution_item()], Vec::new()).await;
        assert_eq!(partial.status, OrderOutcomeStatus::Accepted, "{partial:?}");
    });
}

fn a_live_pending_cancel_after_an_execution_is_read_back(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let pending = || {
            vec![
                execution_item(),
                status_filled(OrderStatusKind::PendingCancel, 40.0),
            ]
        };
        let (stopped, reads) = outcome(
            pending(),
            vec![completed(provider_order(
                OrderStatusKind::Cancelled,
                40.0,
                "",
            ))],
        )
        .await;
        assert_eq!(reads, 1);
        assert_eq!(stopped.status, OrderOutcomeStatus::Accepted);
        assert!(
            stopped.message.contains("before the order stopped working"),
            "{}",
            stopped.message
        );
        let (listed, reads) = outcome(
            pending(),
            vec![open(provider_order(OrderStatusKind::Submitted, 40.0, ""))],
        )
        .await;
        assert!(reads >= 1);
        assert!(listed.ok, "{listed:?}");
        assert!(
            listed.message.contains("may still be working at IBKR"),
            "{}",
            listed.message
        );
        let (filled, _) = outcome(
            pending(),
            vec![completed(provider_order(
                OrderStatusKind::Filled,
                130.0,
                "",
            ))],
        )
        .await;
        assert_eq!(filled.status, OrderOutcomeStatus::Filled, "{filled:?}");
    });
}

/// Feeds random interleavings of a consistent IBKR story to the plain
/// outcome and folds everything it did not read too. The answer matches
/// the state it was given on, an execution anywhere in the stream is
/// never answered as not accepted, a state a queued message could
/// strengthen is never answered while that message is still queued (for
/// an order that changes on arrival, an acknowledgement included), and
/// an order IBKR is ending is always read back. Some stories carry a
/// message this runtime does not classify, or a failed stream, at a random
/// point: it answers `indeterminate` only while the order is undecided,
/// and never cuts a settling order's grace window short. Odd seeds are
/// IOC, FOK or market orders.
fn random_plain_bursts_answer_the_same_whatever_arrives_after(prng: &mut Prng) {
    let _ = prng;
    run_paused(async {
        use rand::{Rng, SeedableRng};
        for seed in 0..6_000_u64 {
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let changes_on_arrival = seed % 2 == 1;
            let mut channels = plain_story(&mut rng)
                .into_iter()
                .map(std::collections::VecDeque::from)
                .filter(|channel| !channel.is_empty())
                .collect::<Vec<_>>();
            let mut burst = Vec::new();
            while !channels.is_empty() {
                let pick = rng.gen_range(0..channels.len());
                let item = channels[pick].pop_front().expect("non-empty channel");
                let ends = item.is_err();
                burst.push(item);
                if ends {
                    break;
                }
                if channels[pick].is_empty() {
                    channels.swap_remove(pick);
                }
            }
            let consumed = AtomicUsize::new(0);
            let reads = AtomicUsize::new(0);
            let response = single_order_outcome(
                stream::iter(burst.iter().map(|item| match item {
                    Ok(SubscriptionItem::Data(event)) => Ok(SubscriptionItem::Data(event.clone())),
                    Ok(SubscriptionItem::Notice(notice)) => {
                        Ok(SubscriptionItem::Notice(notice.clone()))
                    }
                    Err(ibapi::Error::Notice(notice)) => Err(ibapi::Error::Notice(notice.clone())),
                    Err(_) => unreachable!("stories only carry notices"),
                }))
                .inspect(|_| {
                    consumed.fetch_add(1, Ordering::SeqCst);
                }),
                SubmittedOrder {
                    changes_on_arrival,
                    ..submitted()
                },
                deadlines(),
                || {
                    reads.fetch_add(1, Ordering::SeqCst);
                    async { Err(GatewayError::Unavailable("no snapshot".to_string())) }
                },
            )
            .await;
            let decided = plain_fold(&burst[..consumed.load(Ordering::SeqCst)]);
            let last = plain_fold(&burst);
            let executed = matches!(
                last,
                LegState::Executing
                    | LegState::ExecutedPendingCancel
                    | LegState::EndedAfterFill
                    | LegState::Filled
            );
            let unknown_while_undecided = response.status == OrderOutcomeStatus::Indeterminate
                && decided.order_outcome().is_none();
            assert!(
                !executed || response.ok || unknown_while_undecided,
                "seed {seed}: the order executed but the answer was {response:?}"
            );
            let provisional = matches!(
                decided,
                LegState::Executing
                    | LegState::ExecutedPendingCancel
                    | LegState::EndedAfterFill
                    | LegState::Cancelled
                    | LegState::Inactive
            ) || (changes_on_arrival
                && matches!(decided, LegState::Submitting | LegState::Working));
            assert!(
                !provisional || decided == last,
                "seed {seed}: answered on {decided:?}, but the queued messages made it {last:?}: {response:?}"
            );
            let expected = decided
                .order_outcome()
                .map_or(OrderOutcomeStatus::Indeterminate, |(_, status, _)| status);
            assert_eq!(response.status, expected, "seed {seed}: {response:?}");
            assert!(
                !decided.is_ending() || reads.load(Ordering::SeqCst) > 0 || unknown_while_undecided,
                "seed {seed}: answered {decided:?} without reading IBKR back: {response:?}"
            );
        }
    });
}

fn a_pending_cancel_read_back_after_an_execution_keeps_reading(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (response, reads) = outcome(
            vec![stream_error(399, HELD_UNTIL_OPEN)],
            vec![
                open(provider_order(OrderStatusKind::PendingCancel, 40.0, "")),
                completed(provider_order(OrderStatusKind::Filled, 130.0, "")),
            ],
        )
        .await;
        assert_eq!(reads, 2, "a pending cancellation is read again");
        assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
    });
}

fn an_unknown_message_on_a_decided_order_waits_like_any_other_item(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (notice, reads) = outcome(
            vec![
                execution_item(),
                Ok(SubscriptionItem::Notice(notice(
                    2100,
                    "New account data requested",
                ))),
                status_filled(OrderStatusKind::Filled, 130.0),
            ],
            Vec::new(),
        )
        .await;
        assert_eq!(reads, 0);
        assert_eq!(notice.status, OrderOutcomeStatus::Filled, "{notice:?}");
        let (failed, reads) = outcome(
            vec![
                execution_item(),
                status_filled(OrderStatusKind::PendingCancel, 40.0),
                stream_error(
                    10148,
                    "OrderId 41 that needs to be cancelled can not be cancelled",
                ),
            ],
            vec![completed(provider_order(
                OrderStatusKind::Filled,
                130.0,
                "",
            ))],
        )
        .await;
        assert_eq!(reads, 1, "a pending cancellation is read back");
        assert_eq!(failed.status, OrderOutcomeStatus::Filled, "{failed:?}");
    });
}

fn a_fill_listed_open_survives_a_completed_entry_without_quantities(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let (response, reads) = outcome(
            vec![stream_error(399, HELD_UNTIL_OPEN)],
            vec![ProviderOrders {
                open: vec![provider_order(OrderStatusKind::Submitted, 40.0, "")],
                completed: vec![provider_order(OrderStatusKind::Cancelled, 0.0, "")],
            }],
        )
        .await;
        assert_eq!(reads, 1);
        assert!(response.ok, "{response:?}");
        assert_eq!(response.status, OrderOutcomeStatus::Accepted);
        let mut reduced = provider_order(OrderStatusKind::Filled, 0.0, "");
        reduced.order.total_quantity = 0.0;
        let merged = ProviderOrders {
            open: vec![provider_order(OrderStatusKind::Submitted, 40.0, "")],
            completed: vec![reduced],
        }
        .find(ACCOUNT, REFERENCE)
        .expect("listed");
        assert_eq!(merged.order_state.status, OrderStatusKind::Filled);
        assert_eq!(merged.order.filled_quantity, 40.0);
        assert_eq!(merged.order.total_quantity, 130.0);
    });
}

fn an_execution_completes_the_order_at_its_reduced_size(prng: &mut Prng) {
    let _ = prng;
    run_async(async {
        let sized = |remaining: f64| -> Item {
            Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
                OrderStatus {
                    order_id: ORDER_ID,
                    status: OrderStatusKind::Submitted,
                    filled: 0.0,
                    remaining,
                    ..Default::default()
                },
            )))
        };
        let execution = || -> Item {
            Ok(SubscriptionItem::Data(PlaceOrder::ExecutionData(
                ibapi::orders::ExecutionData {
                    execution: ibapi::orders::Execution {
                        order_id: ORDER_ID,
                        shares: 90.0,
                        cumulative_quantity: 90.0,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )))
        };
        let linked = SubmittedOrder {
            changes_on_arrival: true,
            ..submitted()
        };
        for items in [
            vec![sized(90.0), execution()],
            vec![execution(), sized(90.0)],
            vec![sized(90.0), sized(130.0), execution()],
        ] {
            let (response, _) = outcome_for(linked, items, Vec::new()).await;
            assert_eq!(response.status, OrderOutcomeStatus::Filled, "{response:?}");
        }
        let mut open = provider_order(OrderStatusKind::Submitted, 0.0, "");
        open.order.total_quantity = 130.0;
        let mut reduced = provider_order(OrderStatusKind::Filled, 90.0, "");
        reduced.order.total_quantity = 90.0;
        let merged = ProviderOrders {
            open: vec![open],
            completed: vec![reduced],
        }
        .find(ACCOUNT, REFERENCE)
        .expect("listed");
        assert_eq!(merged.order.total_quantity, 90.0);
        assert_eq!(merged.order.filled_quantity, 90.0);
        assert_eq!(
            reported_total(
                ORDER_ID,
                &snapshot_status_event(
                    ORDER_ID,
                    &provider_order(OrderStatusKind::Cancelled, 40.0, "")
                )
            ),
            None,
            "a final status says nothing about the size left"
        );
    });
}
