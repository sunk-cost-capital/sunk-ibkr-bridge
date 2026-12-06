//! Simulations of linked exits: planning, copies, and sessions against a fake IB Gateway.
//!
//! Planning scenarios build random positions (long, short, flat) with working orders of
//! this client and others: loose, in blocking and non-blocking OCA groups, bracket
//! children of working parents, every order type, time in force and status, sizes above
//! and below the position. `plan_new_exit` must agree with a brute-force model that
//! builds every candidate arrangement (join one of this client's linked groups, start a
//! fresh group, or re-place every own exit into a fresh group) and measures what the
//! resulting orders could close together; `plan_cancel` must agree with a model of
//! which siblings IBKR's group cancellation would take and which can be re-placed.
//! Snapshot, copy and naming helpers are checked against their documented rules; a
//! working order's contract keeps only the date of IB Gateway's last trade date
//! (`20261127 13:15:00 US/Eastern`), except a bond's.
//!
//! Copy-confirmation scenarios feed scripted event streams (statuses for other orders,
//! pending, working, filled, rejections, 399 holds that end or leave the stream open,
//! unknown notices, silence) and a scripted open-orders read-back under paused time.
//!
//! Session scenarios run `submit_exit` and `cancel_keeping_siblings` against the
//! scripted fake IB Gateway, whose seed rejects, holds, fills, ignores or delays copies,
//! exits and cancellations. Whatever happens, every original is cancelled only after
//! its copy was placed, the exit is sent only after every original's cancellation, an
//! accepted exit leaves the position's exits closing at most the position, a copy that
//! is not confirmed leaves the originals untouched, and a filled copy places no exit.

use super::*;
use crate::contract::{InstrumentKind, OrderType};
use crate::gateway::sim::tws::{self, BookOrder, Instrument, Received, Script, Tws};
use crate::gateway::sim::{Shape, customer_order_id, valid_request};
use crate::sim_harness::{Prng, Simulation};
use ibapi::contracts::SecurityType;
use ibapi::orders::OrderState;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::linked_exits::plans_match_the_reference_model",
        plans_match_the_reference_model,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::linked_exits::helpers_follow_their_rules",
        helpers_follow_their_rules,
    )
    .seeds(256),
    Simulation::new(
        "gateway::linked_exits::copies_count_only_once_confirmed",
        copies_count_only_once_confirmed,
    )
    .seeds(256),
    Simulation::new(
        "gateway::linked_exits::sessions_keep_every_exit_linked",
        sessions_keep_every_exit_linked,
    )
    .seeds(256),
];

const ACCOUNT: &str = "U1234567";
const CLIENT_ID: i32 = 17_654;
const OTHER_CLIENT_ID: i32 = 17_655;
const CONTRACT_ID: i32 = 756_733;
const OTHER_CONTRACT_ID: i32 = 265_598;

fn spy() -> Contract {
    Contract {
        contract_id: CONTRACT_ID,
        symbol: "SPY".into(),
        security_type: SecurityType::Stock,
        exchange: "SMART".into(),
        currency: "USD".into(),
        ..Default::default()
    }
}

/// A random working order of the account.
fn random_order(prng: &mut Prng, order_id: i32, sells: bool, groups: &[String]) -> WorkingOrder {
    let order_type = (*prng.pick(&["LMT", "STP", "STP LMT", "MKT", "TRAIL"])).to_string();
    let price = |prng: &mut Prng| (prng.coin()).then(|| 600.0 + prng.below(100) as f64);
    let (limit_price, aux_price) = match order_type.as_str() {
        "LMT" => (
            price(prng).or(Some(650.0)),
            price(prng).filter(|_| prng.chance(1, 8)),
        ),
        "STP" => (
            price(prng).filter(|_| prng.chance(1, 8)),
            price(prng).or(Some(620.0)),
        ),
        "STP LMT" => (price(prng), price(prng)),
        _ => (None, None),
    };
    let client_id = if prng.chance(4, 5) {
        CLIENT_ID
    } else {
        OTHER_CLIENT_ID
    };
    let remaining = *prng.pick(&[1.0, 2.0, 5.0, 10.0, 15.0, 0.5]);
    let (oca_group, oca_type) = if prng.coin() && !groups.is_empty() {
        // Members of one group share its type, which its name carries.
        let group = prng.pick(groups).clone();
        let oca_type = match group.split('-').nth(1) {
            Some("c") => OcaType::CancelWithBlock,
            Some("n") => OcaType::ReduceWithoutBlock,
            _ => OcaType::ReduceWithBlock,
        };
        (group, oca_type)
    } else {
        (String::new(), OcaType::None)
    };
    WorkingOrder {
        order_id,
        client_id,
        perm_id: 1_000 + i64::from(order_id),
        contract_id: if prng.chance(1, 8) {
            OTHER_CONTRACT_ID
        } else {
            CONTRACT_ID
        },
        contract: spy(),
        parent_id: 0,
        sells,
        remaining,
        status: prng
            .pick(&[
                OrderStatusKind::Submitted,
                OrderStatusKind::Submitted,
                OrderStatusKind::PreSubmitted,
                OrderStatusKind::PendingSubmit,
            ])
            .clone(),
        order: Order {
            order_id,
            client_id,
            perm_id: 1_000 + i64::from(order_id),
            action: if sells { Action::Sell } else { Action::Buy },
            total_quantity: remaining,
            order_type,
            limit_price,
            aux_price,
            tif: prng
                .pick(&[
                    TimeInForce::GoodTillCanceled,
                    TimeInForce::Day,
                    TimeInForce::GoodTillDate,
                ])
                .clone(),
            account: ACCOUNT.to_string(),
            order_ref: format!("ref-{order_id}"),
            oca_group,
            oca_type,
            ..Default::default()
        },
    }
}

/// A random position and its account's working orders.
fn random_book(prng: &mut Prng) -> ExitBook {
    let position = *prng.pick(&[0.0, 10.0, 10.0, 25.0, -10.0, 3.0, 1e-12]);
    let groups: Vec<String> = (0..prng.between(1, 3))
        .map(|index| format!("oca-{}-{index}", prng.pick(&["r", "r", "c", "n"])))
        .collect();
    let mut orders = Vec::new();
    for index in 0..prng.below(7) {
        let sells = if prng.chance(4, 5) {
            position >= 0.0
        } else {
            position < 0.0
        };
        let mut order = random_order(prng, 100 + index as i32, sells, &groups);
        if prng.chance(1, 8) {
            // A bracket child; its parent may or may not still work.
            order.parent_id = 90;
        }
        orders.push(order);
    }
    if prng.chance(1, 4) {
        let mut parent = random_order(prng, 90, position < 0.0, &[]);
        parent.client_id = CLIENT_ID;
        orders.push(parent);
    }
    ExitBook::new(orders, CONTRACT_ID, position, CLIENT_ID)
}

/// What a set of orders could close together, measured independently.
fn model_exposure(orders: &[(i32, String, OcaType, f64)]) -> f64 {
    let mut groups: Vec<((i32, String), f64)> = Vec::new();
    let mut loose = 0.0;
    for (client_id, group, oca_type, remaining) in orders {
        let blocking = matches!(
            oca_type,
            OcaType::CancelWithBlock | OcaType::ReduceWithBlock
        );
        if blocking && !group.is_empty() {
            let key = (*client_id, group.clone());
            match groups.iter_mut().find(|(known, _)| *known == key) {
                Some((_, largest)) => *largest = largest.max(*remaining),
                None => groups.push((key, *remaining)),
            }
        } else {
            loose += remaining;
        }
    }
    loose + groups.iter().map(|(_, largest)| largest).sum::<f64>()
}

fn arrangement(exits: &[WorkingOrder]) -> Vec<(i32, String, OcaType, f64)> {
    exits
        .iter()
        .map(|exit| {
            (
                exit.client_id,
                exit.order.oca_group.clone(),
                exit.order.oca_type,
                exit.remaining,
            )
        })
        .collect()
}

fn model_relinkable(exit: &WorkingOrder, position: f64) -> bool {
    let positive = |price: Option<f64>| price.is_some_and(|price| price > 0.0);
    let priced = match exit.order.order_type.as_str() {
        "LMT" => positive(exit.order.limit_price),
        "STP" => positive(exit.order.aux_price),
        "STP LMT" => positive(exit.order.limit_price) && positive(exit.order.aux_price),
        _ => false,
    };
    matches!(
        exit.status,
        OrderStatusKind::Submitted | OrderStatusKind::PreSubmitted
    ) && exit.remaining <= position + 1e-9
        && priced
        && matches!(
            exit.order.tif,
            TimeInForce::GoodTillCanceled | TimeInForce::Day
        )
}

/// Whether an exit is this client's member of the linked group `name`.
fn own_linked(exit: &WorkingOrder, name: &str) -> bool {
    exit.client_id == CLIENT_ID
        && exit.order.oca_group == name
        && exit.order.oca_type == OcaType::ReduceWithBlock
}

/// The model's placement: `Ok((group, joined ids, relinked ids))` or a refusal.
fn model_plan(
    book: &ExitBook,
    sells: bool,
    requested: f64,
    fresh: &str,
) -> Result<(String, Vec<i32>, Vec<i32>), ()> {
    let position = book.position.abs();
    if position <= 1e-9 || sells != (book.position > 0.0) {
        return Err(());
    }
    let quantity = requested.min(position);
    let base = arrangement(&book.exits);
    let fits = |closable: f64| closable <= position + 1e-9;
    let fresh_closable = {
        let mut orders = base.clone();
        orders.push((
            CLIENT_ID,
            fresh.to_string(),
            OcaType::ReduceWithBlock,
            quantity,
        ));
        model_exposure(&orders)
    };
    let mut names: Vec<String> = book
        .exits
        .iter()
        .filter(|exit| {
            exit.client_id == CLIENT_ID
                && !exit.order.oca_group.is_empty()
                && exit.order.oca_type == OcaType::ReduceWithBlock
        })
        .map(|exit| exit.order.oca_group.clone())
        .collect();
    names.sort();
    names.dedup();
    let mut best: Option<(f64, usize, String)> = None;
    for name in names {
        let members = book
            .exits
            .iter()
            .filter(|exit| own_linked(exit, &name))
            .count();
        let mut orders = base.clone();
        orders.push((CLIENT_ID, name.clone(), OcaType::ReduceWithBlock, quantity));
        let closable = model_exposure(&orders);
        let better = match &best {
            None => true,
            Some((known, count, known_name)) => {
                closable < *known
                    || (closable == *known
                        && (members > *count || (members == *count && name < *known_name)))
            }
        };
        if better {
            best = Some((closable, members, name));
        }
    }
    if let Some((closable, _, name)) = best
        && fits(closable)
        && closable <= fresh_closable
    {
        let joined = book
            .exits
            .iter()
            .filter(|exit| own_linked(exit, &name))
            .map(|exit| exit.order_id)
            .collect();
        return Ok((name, joined, Vec::new()));
    }
    if fits(fresh_closable) {
        return Ok((fresh.to_string(), Vec::new(), Vec::new()));
    }
    let own: Vec<&WorkingOrder> = book
        .exits
        .iter()
        .filter(|exit| exit.client_id == CLIENT_ID)
        .collect();
    for exit in &own {
        if !model_relinkable(exit, position) {
            return Err(());
        }
        let linked_elsewhere = book.orders.iter().any(|other| {
            !exit.order.oca_group.is_empty()
                && other.client_id == exit.client_id
                && other.order.oca_group == exit.order.oca_group
                && !own.iter().any(|own| own.order_id == other.order_id)
        });
        if linked_elsewhere {
            return Err(());
        }
    }
    if own.len() > MAX_RELINKED_EXITS {
        return Err(());
    }
    let mut orders: Vec<_> = book
        .exits
        .iter()
        .filter(|exit| exit.client_id != CLIENT_ID)
        .map(|exit| {
            (
                exit.client_id,
                exit.order.oca_group.clone(),
                exit.order.oca_type,
                exit.remaining,
            )
        })
        .collect();
    orders.push((
        CLIENT_ID,
        fresh.to_string(),
        OcaType::ReduceWithBlock,
        quantity,
    ));
    for exit in &own {
        orders.push((
            CLIENT_ID,
            fresh.to_string(),
            OcaType::ReduceWithBlock,
            exit.remaining,
        ));
    }
    if !fits(model_exposure(&orders)) {
        return Err(());
    }
    Ok((
        fresh.to_string(),
        Vec::new(),
        own.iter().map(|exit| exit.order_id).collect(),
    ))
}

/// A one-line sketch of a book for failure messages.
fn sketch(book: &ExitBook) -> String {
    let orders: Vec<String> = book
        .orders
        .iter()
        .map(|order| {
            format!(
                    "#{} c{} k{} p{} {} {}{} rem{} {:?} {:?} g'{}' {:?}",
                    order.order_id,
                    order.client_id,
                    order.contract_id,
                    order.parent_id,
                    order.order.order_type,
                    if order.sells { "S" } else { "B" },
                    if book
                        .exits
                        .iter()
                        .any(|exit| exit.order_id == order.order_id
                            && exit.client_id == order.client_id)
                    {
                        "*"
                    } else {
                        ""
                    },
                    order.remaining,
                    order.status,
                    order.order.tif,
                    order.order.oca_group,
                    order.order.oca_type,
                )
        })
        .collect();
    format!("position {} [{}]", book.position, orders.join("; "))
}

fn ids(orders: &[WorkingOrder]) -> Vec<i32> {
    orders.iter().map(|order| order.order_id).collect()
}

fn plans_match_the_reference_model(prng: &mut Prng) {
    let book = random_book(prng);
    // The book keeps only closing-side exits of the contract outside working brackets.
    for exit in &book.exits {
        assert_eq!(exit.contract_id, CONTRACT_ID);
        assert_eq!(exit.sells, book.position > 0.0);
        assert!(exit.remaining > 1e-9);
        assert!(
            exit.parent_id == 0
                || !book
                    .orders
                    .iter()
                    .any(|parent| parent.order_id == exit.parent_id
                        && parent.client_id == exit.client_id)
        );
    }
    let sells = if prng.chance(7, 8) {
        book.position > 0.0
    } else {
        book.position <= 0.0
    };
    let requested = *prng.pick(&[1.0, 4.0, 10.0, 15.0, 30.0]);
    let fresh = "oca-fresh";
    let plan = plan_new_exit(&book, sells, requested, fresh);
    let model = model_plan(&book, sells, requested, fresh);
    match (&plan, &model) {
        (Ok(plan), Ok((group, joined, relink))) => {
            assert_eq!(&plan.group, group, "{}", sketch(&book));
            assert_eq!(&ids(&plan.joined), joined, "{}", sketch(&book));
            assert_eq!(&ids(&plan.relink), relink, "{}", sketch(&book));
            assert_eq!(plan.quantity, requested.min(book.position.abs()));
            assert_eq!(plan.position_quantity, book.position.abs());
        }
        (Err(reason), Err(())) => {
            assert!(!reason.is_empty() && reason.len() < 2_000, "{reason}");
            if book.position.abs() <= 1e-9 {
                assert!(reason.contains("no position"), "{reason}");
            } else if sells != (book.position > 0.0) {
                assert!(reason.contains("would add to the"), "{reason}");
            }
        }
        _ => panic!(
            "plan {:?} but the model says {model:?} for {}",
            plan.as_ref()
                .map(|plan| (&plan.group, ids(&plan.joined), ids(&plan.relink))),
            sketch(&book)
        ),
    }

    // Cancelling one of this client's orders.
    let Some(target) = book
        .orders
        .iter()
        .filter(|order| order.client_id == CLIENT_ID)
        .map(|order| order.order_id)
        .max_by_key(|_| prng.next_u32())
    else {
        return;
    };
    let cancel = plan_cancel(&book, target, fresh);
    let order = book
        .orders
        .iter()
        .find(|order| order.order_id == target && order.client_id == CLIENT_ID)
        .unwrap();
    let siblings: Vec<&WorkingOrder> = book
        .orders
        .iter()
        .filter(|other| {
            !order.order.oca_group.is_empty()
                && other.client_id == CLIENT_ID
                && other.order.oca_group == order.order.oca_group
                && other.order_id != target
        })
        .collect();
    let protecting: Vec<&WorkingOrder> = siblings
        .iter()
        .copied()
        .filter(|sibling| {
            book.exits.iter().any(|exit| {
                exit.order_id == sibling.order_id && exit.client_id == sibling.client_id
            })
        })
        .collect();
    match cancel {
        Ok(CancelPlan::Plain { cascades }) => {
            assert!(
                protecting.is_empty(),
                "a protecting sibling would be lost: {}",
                sketch(&book)
            );
            assert_eq!(
                ids(&cascades),
                siblings
                    .iter()
                    .map(|sibling| sibling.order_id)
                    .collect::<Vec<_>>()
            );
        }
        Ok(CancelPlan::Relink { group, relink }) => {
            assert_eq!(group, fresh);
            assert_eq!(siblings.len(), protecting.len());
            assert_eq!(
                ids(&relink),
                protecting
                    .iter()
                    .map(|sibling| sibling.order_id)
                    .collect::<Vec<_>>()
            );
            assert!(relink.len() <= MAX_RELINKED_EXITS);
            assert!(
                relink
                    .iter()
                    .all(|sibling| model_relinkable(sibling, book.position.abs()))
            );
        }
        Ok(CancelPlan::Refused(reason)) => panic!("plans never refuse inline: {reason}"),
        Err(reason) => {
            assert!(!protecting.is_empty(), "{reason}");
            assert!(
                siblings.len() != protecting.len()
                    || protecting.len() > MAX_RELINKED_EXITS
                    || protecting
                        .iter()
                        .any(|sibling| !model_relinkable(sibling, book.position.abs())),
                "refused a cancellation the model allows: {reason}"
            );
        }
    }
    // Another client's order or an unknown id is cancelled plainly.
    assert_eq!(
        plan_cancel(&book, 999, fresh),
        Ok(CancelPlan::Plain {
            cascades: Vec::new()
        })
    );
}

fn open_order(order: &WorkingOrder, status: OrderStatusKind, filled: f64) -> OrderData {
    let mut reported = order.order.clone();
    reported.filled_quantity = filled;
    OrderData {
        order_id: order.order_id,
        contract: Contract {
            contract_id: order.contract_id,
            ..spy()
        },
        order: reported,
        order_state: OrderState {
            status,
            ..Default::default()
        },
    }
}

fn helpers_follow_their_rules(prng: &mut Prng) {
    // Snapshots: the latest report of each order wins, and only working ones are kept.
    let groups = vec!["g".to_string()];
    let mut reports = Vec::new();
    for _ in 0..prng.below(12) {
        let order_id = 100 + prng.below(5) as i32;
        let sells = prng.coin();
        let order = random_order(prng, order_id, sells, &groups);
        let status = prng
            .pick(&[
                OrderStatusKind::Submitted,
                OrderStatusKind::PreSubmitted,
                OrderStatusKind::Cancelled,
                OrderStatusKind::Filled,
                OrderStatusKind::PendingSubmit,
            ])
            .clone();
        let mut report = open_order(&order, status, if prng.coin() { 0.0 } else { 1.0 });
        if prng.chance(1, 6) {
            report.order.account = "U0000000".to_string();
        }
        if prng.coin() {
            report.contract.security_type = prng
                .pick(&[
                    SecurityType::Option,
                    SecurityType::Stock,
                    SecurityType::Bond,
                ])
                .clone();
            let date = *prng.pick(&["20261127", "202612"]);
            let suffix = *prng.pick(&[
                "",
                " 13:15:00 US/Eastern",
                "-13:15:00",
                " 16:00:00 Europe/London",
            ]);
            report.contract.last_trade_date_or_contract_month = if prng.chance(1, 8) {
                String::new()
            } else {
                format!("{date}{suffix}")
            };
        }
        reports.push(report);
    }
    let working = working_orders(&reports, ACCOUNT);
    let mut model: Vec<&OrderData> = Vec::new();
    for report in reports.iter().rev() {
        if report.order.account != ACCOUNT
            || model.iter().any(|known| {
                (known.order.client_id, known.order_id, known.order.perm_id)
                    == (
                        report.order.client_id,
                        report.order_id,
                        report.order.perm_id,
                    )
            })
        {
            continue;
        }
        model.push(report);
    }
    model.reverse();
    let model: Vec<&OrderData> = model
        .into_iter()
        .filter(|report| may_be_working(&report.order_state.status))
        .collect();
    assert_eq!(working.len(), model.len());
    for (order, report) in working.iter().zip(&model) {
        assert_eq!(order.order_id, report.order_id);
        assert_eq!(
            order.remaining,
            (report.order.total_quantity - report.order.filled_quantity).max(0.0)
        );
        assert_eq!(order.sells, report.order.action != Action::Buy);
        let raw = &report.contract.last_trade_date_or_contract_month;
        let date = raw
            .split(|character: char| character == '-' || character.is_whitespace())
            .next()
            .unwrap_or("");
        assert_eq!(
            order.contract.last_trade_date_or_contract_month,
            if report.contract.security_type == SecurityType::Bond {
                raw.as_str()
            } else {
                date
            },
            "a copy is placed with only the date IB Gateway reported"
        );
    }

    // A copy reproduces exactly the verified fields of its original.
    let sells = prng.coin();
    let original = random_order(prng, 88, sells, &groups);
    let copy = relinked_copy(&original, ACCOUNT, "oca-new");
    assert_eq!(copy.action == Action::Sell, original.sells);
    assert_eq!(copy.total_quantity, original.remaining);
    assert_eq!(copy.order_type, original.order.order_type);
    let uses_limit = matches!(original.order.order_type.as_str(), "LMT" | "STP LMT");
    let uses_stop = matches!(original.order.order_type.as_str(), "STP" | "STP LMT");
    assert_eq!(
        copy.limit_price,
        original.order.limit_price.filter(|_| uses_limit)
    );
    assert_eq!(
        copy.aux_price,
        original.order.aux_price.filter(|_| uses_stop)
    );
    assert_eq!(copy.tif, original.order.tif);
    assert_eq!(copy.order_ref, original.order.order_ref);
    assert_eq!(copy.oca_group, "oca-new");
    assert_eq!(copy.oca_type, OcaType::ReduceWithBlock);
    assert_eq!(copy.parent_id, 0);
    assert!(copy.transmit && !copy.override_percentage_constraints);
    let exit = linked_exit_order(
        Order {
            cash_qty: Some(500.0),
            ..Default::default()
        },
        "oca-new",
        7.0,
    );
    assert_eq!(
        (exit.total_quantity, exit.cash_qty, exit.oca_group.as_str()),
        (7.0, None, "oca-new")
    );
    assert_eq!(exit.oca_type, OcaType::ReduceWithBlock);

    // Names are bounded, quantities print without a trailing `.0`.
    let count = prng.below(30) as i32;
    let names = order_names(1..=count);
    let listed = names.matches('#').count();
    assert_eq!(listed, (count as usize).min(MAX_NAMED_ORDERS));
    if count as usize > MAX_NAMED_ORDERS {
        assert!(names.ends_with(&format!("and {} more", count as usize - MAX_NAMED_ORDERS)));
    }
    let quantity = prng.below(1000) as f64 / *prng.pick(&[1.0, 4.0]);
    let formatted = format_quantity(quantity);
    assert_eq!(formatted.parse::<f64>().unwrap(), quantity);
    assert!(!formatted.ends_with(".0"));
    let described = original.describe();
    assert!(
        described.starts_with("#88 (") && described.contains(&format_quantity(original.remaining))
    );
    let response = bounded(not_placed(
        ACCOUNT,
        "ref",
        &"x".repeat(prng.below(8_000) as usize),
    ));
    assert!(response.message.chars().count() <= MAX_MESSAGE_CHARS);
    assert_eq!(response.status.as_str(), "rejected");

    // Only this client's working orders can be cancelled.
    let orders: Vec<WorkingOrder> = (0..4)
        .map(|index| random_order(prng, 40 + index, true, &groups))
        .collect();
    let id = 40 + prng.below(6) as i32;
    let found = own_working_order(&orders, CLIENT_ID, id);
    assert_eq!(
        found.map(|order| order.order_id),
        orders
            .iter()
            .find(|order| order.client_id == CLIENT_ID && order.order_id == id)
            .map(|order| order.order_id)
    );

    // Cancelled orders are matched by id while open, by permanent id once completed.
    let open: Vec<OrderData> = orders
        .iter()
        .filter_map(|order| {
            if !prng.coin() {
                return None;
            }
            let status = prng
                .pick(&[OrderStatusKind::Submitted, OrderStatusKind::Cancelled])
                .clone();
            Some(open_order(order, status, 0.0))
        })
        .collect();
    let completed: Vec<OrderData> = orders
        .iter()
        .filter_map(|order| {
            if !prng.coin() {
                return None;
            }
            let mut done = open_order(
                order,
                prng.pick(&[OrderStatusKind::Filled, OrderStatusKind::Cancelled])
                    .clone(),
                if prng.coin() { 1.0 } else { 0.0 },
            );
            done.order_id = -1;
            Some(done)
        })
        .collect();
    let check = check_cancelled(
        &orders,
        &ProviderOrders {
            open: open.clone(),
            completed: completed.clone(),
        },
    );
    for order in &orders {
        let still = open.iter().any(|report| {
            report.order_id == order.order_id
                && report.order.client_id == order.client_id
                && report.order_state.status == OrderStatusKind::Submitted
        });
        let filled = completed.iter().any(|done| {
            done.order.perm_id == order.perm_id
                && (done.order_state.status == OrderStatusKind::Filled
                    || done.order.filled_quantity > 0.0)
        });
        assert_eq!(check.still_open.contains(&order.order_id), still);
        assert_eq!(check.filled.contains(&order.order_id), filled);
    }
}

type CopyItem = Result<SubscriptionItem<PlaceOrder>, ibapi::Error>;

fn notice(code: i32, message: &str) -> ibapi::Notice {
    ibapi::Notice {
        request_id: None,
        code,
        message: message.to_string(),
        error_time: None,
        advanced_order_reject_json: String::new(),
    }
}

fn copies_count_only_once_confirmed(prng: &mut Prng) {
    const COPY: i32 = 200;
    let mut items: Vec<CopyItem> = Vec::new();
    // The model reads the stream as the documented rules say.
    let mut expected: Option<&'static str> = None;
    let mut needs_read = false;
    let mut ended = false;
    for _ in 0..prng.below(5) {
        if expected.is_some() || ended {
            break;
        }
        match prng.below(8) {
            0 => items.push(Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
                ibapi::orders::OrderStatus {
                    order_id: 999,
                    status: OrderStatusKind::Cancelled,
                    ..Default::default()
                },
            )))),
            1 => {
                let (status, filled) = prng
                    .pick(&[
                        (OrderStatusKind::PendingSubmit, 0.0),
                        (OrderStatusKind::PreSubmitted, 0.0),
                        (OrderStatusKind::Submitted, 0.0),
                        (OrderStatusKind::Submitted, 3.0),
                        (OrderStatusKind::Filled, 10.0),
                        (OrderStatusKind::Inactive, 0.0),
                    ])
                    .clone();
                expected = match (&status, filled > 0.0) {
                    (_, true) | (OrderStatusKind::Filled, _) => Some("filled"),
                    (OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted, _) => {
                        Some("working")
                    }
                    (OrderStatusKind::Inactive, _) => Some("rejected"),
                    _ => None,
                };
                items.push(Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
                    ibapi::orders::OrderStatus {
                        order_id: COPY,
                        status,
                        filled,
                        ..Default::default()
                    },
                ))));
            }
            2 => {
                items.push(Err(ibapi::Error::Notice(notice(201, "Order rejected"))));
                expected = Some("rejected");
            }
            3 => {
                items.push(Err(ibapi::Error::Notice(notice(10_999, "Something else"))));
                expected = Some("unknown");
            }
            4 => items.push(Ok(SubscriptionItem::Notice(notice(10_999, "A notice")))),
            5 => {
                items.push(Ok(SubscriptionItem::Notice(notice(
                    399,
                    "Order Message:\nSELL 10 SPY\nWarning: held until the open",
                ))));
                needs_read = true;
            }
            6 => {
                items.push(Err(ibapi::Error::Notice(notice(
                    399,
                    "Order Message:\nSELL 10 SPY\nWarning: held until the open",
                ))));
                needs_read = true;
                ended = true;
            }
            _ => {
                items.push(Err(ibapi::Error::ConnectionReset));
                expected = Some("unknown");
            }
        }
    }
    let listed = prng
        .pick(&[
            None,
            Some((OrderStatusKind::PreSubmitted, 0.0)),
            Some((OrderStatusKind::Submitted, 2.0)),
            Some((OrderStatusKind::Cancelled, 0.0)),
            Some((OrderStatusKind::PendingSubmit, 0.0)),
        ])
        .clone();
    let keep_open = prng.coin();
    let outcome = tws::run_local(|| async {
        let deadline = Instant::now() + Duration::from_millis(prng.between(500, 3_500));
        let read = || {
            let listed = listed.clone();
            async move {
                Ok(listed
                    .into_iter()
                    .map(|(status, filled)| {
                        let mut order = random_order(&mut Prng::from_seed(1), COPY, true, &[]);
                        order.order_id = COPY;
                        open_order(&order, status, filled)
                    })
                    .collect())
            }
        };
        let stream = futures::stream::iter(items);
        let outcome = if keep_open {
            confirm_copy(
                stream.chain(futures::stream::pending()),
                COPY,
                deadline,
                read,
            )
            .await
        } else {
            confirm_copy(stream, COPY, deadline, read).await
        };
        assert!(
            Instant::now() <= deadline + Duration::from_millis(30),
            "the copy kept its deadline"
        );
        outcome
    });
    let read_back = || match &listed {
        Some((_, filled)) if *filled > 0.0 => "filled",
        Some((OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted, _)) => "working",
        Some((OrderStatusKind::Cancelled, _)) => "rejected",
        _ => "unknown",
    };
    let want = match expected {
        Some(outcome) => outcome,
        None if needs_read => read_back(),
        None => "unknown",
    };
    let got = match outcome {
        CopyOutcome::Working => "working",
        CopyOutcome::Filled => "filled",
        CopyOutcome::Rejected(_) => "rejected",
        CopyOutcome::Unknown(_) => "unknown",
    };
    assert_eq!(
        got, want,
        "stream read needs_read={needs_read} listed={listed:?}"
    );
}

/// A fake Gateway holding a position in SPY and some of its exits.
async fn session_fake(prng: &mut Prng) -> (Tws, f64) {
    let mut script = Script::calm(&[ACCOUNT]);
    let weight = |prng: &mut Prng| *prng.pick(&[0, 0, 1, 3]);
    script.fates = [
        6,
        weight(prng),
        weight(prng),
        weight(prng),
        weight(prng),
        weight(prng),
        weight(prng),
        weight(prng),
    ];
    script.cancel_fates = [6, weight(prng), weight(prng), weight(prng)];
    if prng.coin() {
        script.delay_per_mille = prng.between(50, 400) as u32;
        script.max_delay = Duration::from_millis(*prng.pick(&[100, 800, 3_000]));
    }
    script.duplicate_per_mille = *prng.pick(&[0, 300]);
    let fake = Tws::start(prng, script).await;
    let position = *prng.pick(&[10.0, 10.0, 20.0, -10.0]);
    {
        let mut book = fake.book();
        book.instruments
            .push(Instrument::stock(CONTRACT_ID, "SPY", 26));
        book.market_rules.insert(26, vec![(0.0, 0.01)]);
        book.set_position(ACCOUNT, CONTRACT_ID, position, 640.0);
        let closing = if position > 0.0 { "SELL" } else { "BUY" };
        let groups = [
            format!("oca-{}", customer_order_id(prng)),
            format!("oca-{}", customer_order_id(prng)),
        ];
        for index in 0..prng.between(1, 4) {
            let order_type = *prng.pick(&["LMT", "STP", "STP LMT"]);
            let grouped = prng.chance(2, 3);
            let own = prng.chance(9, 10);
            let price = 600.0 + prng.below(100) as f64;
            book.seed_order(BookOrder {
                client_id: if own { CLIENT_ID } else { OTHER_CLIENT_ID },
                order_id: 80 + index as i32,
                perm_id: 0,
                conid: CONTRACT_ID,
                action: closing.to_string(),
                quantity: *prng.pick(&[position.abs(), position.abs() / 2.0, 3.0]),
                filled: 0.0,
                order_type: order_type.to_string(),
                limit_price: matches!(order_type, "LMT" | "STP LMT").then_some(price),
                aux_price: matches!(order_type, "STP" | "STP LMT").then_some(price - 1.0),
                tif: "GTC".to_string(),
                account: ACCOUNT.to_string(),
                order_ref: customer_order_id(prng),
                oca_group: if grouped {
                    prng.pick(&groups).clone()
                } else {
                    String::new()
                },
                oca_type: if grouped { 2 } else { 0 },
                parent_id: 0,
                outside_rth: prng.coin(),
                trailing_percent: None,
                limit_offset: None,
                cash_qty: None,
                algo_strategy: String::new(),
                algo_params: Vec::new(),
                transmit: true,
                transmitted: true,
                status: (*prng.pick(&["Submitted", "PreSubmitted"])).to_string(),
            });
        }
    }
    (fake, position)
}

fn sessions_keep_every_exit_linked(prng: &mut Prng) {
    tws::run(|| async {
        let (fake, position) = session_fake(prng).await;
        let client = Arc::new(
            tws::drive(Client::connect(&fake.address.to_string(), CLIENT_ID))
                .await
                .expect("connect to the fake Gateway"),
        );
        let snapshots = Mutex::new(());
        let open = tws::drive(collect_order_snapshot(
            &client,
            super::super::OrderSnapshot::AllOpen,
        ))
        .await
        .expect("open orders");
        let book = ExitBook::new(
            working_orders(&open, ACCOUNT),
            CONTRACT_ID,
            position,
            CLIENT_ID,
        );
        let first_order_id = 200;
        let budget = if prng.chance(1, 5) {
            Duration::from_secs(prng.between(2, 6))
        } else {
            LINKED_EXIT_BUDGET
        };
        let from = fake.book().received.len();
        let session = LinkedSession::new(&client, ACCOUNT, CLIENT_ID, &snapshots, budget);
        let cancelling = prng.coin();
        if cancelling {
            let own: Vec<i32> = book
                .orders
                .iter()
                .filter(|order| order.client_id == CLIENT_ID)
                .map(|order| order.order_id)
                .collect();
            let Some(target) = own.first().copied() else {
                return;
            };
            let Ok(CancelPlan::Relink { group, relink }) = plan_cancel(&book, target, "oca-fresh")
            else {
                return;
            };
            let response = tws::drive(session.cancel_keeping_siblings(
                &book,
                target,
                &group,
                &relink,
                first_order_id,
            ))
            .await;
            let state = fake.book();
            let events = &state.received[from..];
            check_copies_before_cancels(events, &relink, Some(target), first_order_id);
            let target_working = state
                .working()
                .any(|order| order.client_id == CLIENT_ID && order.order_id == target);
            match response.status.as_str() {
                "cancelled" => {
                    assert!(!target_working, "reported cancelled: {response:?}");
                    if !response.message.contains("Warning") {
                        for sibling in &relink {
                            assert!(
                                state
                                    .by_ref(&sibling.order.order_ref)
                                    .any(BookOrder::working)
                                    || state
                                        .by_ref(&sibling.order.order_ref)
                                        .any(|order| order.filled > 0.0),
                                "sibling {} was lost: {response:?}",
                                sibling.order_id
                            );
                        }
                    }
                }
                "rejected" => {
                    if response.message.contains("was not cancelled") {
                        assert!(
                            !events.iter().any(
                                |event| matches!(event, Received::Cancel(_, id) if *id == target)
                            ),
                            "the target was cancelled anyway: {response:?}"
                        );
                    }
                }
                "filled" | "indeterminate" => {}
                other => panic!("unexpected status {other}"),
            }
            assert!(response.message.chars().count() <= MAX_MESSAGE_CHARS);
            return;
        }
        let order_type = *prng.pick(&[OrderType::Limit, OrderType::StopMarket]);
        let mut request = valid_request(
            prng,
            Shape {
                order_type,
                kind: InstrumentKind::Stock,
                reduce_only: true,
                protected: false,
            },
            &CONTRACT_ID.to_string(),
            ACCOUNT,
            650.0,
            0.01,
        );
        request.side = if position > 0.0 { "sell" } else { "buy" }.to_string();
        request.quantity = Some(*prng.pick(&[position.abs(), position.abs() * 2.0, 1.0]));
        let fresh = format!("oca-{}", request.customer_order_id);
        let Ok(plan) = plan_new_exit(
            &book,
            request.side == "sell",
            request.quantity.unwrap(),
            &fresh,
        ) else {
            return;
        };
        let relinked = plan.relink.clone();
        let group = plan.group.clone();
        let quantity = plan.quantity;
        let response =
            tws::drive(session.submit_exit(&spy(), &request, plan, first_order_id)).await;
        let state = fake.book();
        let events = &state.received[from..];
        check_copies_before_cancels(events, &relinked, None, first_order_id);
        let exit_places: Vec<&BookOrder> = events
            .iter()
            .filter_map(|event| match event {
                Received::Place(order, false) if order.order_ref == request.customer_order_id => {
                    Some(order.as_ref())
                }
                _ => None,
            })
            .collect();
        assert!(exit_places.len() <= 1, "the exit was sent twice");
        if let Some(exit) = exit_places.first() {
            assert_eq!(exit.oca_group, group);
            assert_eq!(exit.quantity, quantity);
            assert_eq!(exit.oca_type, 2);
            assert_eq!(exit.order_id, first_order_id + relinked.len() as i32);
            let exit_at = events
                .iter()
                .position(|event| matches!(event, Received::Place(order, false) if order.order_ref == request.customer_order_id))
                .unwrap();
            assert!(
                events[exit_at..]
                    .iter()
                    .all(|event| !matches!(event, Received::Cancel(_, id) if relinked.iter().any(|original| original.order_id == *id))),
                "an original was cancelled after the exit: {events:?}"
            );
        }
        // An original is only ever cancelled once its copy works.
        let group_filled = state
            .orders
            .iter()
            .any(|order| order.oca_group == group && order.filled > 0.0);
        for original in &relinked {
            let cancelled = events
                .iter()
                .any(|event| matches!(event, Received::Cancel(_, id) if *id == original.order_id));
            if cancelled && !group_filled {
                assert!(
                    state
                        .orders
                        .iter()
                        .any(|copy| copy.order_id >= first_order_id
                            && copy.order_ref == original.order.order_ref
                            && (copy.working() || copy.filled > 0.0)),
                    "original #{} was cancelled without a working copy: {response:?}",
                    original.order_id
                );
            }
        }
        if response.message.contains("filled the re-placed copy") {
            assert!(exit_places.is_empty(), "a filled copy places no exit");
        }
        if response.message.contains("left as they were") {
            assert!(
                events
                    .iter()
                    .all(|event| !matches!(event, Received::Cancel(..))),
                "the earlier exits were touched: {events:?}"
            );
        }
        if response.message.contains("copies were cancelled again") {
            for copy in 0..relinked.len() as i32 {
                assert!(
                    !state.working().any(|order| order.client_id == CLIENT_ID
                        && order.order_id == first_order_id + copy),
                    "a rolled-back copy still works"
                );
            }
        }
        if response.ok {
            assert!(!exit_places.is_empty());
            let exposure = state_exposure(&state, position);
            assert!(
                exposure <= state.position(ACCOUNT, CONTRACT_ID).abs() + 1e-9,
                "exits could close {exposure}: {response:?} {:?}",
                state.orders
            );
            let linked = response.exit.as_ref().expect("linked exit details");
            assert_eq!(linked.oca_group, group);
            assert_eq!(linked.relinked.len(), relinked.len());
        } else if exit_places.is_empty() {
            assert_ne!(response.status.as_str(), "resting");
        }
        assert!(response.message.chars().count() <= MAX_MESSAGE_CHARS);
    });
}

/// Copies come first: an original is cancelled only after a copy with its reference
/// was placed, a cancellation target only after every copy, and copies (ids from
/// `first_copy`) are cancelled only to roll them back.
fn check_copies_before_cancels(
    events: &[Received],
    relink: &[WorkingOrder],
    target: Option<i32>,
    first_copy: i32,
) {
    for (at, event) in events.iter().enumerate() {
        let Received::Cancel(client_id, order_id) = event else {
            continue;
        };
        assert_eq!(
            *client_id, CLIENT_ID,
            "only this client's orders are cancelled"
        );
        if *order_id >= first_copy {
            continue;
        }
        if Some(*order_id) == target {
            assert!(
                events[at..]
                    .iter()
                    .all(|later| !matches!(later, Received::Place(_, false))),
                "a copy was placed after the target was cancelled: {events:?}"
            );
            continue;
        }
        let original = relink
            .iter()
            .find(|original| original.order_id == *order_id)
            .unwrap_or_else(|| panic!("#{order_id} is neither an original nor a copy: {events:?}"));
        assert!(
            events[..at].iter().any(|earlier| matches!(
                earlier,
                Received::Place(copy, false) if copy.order_ref == original.order.order_ref && copy.order_id >= first_copy
            )),
            "original #{order_id} was cancelled before its copy was placed: {events:?}"
        );
    }
}

fn state_exposure(state: &tws::Book, position: f64) -> f64 {
    let working: Vec<&BookOrder> = state
        .working()
        .filter(|order| order.account == ACCOUNT && order.conid == CONTRACT_ID)
        .filter(|order| (order.action == "SELL") == (position > 0.0))
        .collect();
    let orders: Vec<(i32, String, OcaType, f64)> = working
        .iter()
        .map(|order| {
            (
                order.client_id,
                order.oca_group.clone(),
                OcaType::from(order.oca_type as i32),
                order.remaining(),
            )
        })
        .collect();
    model_exposure(&orders)
}
