//! Simulations of order-message classification and order outcome recovery.
//!
//! Outcome scenarios script one submitted order's IBKR event stream under paused Tokio
//! time: status, open-order and execution events for this order and for others (what-if
//! echoes included), non-fatal and stream-ending notices with every documented
//! follow-up, rejection and unknown code and realistic provider text, transport errors,
//! a clean end or a stall past the acknowledgement deadline. When the stream leaves the
//! outcome open, scripted snapshot reads (failing, missing the order, listing it open or
//! completed, for this account or a blank one, with stale working states after a
//! cancellation) answer the follow-up.
//!
//! An independent model written from the module's rules predicts the response: which
//! event or note decides, whether a working status after `202` is ignored, which
//! snapshot settles and when (the follow-up's backoff and budget), the completed-order
//! reason, and the exact message with its provider notes (labels, de-duplication, the
//! three-note cap). The real `single_order_outcome` must agree for every scenario.
//!
//! Text scenarios check message classification and single-line normalization against
//! the same rules on adversarial text.

pub(crate) mod arrival;

use super::{
    EXECUTED_STILL_LISTED_WORKING, MAX_NOTES_PER_MESSAGE, OrderMessage, OutcomeDeadlines,
    ProviderNote, ProviderOrders, STILL_LISTED_WORKING, SubmittedOrder, annotated_message,
    classify_order_message, completed_reason, describe_notes, may_be_working, provider_text,
    single_line, single_order_outcome, snapshot_status_event,
};
use crate::contract::{OrderResponse, PROTOCOL_VERSION};
use crate::gateway::GatewayError;
use crate::sim_harness::{Prng, Simulation};
use futures::StreamExt;
use ibapi::Notice;
use ibapi::orders::{
    CommissionReport, Execution, ExecutionData, Order, OrderData, OrderState, OrderStatus,
    OrderStatusKind, PlaceOrder,
};
use ibapi::prelude::SubscriptionItem;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::order_messages::outcome_matches_reference_model",
        outcome_matches_reference_model,
    )
    .seeds(768),
    Simulation::new(
        "gateway::order_messages::text_normalizes_like_the_rules",
        text_normalizes_like_the_rules,
    )
    .seeds(256),
];

const OWN: i32 = 41;
const ACCOUNT: &str = "U1234567";
const REFERENCE: &str = "sunk-0f8b6f1e";
const FOLLOW_UP: [i32; 5] = [202, 399, 404, 2109, 2137];
const REJECTION: [i32; 5] = [110, 200, 201, 203, 434];
const UNKNOWN: [i32; 4] = [2100, 10148, 321, 162];

fn statuses() -> Vec<OrderStatusKind> {
    vec![
        OrderStatusKind::ApiPending,
        OrderStatusKind::PendingSubmit,
        OrderStatusKind::PendingCancel,
        OrderStatusKind::PreSubmitted,
        OrderStatusKind::Submitted,
        OrderStatusKind::ApiCancelled,
        OrderStatusKind::Cancelled,
        OrderStatusKind::Filled,
        OrderStatusKind::Inactive,
        OrderStatusKind::Unknown("Mystery".to_owned()),
    ]
}

fn terminal(status: &OrderStatusKind) -> bool {
    matches!(
        status,
        OrderStatusKind::Filled
            | OrderStatusKind::Cancelled
            | OrderStatusKind::ApiCancelled
            | OrderStatusKind::Inactive
    )
}

fn rejected_kind(status: &OrderStatusKind) -> bool {
    matches!(
        status,
        OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled | OrderStatusKind::Inactive
    )
}

fn provider_message(prng: &mut Prng, code: i32) -> String {
    match prng.below(6) {
        0 => "Order Message:\nSELL 130 SPY ARCA\nWarning: Your order will not be placed at the exchange until 2026-10-01 09:30:00 US/Eastern.".to_owned(),
        1 => "Order cancelled - Reason:".to_owned(),
        2 => format!("Order rejected - Reason: code {code}  \n spans lines."),
        3 => "x".repeat(prng.between(380, 450) as usize),
        4 => format!("  Shares\tnot available {code}...  "),
        _ => prng.text(30),
    }
}

/// One scripted event, materialized on demand because `ibapi::Error` is not `Clone`.
#[derive(Clone, Debug)]
enum Scripted {
    Status {
        order_id: i32,
        status: OrderStatusKind,
        filled: f64,
        remaining: f64,
    },
    Open {
        order_id: i32,
        what_if: bool,
        status: OrderStatusKind,
    },
    Execution {
        order_id: i32,
    },
    Commission,
    Notice {
        code: i32,
        message: String,
        ends: bool,
    },
    Failure(String),
}

impl Scripted {
    fn materialize(&self) -> Result<SubscriptionItem<PlaceOrder>, ibapi::Error> {
        let notice = |code: i32, message: &str| Notice {
            request_id: Some(OWN),
            code,
            message: message.to_owned(),
            error_time: None,
            advanced_order_reject_json: String::new(),
        };
        match self {
            Self::Status {
                order_id,
                status,
                filled,
                remaining,
            } => Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(
                OrderStatus {
                    order_id: *order_id,
                    status: status.clone(),
                    filled: *filled,
                    remaining: *remaining,
                    ..Default::default()
                },
            ))),
            Self::Open {
                order_id,
                what_if,
                status,
            } => Ok(SubscriptionItem::Data(PlaceOrder::OpenOrder(OrderData {
                order_id: *order_id,
                order: Order {
                    what_if: *what_if,
                    order_ref: REFERENCE.to_owned(),
                    ..Default::default()
                },
                order_state: OrderState {
                    status: status.clone(),
                    ..Default::default()
                },
                ..Default::default()
            }))),
            Self::Execution { order_id } => Ok(SubscriptionItem::Data(PlaceOrder::ExecutionData(
                ExecutionData {
                    execution: Execution {
                        order_id: *order_id,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ))),
            Self::Commission => Ok(SubscriptionItem::Data(PlaceOrder::CommissionReport(
                CommissionReport::default(),
            ))),
            Self::Notice {
                code,
                message,
                ends: false,
            } => Ok(SubscriptionItem::Notice(notice(*code, message))),
            Self::Notice {
                code,
                message,
                ends: true,
            } => Err(ibapi::Error::Notice(notice(*code, message))),
            Self::Failure(text) => Err(ibapi::Error::Simple(text.clone())),
        }
    }
}

fn random_event(prng: &mut Prng) -> Scripted {
    let order_id = if prng.chance(4, 5) {
        OWN
    } else {
        *prng.pick(&[OWN - 1, OWN + 7])
    };
    let status = prng.pick(&statuses()).clone();
    match prng.weighted(&[6, 3, 1, 1, 6, 1]) {
        0 => {
            let total = prng.between(1, 100) as f64;
            let filled = match prng.below(4) {
                0 => 0.0,
                1 => total,
                2 => -1.0,
                _ => (total / 2.0).floor(),
            };
            let remaining = if prng.chance(1, 5) {
                0.0
            } else {
                total - filled.max(0.0)
            };
            Scripted::Status {
                order_id,
                status,
                filled,
                remaining,
            }
        }
        1 => Scripted::Open {
            order_id,
            what_if: prng.chance(1, 4),
            status,
        },
        2 => Scripted::Execution { order_id },
        3 => Scripted::Commission,
        4 => {
            let code = match prng.weighted(&[6, 2, 2]) {
                0 => *prng.pick(&FOLLOW_UP),
                1 => *prng.pick(&REJECTION),
                _ => *prng.pick(&UNKNOWN),
            };
            Scripted::Notice {
                code,
                message: provider_message(prng, code),
                ends: prng.chance(1, 3),
            }
        }
        _ => Scripted::Failure("socket closed".to_owned()),
    }
}

/// One scripted snapshot read.
#[derive(Clone, Debug)]
enum Read {
    Fails,
    Orders {
        open: Vec<Listed>,
        completed: Vec<Listed>,
    },
}

#[derive(Clone, Debug)]
struct Listed {
    reference: String,
    account: String,
    status: OrderStatusKind,
    filled: f64,
    total: f64,
    completed_status: String,
}

impl Listed {
    fn order(&self) -> OrderData {
        OrderData {
            order_id: 0,
            order: Order {
                order_ref: self.reference.clone(),
                account: self.account.clone(),
                filled_quantity: self.filled,
                total_quantity: self.total,
                ..Default::default()
            },
            order_state: OrderState {
                status: self.status.clone(),
                completed_status: self.completed_status.clone(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn matches(&self) -> bool {
        self.reference == REFERENCE && (self.account.is_empty() || self.account == ACCOUNT)
    }
}

fn random_listed(prng: &mut Prng) -> Listed {
    let total = prng.between(1, 50) as f64;
    Listed {
        reference: if prng.chance(3, 4) {
            REFERENCE.to_owned()
        } else {
            "sunk-other".to_owned()
        },
        account: prng.pick(&[ACCOUNT, "", "U7654321"]).to_string(),
        status: prng.pick(&statuses()).clone(),
        filled: *prng.pick(&[0.0, total, (total / 3.0).floor(), -2.0]),
        total,
        completed_status: prng
            .pick(&[
                "",
                "Cancelled by system:\n margin.",
                "   ",
                "Order rejected - insufficient funds.",
            ])
            .to_string(),
    }
}

fn random_read(prng: &mut Prng) -> Read {
    if prng.chance(1, 5) {
        return Read::Fails;
    }
    Read::Orders {
        open: (0..prng.between(0, 2))
            .map(|_| random_listed(prng))
            .collect(),
        completed: (0..prng.between(0, 2))
            .map(|_| random_listed(prng))
            .collect(),
    }
}

// ---------------------------------------------------------------- reference model

fn model_single_line(raw: &str) -> String {
    let words: Vec<&str> = raw.split_whitespace().collect();
    let mut text = words.join(" ");
    while text.ends_with('.') {
        text.pop();
    }
    let text = text.trim_end().to_owned();
    if text.chars().count() > 400 {
        let kept: String = text.chars().take(400).collect();
        format!("{kept}…")
    } else {
        text
    }
}

fn model_provider_text(raw: &str) -> String {
    let line = model_single_line(raw);
    let text = match line.rfind("Warning:") {
        Some(index) if !line[index + 8..].trim().is_empty() => line[index + 8..].trim().to_owned(),
        _ => line,
    };
    if let Some(rest) = text.strip_suffix("Reason:") {
        let rest = rest.trim_end_matches([' ', '-']);
        if !rest.is_empty() {
            return rest.to_owned();
        }
    }
    text
}

#[derive(Clone, Debug, PartialEq)]
struct ModelNote {
    code: Option<i32>,
    text: String,
}

fn model_annotate(message: &str, ok: bool, notes: &[ModelNote]) -> String {
    let mut sentences: Vec<String> = Vec::new();
    for note in notes {
        let reason = !ok && matches!(note.code, None | Some(202));
        let label = if reason {
            "IBKR reason"
        } else {
            "IBKR warning"
        };
        let sentence = match note.code {
            Some(code) => format!("{label} {code}: {}.", note.text),
            None => format!("{label}: {}.", note.text),
        };
        if !sentences.contains(&sentence) {
            sentences.push(sentence);
        }
    }
    if sentences.is_empty() {
        return message.to_owned();
    }
    let extra = sentences.len().saturating_sub(3);
    sentences.truncate(3);
    if extra > 0 {
        sentences.push(format!("IBKR sent {extra} more messages."));
    }
    format!("{message}. {}", sentences.join(" "))
}

#[derive(Clone, Debug, PartialEq)]
struct Expected {
    ok: bool,
    status: String,
    message: String,
    order_id: Option<String>,
}

fn definitive(ok: bool, status: &str, message: &str) -> Expected {
    Expected {
        ok,
        status: status.to_owned(),
        message: format!("{message} ({OWN})"),
        order_id: Some(OWN.to_string()),
    }
}

fn indeterminate(detail: &str) -> Expected {
    Expected {
        ok: false,
        status: "indeterminate".to_owned(),
        message: format!(
            "IBKR order outcome is unknown: {}. Verify provider state before submitting again",
            model_single_line(detail)
        ),
        order_id: None,
    }
}

/// Instants of the follow-up reads that fit the budget.
fn read_times(budget: Duration) -> Vec<Duration> {
    let mut times = Vec::new();
    let mut delay = Duration::from_millis(150).min(budget / 4);
    let mut at = Duration::ZERO;
    loop {
        at += delay;
        if at >= budget {
            return times;
        }
        times.push(at);
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

struct Scenario {
    events: Vec<(Duration, Scripted)>,
    stalls: bool,
    reads: Vec<Read>,
    deadlines: OutcomeDeadlines,
    changes_on_arrival: bool,
}

/// The documented facts one leg accumulates: whether it filled or executed, how far it
/// was ended (`PendingCancel` < `Cancelling` < `Cancelled` < `Inactive` < `Rejected`) and
/// how far it was acknowledged (`Submitting` < `Working`).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Facts {
    filled: bool,
    executed: bool,
    ended: u8,
    acknowledged: u8,
}

/// The leg states the facts are reported as, strongest first.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Leg {
    #[default]
    Open,
    Submitting,
    Working,
    Executing,
    PendingCancel,
    ExecutedPendingCancel,
    Cancelling,
    Cancelled,
    Inactive,
    Rejected,
    EndedAfterFill,
    Filled,
}

impl Facts {
    fn of(leg: Leg) -> Self {
        let f = |filled, executed, ended, acknowledged| Self {
            filled,
            executed,
            ended,
            acknowledged,
        };
        match leg {
            Leg::Open => f(false, false, 0, 0),
            Leg::Submitting => f(false, false, 0, 1),
            Leg::Working => f(false, false, 0, 2),
            Leg::Executing => f(false, true, 0, 0),
            Leg::PendingCancel => f(false, false, 1, 0),
            Leg::ExecutedPendingCancel => f(false, true, 1, 0),
            Leg::Cancelling => f(false, false, 2, 0),
            Leg::Cancelled => f(false, false, 3, 0),
            Leg::Inactive => f(false, false, 4, 0),
            Leg::Rejected => f(false, false, 5, 0),
            Leg::EndedAfterFill => f(false, true, 2, 0),
            Leg::Filled => f(true, true, 0, 0),
        }
    }

    fn leg(self) -> Leg {
        match self {
            Self { filled: true, .. } => Leg::Filled,
            Self {
                executed: true,
                ended: 0,
                ..
            } => Leg::Executing,
            Self {
                executed: true,
                ended: 1,
                ..
            } => Leg::ExecutedPendingCancel,
            Self { executed: true, .. } => Leg::EndedAfterFill,
            Self { ended: 1, .. } => Leg::PendingCancel,
            Self { ended: 2, .. } => Leg::Cancelling,
            Self { ended: 3, .. } => Leg::Cancelled,
            Self { ended: 4, .. } => Leg::Inactive,
            Self { ended: 5, .. } => Leg::Rejected,
            Self {
                acknowledged: 2, ..
            } => Leg::Working,
            Self {
                acknowledged: 1, ..
            } => Leg::Submitting,
            _ => Leg::Open,
        }
    }
}

/// The join of a leg with one reported state: order-independent and never weaker.
fn join(leg: Leg, event: Leg) -> Leg {
    let (a, b) = (Facts::of(leg), Facts::of(event));
    Facts {
        filled: a.filled || b.filled,
        executed: a.executed || b.executed,
        ended: a.ended.max(b.ended),
        acknowledged: a.acknowledged.max(b.acknowledged),
    }
    .leg()
}

/// What an `orderStatus` reports: a positive fill is an execution on any status, a final
/// status ends the order (after a fill, it ended after the fill), `PendingSubmit` is an
/// acknowledgement and `ApiPending` or an unknown status says nothing.
fn status_fact(status: &OrderStatusKind, filled: f64, remaining: f64) -> Option<Leg> {
    let executed = filled > 0.0;
    let ended = |leg| Some(if executed { Leg::EndedAfterFill } else { leg });
    match status {
        OrderStatusKind::Filled if executed && remaining <= 0.0 => Some(Leg::Filled),
        OrderStatusKind::Filled => Some(Leg::Executing),
        OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled => ended(Leg::Cancelled),
        OrderStatusKind::Inactive => ended(Leg::Inactive),
        OrderStatusKind::PendingCancel if executed => Some(Leg::ExecutedPendingCancel),
        OrderStatusKind::PendingCancel => Some(Leg::PendingCancel),
        _ if executed => Some(Leg::Executing),
        OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted => Some(Leg::Working),
        OrderStatusKind::PendingSubmit => Some(Leg::Submitting),
        _ => None,
    }
}

/// What one scripted stream event reports about this order. An `openOrder` with a final
/// status only says the order is ending; one without quantities never says it filled.
fn event_fact(event: &Scripted) -> Option<Leg> {
    match event {
        Scripted::Status {
            order_id,
            status,
            filled,
            remaining,
        } if *order_id == OWN => status_fact(status, *filled, *remaining),
        Scripted::Open {
            order_id,
            what_if: false,
            status,
        } if *order_id == OWN => match status {
            OrderStatusKind::Cancelled
            | OrderStatusKind::ApiCancelled
            | OrderStatusKind::Inactive => Some(Leg::Cancelling),
            OrderStatusKind::PendingCancel => Some(Leg::PendingCancel),
            OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted => Some(Leg::Working),
            _ => None,
        },
        Scripted::Execution { order_id } if *order_id == OWN => Some(Leg::Executing),
        _ => None,
    }
}

/// The answer a leg state gives, or none while it is unknown.
fn leg_outcome(leg: Leg, rejection: Option<&str>) -> Option<Expected> {
    Some(match leg {
        Leg::Rejected if rejection.is_some() => definitive(
            false,
            "rejected",
            &format!("IBKR rejected the order: {}", rejection.unwrap_or_default()),
        ),
        Leg::Open | Leg::PendingCancel | Leg::Cancelling => return None,
        Leg::Submitting => definitive(true, "accepted", "IBKR order accepted"),
        Leg::Working => definitive(true, "resting", "IBKR order is working"),
        Leg::Executing => definitive(
            true,
            "accepted",
            "IBKR reported an execution without confirming the full fill",
        ),
        Leg::ExecutedPendingCancel => definitive(
            true,
            "accepted",
            "IBKR reported an execution while a cancellation of the order is pending",
        ),
        Leg::EndedAfterFill => definitive(
            true,
            "accepted",
            "IBKR reported a partial execution before the order stopped working",
        ),
        Leg::Filled => definitive(true, "filled", "IBKR order filled"),
        Leg::Inactive => indeterminate(&format!(
            "IBKR reports the order inactive, and TWS can still transmit an inactive order once it is corrected ({OWN})"
        )),
        Leg::Cancelled | Leg::Rejected => {
            definitive(false, "rejected", "IBKR order rejected or cancelled")
        }
    })
}

/// The model's view of one order while its stream is read.
struct Tracked {
    leg: Leg,
    notes: Vec<ModelNote>,
    rejection: Option<String>,
    changes_on_arrival: bool,
}

impl Tracked {
    fn response(&self) -> Option<Expected> {
        leg_outcome(self.leg, self.rejection.as_deref())
    }

    /// A state a queued rejection, execution or final status may still strengthen, or an
    /// acknowledgement of an order IBKR can end as soon as it arrives.
    fn settling(&self) -> bool {
        matches!(
            self.leg,
            Leg::Executing
                | Leg::ExecutedPendingCancel
                | Leg::EndedAfterFill
                | Leg::Cancelled
                | Leg::Inactive
        ) || (self.changes_on_arrival && matches!(self.leg, Leg::Submitting | Leg::Working))
    }

    fn decided(&self) -> Option<Expected> {
        if self.settling() {
            None
        } else {
            self.response()
        }
    }

    fn is_ending(&self) -> bool {
        matches!(
            self.leg,
            Leg::PendingCancel | Leg::ExecutedPendingCancel | Leg::Cancelling
        )
    }

    fn annotated(&self, expected: Expected) -> Expected {
        annotate(expected, &self.notes)
    }

    /// One stream event, answered at once only while the order is undecided when the
    /// event is an unknown message or a failure.
    fn apply(&mut self, event: &Scripted) -> Option<Expected> {
        match event {
            Scripted::Notice {
                code,
                message,
                ends,
            } => {
                if FOLLOW_UP.contains(code) {
                    if *code == 202 {
                        self.leg = join(self.leg, Leg::Cancelling);
                    }
                    self.notes.push(ModelNote {
                        code: Some(*code),
                        text: model_provider_text(message),
                    });
                    return self.decided();
                }
                if REJECTION.contains(code) {
                    self.leg = join(self.leg, Leg::Rejected);
                    self.rejection = Some(format!("[{code}] {}", model_single_line(message)));
                    return self.decided();
                }
                if self.response().is_none() {
                    return Some(indeterminate(&if *ends {
                        format!("the order event stream failed: [{code}] {message}")
                    } else {
                        format!("IBKR returned a post-submission warning: [{code}] {message}")
                    }));
                }
                self.decided()
            }
            Scripted::Failure(text) => {
                if self.response().is_none() {
                    let error = ibapi::Error::Simple(text.clone());
                    return Some(indeterminate(&format!(
                        "the order event stream failed: {error}"
                    )));
                }
                self.decided()
            }
            event => {
                if let Some(fact) = event_fact(event) {
                    self.leg = join(self.leg, fact);
                }
                self.decided()
            }
        }
    }
}

fn model(scenario: &Scenario) -> Expected {
    let mut tracked = Tracked {
        leg: Leg::Open,
        notes: Vec::new(),
        rejection: None,
        changes_on_arrival: scenario.changes_on_arrival,
    };
    let acknowledgement = scenario.deadlines.acknowledgement;
    let mut settle_by: Option<Duration> = None;
    let mut at = Duration::ZERO;
    let mut decided = None;
    let mut timed_out = false;
    let mut ended = true;
    for (delay, event) in &scenario.events {
        at += *delay;
        let deadline = settle_by.map_or(acknowledgement, |by| acknowledgement.min(by));
        if at >= deadline {
            timed_out = true;
            ended = false;
            break;
        }
        let before = tracked.leg;
        if let Some(outcome) = tracked.apply(event) {
            decided = Some(outcome);
            ended = false;
            break;
        }
        settle_by = match settle_by {
            _ if !tracked.settling() => None,
            Some(by) if tracked.leg == before => Some(by),
            _ => Some(at + scenario.deadlines.settle),
        };
    }
    if ended && scenario.stalls {
        timed_out = true;
    }
    if let Some(outcome) = decided {
        return tracked.annotated(outcome);
    }
    let needs_follow_up =
        tracked.is_ending() || (tracked.response().is_none() && !tracked.notes.is_empty());
    let mut read_back = false;
    let mut awaiting_final = false;
    if needs_follow_up {
        read_back = true;
        for (index, _) in read_times(scenario.deadlines.follow_up).iter().enumerate() {
            let read = scenario.reads[index.min(scenario.reads.len() - 1)].clone();
            let Read::Orders { open, completed } = read else {
                continue;
            };
            let matching: Vec<&Listed> = completed
                .iter()
                .chain(&open)
                .filter(|listed| listed.matches())
                .collect();
            let Some(first) = matching.first() else {
                continue;
            };
            let filled = matching
                .iter()
                .map(|listed| listed.filled)
                .fold(first.filled, f64::max);
            let ending =
                tracked.is_ending() || tracked.leg == Leg::EndedAfterFill || awaiting_final;
            if ending && !terminal(&first.status) {
                awaiting_final = true;
                if filled > 0.0 {
                    tracked.leg = join(tracked.leg, Leg::Executing);
                }
                continue;
            }
            let shown = filled.max(0.0);
            let Some(fact) = status_fact(&first.status, shown, (first.total - shown).max(0.0))
            else {
                continue;
            };
            tracked.leg = join(tracked.leg, fact);
            awaiting_final = false;
            if tracked.is_ending() {
                continue;
            }
            let Some(outcome) = tracked.response() else {
                continue;
            };
            let reason_text = model_single_line(&first.completed_status);
            if !outcome.ok && rejected_kind(&first.status) && !reason_text.is_empty() {
                tracked.notes.push(ModelNote {
                    code: None,
                    text: reason_text,
                });
            }
            return tracked.annotated(outcome);
        }
    }
    if awaiting_final {
        return match tracked.response() {
            Some(response) if response.ok => tracked.annotated(Expected {
                message: format!("{EXECUTED_STILL_LISTED_WORKING} ({OWN})"),
                ..response
            }),
            _ => indeterminate(STILL_LISTED_WORKING),
        };
    }
    if let Some(outcome) = tracked.response() {
        return tracked.annotated(outcome);
    }
    let described: Vec<String> = tracked
        .notes
        .iter()
        .map(|note| match note.code {
            Some(code) => format!("[{code}] {}", note.text),
            None => note.text.clone(),
        })
        .collect();
    indeterminate(&match (read_back, described.is_empty()) {
        (true, false) => format!(
            "IBKR sent {} but did not confirm the order state",
            described.join("; ")
        ),
        (true, true) => {
            "IBKR reported the order ending but did not confirm its final state".to_owned()
        }
        (false, _) if timed_out => "the order acknowledgement timed out".to_owned(),
        (false, _) => "the order event stream ended without a definitive state".to_owned(),
    })
}

fn annotate(mut expected: Expected, notes: &[ModelNote]) -> Expected {
    if expected.status != "indeterminate" {
        expected.message = model_annotate(&expected.message, expected.ok, notes);
    }
    expected
}

fn avoid_ties(mut duration: Duration, ties: &[Duration]) -> Duration {
    while ties.contains(&duration) {
        duration += Duration::from_millis(1);
    }
    duration
}

fn outcome_matches_reference_model(prng: &mut Prng) {
    let mut events = Vec::new();
    let mut at = Duration::ZERO;
    let mut instants = Vec::new();
    for _ in 0..prng.between(0, 8) {
        let delay = Duration::from_millis(prng.between(0, 2_500));
        at += delay;
        instants.push(at);
        events.push((delay, random_event(prng)));
    }
    let ends_at = events.iter().position(|(_, event)| {
        matches!(
            event,
            Scripted::Notice { ends: true, .. } | Scripted::Failure(_)
        )
    });
    let mut stalls = prng.chance(1, 3);
    if let Some(index) = ends_at {
        events.truncate(index + 1);
        instants.truncate(index + 1);
        stalls = false;
    }
    let acknowledgement = avoid_ties(Duration::from_millis(prng.between(500, 9_000)), &instants);
    let follow_up = Duration::from_millis(prng.between(200, 4_500));
    let follow_up = avoid_ties(follow_up, &read_times(follow_up + Duration::from_secs(1)));
    let scenario = Scenario {
        events,
        stalls,
        reads: (0..prng.between(1, 6)).map(|_| random_read(prng)).collect(),
        deadlines: OutcomeDeadlines {
            acknowledgement,
            settle: Duration::from_millis(prng.between(0, 3_000)) + Duration::from_micros(500),
            follow_up,
        },
        changes_on_arrival: prng.chance(1, 3),
    };
    let expected = model(&scenario);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime builds");
    let response: OrderResponse = runtime.block_on(async {
        let script = scenario.events.clone();
        let stream = futures::stream::unfold(script.into_iter(), |mut events| async move {
            let (delay, event) = events.next()?;
            tokio::time::sleep(delay).await;
            Some((event.materialize(), events))
        });
        let tail = if scenario.stalls {
            futures::stream::pending().boxed_local()
        } else {
            futures::stream::empty().boxed_local()
        };
        let events = Box::pin(stream.chain(tail));
        let reads = Rc::new(RefCell::new(0usize));
        let read_script = scenario.reads.clone();
        let read = {
            let reads = Rc::clone(&reads);
            move || {
                let index = *reads.borrow();
                *reads.borrow_mut() += 1;
                let read = read_script[index.min(read_script.len() - 1)].clone();
                async move {
                    match read {
                        Read::Fails => Err(GatewayError::Unavailable("socket closed".to_owned())),
                        Read::Orders { open, completed } => Ok(ProviderOrders {
                            open: open.iter().map(Listed::order).collect(),
                            completed: completed.iter().map(Listed::order).collect(),
                        }),
                    }
                }
            }
        };
        single_order_outcome(
            events,
            SubmittedOrder {
                order_id: OWN,
                account: ACCOUNT,
                customer_order_id: REFERENCE,
                quantity: f64::MAX,
                changes_on_arrival: scenario.changes_on_arrival,
            },
            scenario.deadlines,
            read,
        )
        .await
    });
    let actual = Expected {
        ok: response.ok,
        status: response.status.as_str().to_string(),
        message: response.message.clone(),
        order_id: response.order_id.clone(),
    };
    assert_eq!(actual, expected, "{:#?}", scenario.events);
    assert_eq!(response.version, PROTOCOL_VERSION);
    assert_eq!(response.account_ref.as_deref(), Some(ACCOUNT));
    assert_eq!(response.customer_order_id.as_deref(), Some(REFERENCE));
    assert!(response.protection.is_none() && response.exit.is_none());
}

fn text_normalizes_like_the_rules(prng: &mut Prng) {
    for _ in 0..8 {
        let code = *prng.pick(&[
            202, 399, 404, 2109, 2137, 110, 200, 201, 203, 434, 2100, 1, 0,
        ]);
        let message = provider_message(prng, code);
        assert_eq!(single_line(&message), model_single_line(&message));
        assert_eq!(provider_text(&message), model_provider_text(&message));
        let classified = classify_order_message(code, &message);
        if FOLLOW_UP.contains(&code) {
            assert_eq!(
                classified,
                OrderMessage::FollowUp(ProviderNote {
                    code: Some(code),
                    text: model_provider_text(&message)
                })
            );
        } else if REJECTION.contains(&code) {
            assert_eq!(
                classified,
                OrderMessage::Rejected(model_single_line(&message))
            );
        } else {
            assert_eq!(classified, OrderMessage::Unknown);
        }
    }
    let notes: Vec<ProviderNote> = (0..prng.between(0, 7))
        .map(|_| ProviderNote {
            code: *prng.pick(&[None, Some(202), Some(399), Some(2109)]),
            text: prng
                .pick(&["held until open", "margin", "located"])
                .to_string(),
        })
        .collect();
    let model_notes: Vec<ModelNote> = notes
        .iter()
        .map(|note| ModelNote {
            code: note.code,
            text: note.text.clone(),
        })
        .collect();
    let ok = prng.coin();
    assert_eq!(
        annotated_message("Base (41)", ok, &notes),
        model_annotate("Base (41)", ok, &model_notes)
    );
    const { assert!(MAX_NOTES_PER_MESSAGE == 3) };
    let description = describe_notes(&notes);
    assert_eq!(
        description.matches("; ").count(),
        notes.len().saturating_sub(1)
    );
    for status in statuses() {
        assert_eq!(may_be_working(&status), !terminal(&status));
        let listed = Listed {
            reference: REFERENCE.to_owned(),
            account: ACCOUNT.to_owned(),
            status: status.clone(),
            filled: prng.between(0, 10) as f64,
            total: 10.0,
            completed_status: "Cancelled by system.".to_owned(),
        };
        let order = listed.order();
        let PlaceOrder::OrderStatus(rebuilt) = snapshot_status_event(OWN, &order) else {
            panic!("a snapshot becomes a status event");
        };
        assert_eq!(rebuilt.status, status);
        assert_eq!(rebuilt.remaining, 10.0 - listed.filled);
        assert_eq!(completed_reason(&order).is_some(), rejected_kind(&status));
    }
}
