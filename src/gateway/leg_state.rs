//! Lifecycle of one submitted IBKR order: a plain order or one bracket leg.
//!
//! TWS reports an order through four kinds of message on its `place_order`
//! stream: `openOrder`, `orderStatus`, `execDetails` and order-bound errors
//! (rejections such as 201, the cancellation confirmation 202, informational
//! codes such as 399). Their relative order is not guaranteed:
//!
//! - TWS repeats `openOrder`/`orderStatus` for one change, so a status can
//!   arrive again after a later one (for example `Submitted` after `Filled`).
//! - `execDetails` and `orderStatus` for one fill arrive in either order, and
//!   other frames can land between an execution and its commission report
//!   (`ibapi` docs, "Correlating Commissions with Executions"; apply updates
//!   idempotently).
//! - A 202 arrives as a notice that leaves the stream open; a fill that raced
//!   the cancellation can still be reported after it.
//!
//! [`LegState::after`] is therefore a join: every state is a set of facts
//! (fully filled, executed, how far the order has ended, how far it was
//! acknowledged), an event adds facts, and the state reports the strongest
//! ones. The result does not depend on the order events arrive in, a fact
//! once seen is never lost, and a working report never outranks one that the
//! order stopped working. Ending ranks `PendingCancel` < `Cancelling` <
//! `Cancelled` < `Inactive` < `Rejected`; acknowledgement ranks `Open` <
//! `Submitting` < `Working`; any execution outranks both, and a complete fill
//! outranks all.
//!
//! `Inactive` is absorbing for one submission. IBKR documents it as
//! "received but no longer active because it was rejected or cancelled", yet
//! TWS keeps an inactive order and can transmit it again once corrected (for
//! example after a margin or precaution hold is cleared). Within one submit
//! a later working report is not trusted to revive it: a bracket child that
//! went inactive is not protecting the position, and a parent or plain order
//! that went inactive without a fill is `indeterminate`, never `rejected`, so
//! the caller verifies IBKR before submitting the order again.
//!
//! An order IBKR is ending without having reported its final quantities (a
//! 202, or an `openOrder` with a final status) is `Cancelling`: it no longer
//! works and only a final `orderStatus` or an execution settles it.
//!
//! `PendingCancel` is weaker: the cancellation was requested, not confirmed,
//! so the order can still fill. Without an execution it is `PendingCancel`,
//! read back like `Cancelling`; with one it is `ExecutedPendingCancel`, an
//! accepted order that has not stopped working, so a bracket's children stay
//! `pending` until a final status or a read-back shows the parent stopped.

use crate::contract::{OrderOutcomeStatus, ProtectionStatus};
use ibapi::orders::{OrderStatusKind, PlaceOrder};

/// Tolerance when comparing an execution's cumulative quantity with the
/// order's quantity, both decimal quantities carried as `f64`.
const FILL_EPSILON: f64 = 1e-9;

/// The order's current total quantity as IBKR last reported it while the
/// order was live: `filled + remaining` of an `orderStatus` (or a read-back
/// entry rebuilt as one) that is not final.
///
/// IBKR changes an order's size after submission when an OCA group of type 2
/// reduces it by a sibling's fill (a take profit filling 4 of 10 leaves the
/// stop for 6), so an execution completes the order at the reduced size.
/// Final statuses are not used: they say nothing about the size left to
/// fill. A status without quantities says nothing either.
///
/// # Arguments
///
/// * `order_id` - Order the leg tracks; events for other orders are ignored.
/// * `event` - One provider event.
///
/// # Returns
///
/// The reported total, or none when the event does not report one.
pub(super) fn reported_total(order_id: i32, event: &PlaceOrder) -> Option<f64> {
    match event {
        PlaceOrder::OrderStatus(status)
            if status.order_id == order_id && !status.status.is_terminal() =>
        {
            let total = status.filled.max(0.0) + status.remaining.max(0.0);
            (total.is_finite() && total > 0.0).then_some(total)
        }
        _ => None,
    }
}

/// An order's size and how much of it IBKR executed, as its reports show.
///
/// A share-sized order's size only ever shrinks within one submission: an
/// OCA group reduces it, and a repeated `orderStatus` from before the
/// reduction must not raise it back. An order submitted without a share
/// quantity (a cash quantity order) can grow as the price moves, so its size
/// is the largest total IBKR reports and it never completes early. The
/// size never grows for a share-sized order, which assumes IBKR reports an
/// attached child at its full size rather than growing it with the parent's
/// partial fills; if it did, a child could be reported filled early, the
/// safe direction for protection. The
/// executed quantity is the largest `execDetails` cumulative quantity seen.
/// The order is complete once a known size is reached, whichever of the
/// reduction and the execution arrived first.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct LegFill {
    size: f64,
    executed: f64,
    cash: bool,
}

impl LegFill {
    /// Start from the quantity the order was submitted for.
    pub(super) fn new(submitted: f64) -> Self {
        let size = if submitted.is_finite() {
            submitted.max(0.0)
        } else {
            0.0
        };
        Self {
            size,
            executed: 0.0,
            cash: size == 0.0,
        }
    }

    /// The order's size as far as IBKR reported it, or the submitted
    /// quantity.
    pub(super) fn size(self) -> f64 {
        self.size
    }

    /// Take the size and cumulative execution one event reports.
    ///
    /// # Arguments
    ///
    /// * `order_id` - Order the leg tracks; events for other orders are ignored.
    /// * `event` - One provider event.
    ///
    /// # Returns
    ///
    /// Whether the event changed the size or the executed quantity and the
    /// order is now executed completely, so the caller folds
    /// [`LegEvent::Filled`].
    pub(super) fn observe(&mut self, order_id: i32, event: &PlaceOrder) -> bool {
        let before = *self;
        if let Some(total) = reported_total(order_id, event) {
            self.size = if self.cash {
                self.size.max(total)
            } else if self.size > 0.0 {
                self.size.min(total)
            } else {
                total
            };
        }
        if let PlaceOrder::ExecutionData(execution) = event
            && execution.execution.order_id == order_id
            && execution.execution.cumulative_quantity.is_finite()
        {
            self.executed = self.executed.max(execution.execution.cumulative_quantity);
        }
        *self != before && self.complete()
    }

    fn complete(self) -> bool {
        self.size > 0.0 && self.executed >= self.size - FILL_EPSILON
    }
}

/// One provider fact about a submitted order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LegEvent {
    /// `PendingSubmit`: transmitted but not yet acknowledged.
    Submitting,
    /// `PreSubmitted` or `Submitted`: accepted, held or working.
    Working,
    /// An execution, or a fill quantity without a confirmed complete fill.
    Executed,
    /// `Filled` with nothing remaining.
    Filled,
    /// IBKR is ending the order without reporting its final quantities: a
    /// 202 notice, or an `openOrder` with a final status.
    Ending {
        /// IBKR reported an executed quantity.
        executed: bool,
    },
    /// `PendingCancel`: a cancellation was requested and the order can
    /// still fill.
    CancelPending {
        /// IBKR reported an executed quantity.
        executed: bool,
    },
    /// `orderStatus` `Cancelled` or `ApiCancelled`.
    Cancelled {
        /// IBKR reported an executed quantity.
        executed: bool,
    },
    /// `orderStatus` `Inactive`.
    Inactive {
        /// IBKR reported an executed quantity.
        executed: bool,
    },
    /// IBKR rejected the order with a documented rejection code.
    Rejected,
}

impl LegEvent {
    /// Classify one stream event for the order `order_id`.
    ///
    /// Only `orderStatus` carries the quantities that decide how an order
    /// ended, so an `openOrder` with a final status is [`LegEvent::Ending`]
    /// and one with `PendingCancel` is [`LegEvent::CancelPending`] (each with
    /// its `filled_quantity`), and its
    /// `PendingSubmit` is left to the matching `orderStatus`. An `openOrder`
    /// `Filled` whose `filled_quantity` covers the order is [`LegEvent::Filled`];
    /// with less it counts only as an execution, and with none it is left to
    /// `orderStatus`. An `execDetails` whose cumulative quantity reaches the
    /// order's quantity is [`LegEvent::Filled`] too, because IBKR does not
    /// always follow the last execution with a `Filled` status; any other
    /// execution is [`LegEvent::Executed`]. Statuses that say nothing about
    /// the outcome (`ApiPending`, unknown) count only through a positive fill
    /// quantity.
    ///
    /// # Arguments
    ///
    /// * `order_id` - Order the leg tracks; events for other orders are ignored.
    /// * `quantity` - The order's latest known total (see [`reported_total`]),
    ///   or the quantity it was submitted for.
    /// * `event` - One provider event.
    ///
    /// # Returns
    ///
    /// The fact the event reports, if any.
    pub(super) fn from_provider(order_id: i32, quantity: f64, event: &PlaceOrder) -> Option<Self> {
        match event {
            PlaceOrder::OrderStatus(status) if status.order_id == order_id => {
                Self::from_status(&status.status, status.filled, status.remaining)
            }
            PlaceOrder::OpenOrder(order) if order.order_id == order_id && !order.order.what_if => {
                let filled = order.order.filled_quantity;
                let executed = filled > 0.0;
                match order.order_state.status {
                    OrderStatusKind::Cancelled
                    | OrderStatusKind::ApiCancelled
                    | OrderStatusKind::Inactive => Some(Self::Ending { executed }),
                    OrderStatusKind::PendingCancel => Some(Self::CancelPending { executed }),
                    OrderStatusKind::Filled if executed && filled >= order.order.total_quantity => {
                        Some(Self::Filled)
                    }
                    _ if executed => Some(Self::Executed),
                    OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted => {
                        Some(Self::Working)
                    }
                    _ => None,
                }
            }
            PlaceOrder::ExecutionData(execution) if execution.execution.order_id == order_id => {
                let cumulative = execution.execution.cumulative_quantity;
                if quantity > 0.0 && cumulative >= quantity - FILL_EPSILON {
                    Some(Self::Filled)
                } else {
                    Some(Self::Executed)
                }
            }
            _ => None,
        }
    }

    fn from_status(status: &OrderStatusKind, filled: f64, remaining: f64) -> Option<Self> {
        let executed = filled > 0.0;
        match status {
            OrderStatusKind::Filled if executed && remaining <= 0.0 => Some(Self::Filled),
            OrderStatusKind::Filled => Some(Self::Executed),
            OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled => {
                Some(Self::Cancelled { executed })
            }
            OrderStatusKind::Inactive => Some(Self::Inactive { executed }),
            OrderStatusKind::PendingCancel => Some(Self::CancelPending { executed }),
            _ if executed => Some(Self::Executed),
            OrderStatusKind::PreSubmitted | OrderStatusKind::Submitted => Some(Self::Working),
            OrderStatusKind::PendingSubmit => Some(Self::Submitting),
            OrderStatusKind::ApiPending | OrderStatusKind::Unknown(_) => None,
        }
    }

    fn state(self) -> LegState {
        let ended = |executed: bool, state: LegState| {
            if executed {
                LegState::EndedAfterFill
            } else {
                state
            }
        };
        match self {
            Self::Submitting => LegState::Submitting,
            Self::Working => LegState::Working,
            Self::Executed => LegState::Executing,
            Self::Filled => LegState::Filled,
            Self::Ending { executed } => ended(executed, LegState::Cancelling),
            Self::CancelPending { executed: true } => LegState::ExecutedPendingCancel,
            Self::CancelPending { executed: false } => LegState::PendingCancel,
            Self::Cancelled { executed } => ended(executed, LegState::Cancelled),
            Self::Inactive { executed } => ended(executed, LegState::Inactive),
            Self::Rejected => LegState::Rejected,
        }
    }
}

/// Lifecycle state of one submitted order.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum LegState {
    /// Nothing definitive reported yet.
    #[default]
    Open,
    /// IBKR transmitted the order without acknowledging it.
    Submitting,
    /// IBKR accepted the order; it is held or working.
    Working,
    /// IBKR executed part of the order and has not reported it stopped.
    Executing,
    /// A cancellation was requested; the order can still fill.
    PendingCancel,
    /// IBKR executed part of the order and a cancellation of the rest was
    /// requested; the order can still fill.
    ExecutedPendingCancel,
    /// IBKR is ending the order and has not reported its final quantities.
    Cancelling,
    /// IBKR cancelled the order without an execution.
    Cancelled,
    /// IBKR reports the order inactive without an execution.
    Inactive,
    /// IBKR rejected the order.
    Rejected,
    /// IBKR executed part of the order and it stopped working.
    EndedAfterFill,
    /// IBKR filled the order completely.
    Filled,
}

/// How far IBKR has ended an order; a higher rank is the stronger report.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Ended {
    No,
    CancelPending,
    Cancelling,
    Cancelled,
    Inactive,
    Rejected,
}

/// How far IBKR has acknowledged an order; a higher rank is the stronger report.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Acknowledged {
    No,
    Submitting,
    Working,
}

/// The facts a [`LegState`] stands for.
#[derive(Clone, Copy, Debug)]
struct Facts {
    filled: bool,
    executed: bool,
    ended: Ended,
    acknowledged: Acknowledged,
}

impl Facts {
    fn join(self, other: Self) -> Self {
        Self {
            filled: self.filled || other.filled,
            executed: self.executed || other.executed,
            ended: self.ended.max(other.ended),
            acknowledged: self.acknowledged.max(other.acknowledged),
        }
    }

    fn state(self) -> LegState {
        match self {
            Self { filled: true, .. } => LegState::Filled,
            Self {
                executed: true,
                ended: Ended::No,
                ..
            } => LegState::Executing,
            Self {
                executed: true,
                ended: Ended::CancelPending,
                ..
            } => LegState::ExecutedPendingCancel,
            Self { executed: true, .. } => LegState::EndedAfterFill,
            Self {
                ended: Ended::CancelPending,
                ..
            } => LegState::PendingCancel,
            Self {
                ended: Ended::Cancelling,
                ..
            } => LegState::Cancelling,
            Self {
                ended: Ended::Cancelled,
                ..
            } => LegState::Cancelled,
            Self {
                ended: Ended::Inactive,
                ..
            } => LegState::Inactive,
            Self {
                ended: Ended::Rejected,
                ..
            } => LegState::Rejected,
            Self {
                acknowledged: Acknowledged::Working,
                ..
            } => LegState::Working,
            Self {
                acknowledged: Acknowledged::Submitting,
                ..
            } => LegState::Submitting,
            Self { .. } => LegState::Open,
        }
    }
}

impl LegState {
    fn facts(self) -> Facts {
        let facts = |filled, executed, ended, acknowledged| Facts {
            filled,
            executed,
            ended,
            acknowledged,
        };
        match self {
            Self::Open => facts(false, false, Ended::No, Acknowledged::No),
            Self::Submitting => facts(false, false, Ended::No, Acknowledged::Submitting),
            Self::Working => facts(false, false, Ended::No, Acknowledged::Working),
            Self::Executing => facts(false, true, Ended::No, Acknowledged::No),
            Self::PendingCancel => facts(false, false, Ended::CancelPending, Acknowledged::No),
            Self::ExecutedPendingCancel => {
                facts(false, true, Ended::CancelPending, Acknowledged::No)
            }
            Self::Cancelling => facts(false, false, Ended::Cancelling, Acknowledged::No),
            Self::Cancelled => facts(false, false, Ended::Cancelled, Acknowledged::No),
            Self::Inactive => facts(false, false, Ended::Inactive, Acknowledged::No),
            Self::Rejected => facts(false, false, Ended::Rejected, Acknowledged::No),
            Self::EndedAfterFill => facts(false, true, Ended::Cancelling, Acknowledged::No),
            Self::Filled => facts(true, true, Ended::No, Acknowledged::No),
        }
    }

    /// The state after one provider fact.
    ///
    /// # Arguments
    ///
    /// * `event` - The fact IBKR reported.
    ///
    /// # Returns
    ///
    /// The join of this state and the event: the same whatever order the
    /// events arrive in, and unchanged by a stale or weaker report.
    pub(super) fn after(self, event: LegEvent) -> Self {
        self.facts().join(event.state().facts()).state()
    }

    /// The order's outcome when it is a plain order or a bracket parent.
    ///
    /// `PendingSubmit` already counts as accepted. An order IBKR is ending
    /// stays unknown until a final status arrives, and an inactive order
    /// without a fill is `indeterminate`.
    ///
    /// # Returns
    ///
    /// Whether IBKR accepted the order, its normalized status and message, or
    /// none while the outcome is unknown.
    pub(super) fn order_outcome(self) -> Option<(bool, OrderOutcomeStatus, &'static str)> {
        match self {
            Self::Open | Self::PendingCancel | Self::Cancelling => None,
            Self::Submitting => Some((true, OrderOutcomeStatus::Accepted, "IBKR order accepted")),
            Self::Working => Some((true, OrderOutcomeStatus::Resting, "IBKR order is working")),
            Self::Executing => Some((
                true,
                OrderOutcomeStatus::Accepted,
                "IBKR reported an execution without confirming the full fill",
            )),
            Self::ExecutedPendingCancel => Some((
                true,
                OrderOutcomeStatus::Accepted,
                "IBKR reported an execution while a cancellation of the order is pending",
            )),
            Self::EndedAfterFill => Some((
                true,
                OrderOutcomeStatus::Accepted,
                "IBKR reported a partial execution before the order stopped working",
            )),
            Self::Filled => Some((true, OrderOutcomeStatus::Filled, "IBKR order filled")),
            Self::Inactive => Some((
                false,
                OrderOutcomeStatus::Indeterminate,
                "IBKR reports the order inactive, and TWS can still transmit an inactive order once it is corrected",
            )),
            Self::Cancelled | Self::Rejected => Some((
                false,
                OrderOutcomeStatus::Rejected,
                "IBKR order rejected or cancelled",
            )),
        }
    }

    /// Whether a decided outcome can still be strengthened by a message of
    /// another kind reporting the same change, so the caller keeps reading
    /// for a short grace window before answering.
    ///
    /// `execDetails` and the `orderStatus` that says `Filled` arrive in either
    /// order, as do an `Inactive` or `Cancelled` status and the rejection
    /// (201) that explains it. An execution, an end without final quantities,
    /// a cancellation or an inactive order is therefore not answered on its
    /// own while more of the stream may be queued. An execution with a
    /// pending cancellation waits too, for the final status behind it.
    pub(super) fn awaits_settlement(self) -> bool {
        matches!(
            self,
            Self::Executing
                | Self::ExecutedPendingCancel
                | Self::EndedAfterFill
                | Self::Cancelled
                | Self::Inactive
        )
    }

    /// Whether IBKR is ending or cancelling the order without its final
    /// quantities, so only a final status or a final read-back entry
    /// settles it.
    pub(super) fn is_ending(self) -> bool {
        matches!(
            self,
            Self::PendingCancel | Self::ExecutedPendingCancel | Self::Cancelling
        )
    }

    /// Whether a read-back entry that lists the order still working means it
    /// may still be working, so only a final entry settles it: IBKR was
    /// ending it without final quantities, or reported it ended after an
    /// execution (a 202 after a fill, which IBKR can still refuse).
    pub(super) fn awaits_final_entry(self) -> bool {
        self.is_ending() || self == Self::EndedAfterFill
    }

    /// Whether the order executed and then stopped working, completely or
    /// with the rest ended, so it can fill no further.
    pub(super) fn done_after_fill(self) -> bool {
        matches!(self, Self::Filled | Self::EndedAfterFill)
    }

    /// Whether the state settles a bracket child.
    ///
    /// A held child reports `PreSubmitted` until its parent fills, and IBKR
    /// keeps stop children `PreSubmitted` until they trigger, so both working
    /// statuses count as accepted. `PendingSubmit` is not yet an acceptance:
    /// IBKR can still move the child to `Inactive` or reject it. A child
    /// IBKR is ending or cancelling is undecided until a final status.
    pub(super) fn settles_child(self) -> bool {
        !matches!(self, Self::Open | Self::Submitting) && !self.is_ending()
    }

    /// Whether the state leaves a bracket child not protecting the position.
    pub(super) fn fails_child(self) -> bool {
        matches!(
            self,
            Self::Inactive | Self::EndedAfterFill | Self::Cancelled | Self::Rejected
        )
    }

    /// How a bracket child in this state protects the position.
    ///
    /// A working child protects the position once its parent stopped working
    /// after a fill: completely, or partially before IBKR ended the rest. It
    /// is `pending` while the parent itself can still fill; a caller that
    /// cannot confirm the parent stopped (a read-back still lists it working)
    /// passes a parent state that can still fill. A child that
    /// executed completely is no longer protection, so it is `unknown`; the
    /// bracket message reports it as executed.
    ///
    /// # Arguments
    ///
    /// * `parent` - The parent's state.
    ///
    /// # Returns
    ///
    /// `attached` or `pending` for a working child, `rejected` for one that
    /// stopped working, `unknown` while undecided, ending or executed.
    pub(super) fn protection(self, parent: LegState) -> ProtectionStatus {
        let parent_done = parent.done_after_fill();
        match self {
            Self::Working | Self::Executing if parent_done => ProtectionStatus::Attached,
            Self::Working | Self::Executing => ProtectionStatus::Pending,
            Self::Inactive | Self::EndedAfterFill | Self::Cancelled | Self::Rejected => {
                ProtectionStatus::Rejected
            }
            Self::Open
            | Self::Submitting
            | Self::PendingCancel
            | Self::ExecutedPendingCancel
            | Self::Cancelling
            | Self::Filled => ProtectionStatus::Unknown,
        }
    }
}

#[cfg(feature = "sim")]
pub(crate) mod sim;
