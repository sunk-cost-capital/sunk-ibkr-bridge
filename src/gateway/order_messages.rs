//! Classification of IBKR messages bound to a submitted order, and recovery of
//! the order's outcome when IBKR ends its event stream early.
//!
//! TWS reports order warnings through the same `error` callback as failures.
//! `ibapi` turns the 21xx warning band, its data advisories, cancellation
//! confirmations and a 399 whose text carries a `Warning:` line (such as "your
//! order will not be placed at the exchange until …") into non-fatal
//! [`SubscriptionItem::Notice`] items. Every other code bound to an order
//! arrives as `Err(ibapi::Error::Notice)` and ends that order's subscription,
//! possibly before IBKR reports the order's status.
//!
//! Classification uses explicit lists of documented codes (see
//! [`ORDER_FOLLOW_UP_CODES`] and [`ORDER_REJECTION_CODES`]); any other code
//! keeps the fail-closed `indeterminate` outcome. A follow-up code never
//! decides the outcome by itself: the order's status does. When a follow-up
//! code ended the stream, IBKR sent no status before the acknowledgement
//! deadline, or IBKR was ending the order without its final quantities, the
//! status is read back from IBKR's open and completed orders by the order's
//! exact `order_ref`. The message text is kept as a detail on the definitive
//! response.
//!
//! References: IBKR's [TWS API message codes](https://interactivebrokers.github.io/tws-api/message_codes.html)
//! and the current [TWS API error-code list](https://www.interactivebrokers.com/campus/ibkr-api-page/tws-api-error-codes/).

use super::leg_state::{LegEvent, LegFill, LegState};
use super::{
    GatewayError, NO_SECURITY_DEFINITION_CODE, OrderResponse, collect_order_snapshot,
    indeterminate_response, order_matches_reference, order_state_response,
};
use crate::contract::OrderOutcomeStatus;
use futures::{Stream, StreamExt};
use ibapi::orders::{Order, OrderData, OrderStatus, OrderStatusKind, PlaceOrder, TimeInForce};
use ibapi::prelude::{Client, SubscriptionItem};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Longest the runtime reads IBKR order state after an informational message
/// ended an order's event stream.
pub(super) const ORDER_FOLLOW_UP_TIMEOUT: Duration = Duration::from_secs(4);
/// Longest an order's stream is still read after a status that a queued
/// message of another kind can strengthen (see
/// [`LegState::awaits_settlement`]).
pub(super) const ORDER_SETTLE_GRACE: Duration = Duration::from_millis(750);
/// Delay before the first follow-up read, so the ended subscription releases
/// its order channel and IBKR's snapshot reply reaches the snapshot reader.
const FOLLOW_UP_FIRST_DELAY: Duration = Duration::from_millis(150);
/// Longest pause between two follow-up reads.
const FOLLOW_UP_MAX_DELAY: Duration = Duration::from_secs(1);
/// Longest provider text carried into a response message, in characters.
const MAX_PROVIDER_TEXT_CHARS: usize = 400;
/// Most IBKR notes appended to one response message. With the per-note cap
/// this keeps a message well inside the web journal's 4096-character limit.
const MAX_NOTES_PER_MESSAGE: usize = 3;
/// Detail for an order the last read-back still listed working after IBKR
/// reported it ending, as when IBKR refuses a cancellation.
pub(super) const STILL_LISTED_WORKING: &str = "IBKR reported the order ending but still listed it working when last read, so it may still be working at IBKR; check IBKR open orders";
/// Message for an executed order the last read-back still listed working
/// after IBKR reported it ending.
pub(super) const EXECUTED_STILL_LISTED_WORKING: &str = "IBKR reported an execution, and still listed the order working when last read after reporting it ending, so it may still be working at IBKR. Check IBKR open orders";
/// IBKR "Order cancelled - Reason:" code.
pub(super) const ORDER_CANCELLED_CODE: i32 = 202;

/// Order message codes that annotate an order without deciding its outcome.
///
/// The order's status decides; the message becomes a detail on the response.
///
/// - `202` "Order cancelled - Reason:": the order is not working, but a fill
///   may precede the cancellation, so only a terminal state (filled,
///   cancelled, inactive) settles it, read back with its filled quantity.
/// - `399` "Order message error": a server order message. The common one is
///   "Warning: Your order will not be placed at the exchange until <session
///   open>", sent for an order accepted outside its trading hours and held,
///   `PreSubmitted`, until the session opens. Other 399 texts can precede a
///   rejection, which is why the status, never the text, decides.
/// - `404` "Shares for this order are not immediately available for short
///   sale": the order is held while IBKR locates shares.
/// - `2109` "Attribute 'Outside Regular Trading Hours' is ignored based on the
///   order type and destination": the order is processed without the flag.
/// - `2137` "Cross Side Warning": the order flips the position between long
///   and short.
///
/// Source: <https://interactivebrokers.github.io/tws-api/message_codes.html>.
pub(super) const ORDER_FOLLOW_UP_CODES: [i32; 5] = [ORDER_CANCELLED_CODE, 399, 404, 2109, 2137];

/// Order message codes that mean IBKR refused the order, so it is not working.
///
/// - `110` "The price does not conform to the minimum price variation for
///   this contract."
/// - `200` "No security definition has been found for the request."
/// - `201` "Order rejected - Reason:", rejected by the IB servers.
/// - `203` "The security <security> is not available or allowed for this
///   account."
/// - `434` "The order size cannot be zero."
///
/// Source: <https://interactivebrokers.github.io/tws-api/message_codes.html>.
pub(super) const ORDER_REJECTION_CODES: [i32; 5] =
    [110, NO_SECURITY_DEFINITION_CODE, 201, 203, 434];

/// Text IBKR attached to one order, normalized for display.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ProviderNote {
    /// IBKR message code, or none for a completed order's status text.
    pub(super) code: Option<i32>,
    /// Single-line provider text without the order echo IBKR prefixes.
    pub(super) text: String,
}

impl ProviderNote {
    /// Whether this note explains why an order is not working.
    ///
    /// A cancellation (202) and a completed order's status text explain a
    /// rejection; every other informational code stays a warning even when
    /// the order turned out rejected, so a hold-until-open notice is never
    /// presented as the cause.
    fn explains_rejection(&self) -> bool {
        matches!(self.code, None | Some(ORDER_CANCELLED_CODE))
    }

    /// Whether this note is IBKR's cancellation of the order.
    pub(super) fn is_cancellation(&self) -> bool {
        self.code == Some(ORDER_CANCELLED_CODE)
    }
}

/// How one IBKR message bound to an order affects its outcome.
#[derive(Debug, PartialEq)]
pub(super) enum OrderMessage {
    /// Documented informational message; the order's status still decides.
    FollowUp(ProviderNote),
    /// Documented rejection; the text explains why.
    Rejected(String),
    /// Any other code: the outcome cannot be inferred from it.
    Unknown,
}

/// Classify one IBKR message bound to a submitted order.
///
/// # Arguments
///
/// * `code` - IBKR message code.
/// * `message` - Raw provider text.
///
/// # Returns
///
/// The message's effect on the order outcome.
pub(super) fn classify_order_message(code: i32, message: &str) -> OrderMessage {
    if ORDER_FOLLOW_UP_CODES.contains(&code) {
        return OrderMessage::FollowUp(ProviderNote {
            code: Some(code),
            text: provider_text(message),
        });
    }
    if ORDER_REJECTION_CODES.contains(&code) {
        return OrderMessage::Rejected(single_line(message));
    }
    OrderMessage::Unknown
}

/// Collapse provider text onto one line and bound its length.
pub(super) fn single_line(raw: &str) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim_end_matches('.').trim_end();
    match trimmed.char_indices().nth(MAX_PROVIDER_TEXT_CHARS) {
        Some((end, _)) => format!("{}…", &trimmed[..end]),
        None => trimmed.to_string(),
    }
}

/// Normalize an IBKR order message for display.
///
/// IBKR prefixes order messages with an echo of the order, for example
/// `Order Message:\nSELL 130 SPY ARCA\nWarning: Your order will not be placed
/// at the exchange until 2026-10-01 09:30:00 US/Eastern.`. The text after the
/// last `Warning:` is the part a person needs; anything else is kept whole.
fn provider_text(raw: &str) -> String {
    let line = single_line(raw);
    let text = match line.rsplit_once("Warning:") {
        Some((_, warning)) if !warning.trim().is_empty() => warning.trim().to_string(),
        _ => line,
    };
    // IBKR leaves "Order cancelled - Reason:" with an empty reason when the
    // cancellation has no explanation; drop the dangling label.
    match text.strip_suffix("Reason:") {
        Some(rest) if !rest.trim_end_matches([' ', '-']).is_empty() => {
            rest.trim_end_matches([' ', '-']).to_string()
        }
        _ => text,
    }
}

/// Append IBKR's notes to a definitive response message.
///
/// Informational notes become `IBKR warning <code>: <text>.` sentences, which
/// the web terminal shows next to an acceptance. On a response that is not
/// accepted, a cancellation (202) or completed-order status text becomes
/// `IBKR reason[ <code>]: <text>.`. At most [`MAX_NOTES_PER_MESSAGE`] distinct
/// notes are appended. Indeterminate responses are returned unchanged; their
/// detail is already in the message.
///
/// # Arguments
///
/// * `response` - Definitive outcome to annotate.
/// * `notes` - Provider notes seen for the order, in arrival order.
///
/// # Returns
///
/// The response with its message extended.
pub(super) fn with_provider_notes(
    mut response: OrderResponse,
    notes: &[ProviderNote],
) -> OrderResponse {
    if response.status != OrderOutcomeStatus::Indeterminate {
        response.message = annotated_message(&response.message, response.ok, notes);
    }
    response
}

/// Extend a definitive response message with IBKR's notes.
///
/// # Arguments
///
/// * `message` - Base message ending with the order id in parentheses.
/// * `ok` - Whether the order was accepted, which selects reason labels.
/// * `notes` - Provider notes seen for the order, in arrival order.
///
/// # Returns
///
/// The base message followed by one sentence per distinct note, bounded.
pub(super) fn annotated_message(message: &str, ok: bool, notes: &[ProviderNote]) -> String {
    let mut sentences: Vec<String> = Vec::new();
    for note in notes {
        let label = if !ok && note.explains_rejection() {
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
        return message.to_string();
    }
    let omitted = sentences.len().saturating_sub(MAX_NOTES_PER_MESSAGE);
    sentences.truncate(MAX_NOTES_PER_MESSAGE);
    if omitted > 0 {
        sentences.push(format!("IBKR sent {omitted} more messages."));
    }
    format!("{message}. {}", sentences.join(" "))
}

/// Describe notes for an outcome that stayed unknown.
pub(super) fn describe_notes(notes: &[ProviderNote]) -> String {
    notes
        .iter()
        .map(|note| match note.code {
            Some(code) => format!("[{code}] {}", note.text),
            None => note.text.clone(),
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// IBKR's open and completed orders read at one moment.
#[derive(Debug, Default)]
pub(super) struct ProviderOrders {
    /// Open orders from every API client and TWS (`reqAllOpenOrders`).
    pub(super) open: Vec<OrderData>,
    /// Today's completed orders (`reqCompletedOrders`).
    pub(super) completed: Vec<OrderData>,
}

impl ProviderOrders {
    /// Find the order with this exact reference, completed orders first.
    ///
    /// Completed orders are read after open orders, so a completed entry is
    /// the newer state of an order that finished between the two reads. An
    /// order listed in both reads keeps the newer entry's status and total,
    /// and the larger filled quantity of the two, so a fill the open entry
    /// showed is not lost when the completed entry omits quantities. The
    /// open entry's total is used only when the completed entry omits it:
    /// an OCA group can have reduced the order since the open read.
    ///
    /// # Arguments
    ///
    /// * `account` - Account the order was sent for.
    /// * `order_ref` - Caller-generated `sunk-<uuid>` reference.
    ///
    /// # Returns
    ///
    /// The matching order, or none when IBKR does not list it yet.
    pub(super) fn find(&self, account: &str, order_ref: &str) -> Option<OrderData> {
        let mut matches = self
            .completed
            .iter()
            .chain(&self.open)
            .filter(|order| order_matches_reference(order, account, order_ref));
        let mut found = matches.next()?.clone();
        for other in matches {
            found.order.filled_quantity =
                found.order.filled_quantity.max(other.order.filled_quantity);
            if found.order.total_quantity <= 0.0 {
                found.order.total_quantity = other.order.total_quantity;
            }
        }
        Some(found)
    }
}

/// Read IBKR's open and completed orders.
///
/// # Errors
///
/// Returns the provider read failure; the caller retries until its deadline.
pub(super) async fn read_provider_orders(
    client: &Arc<Client>,
) -> Result<ProviderOrders, GatewayError> {
    let open = collect_order_snapshot(client, super::OrderSnapshot::AllOpen).await?;
    let completed = collect_order_snapshot(client, super::OrderSnapshot::Completed).await?;
    Ok(ProviderOrders { open, completed })
}

/// Rebuild an order-status event from one snapshot entry.
///
/// The event carries the submitting client's order id so the normal status
/// classification applies unchanged.
pub(super) fn snapshot_status_event(order_id: i32, order: &OrderData) -> PlaceOrder {
    let filled = order.order.filled_quantity.max(0.0);
    PlaceOrder::OrderStatus(OrderStatus {
        order_id,
        status: order.order_state.status.clone(),
        filled,
        remaining: (order.order.total_quantity - filled).max(0.0),
        ..Default::default()
    })
}

/// IBKR's explanation for a completed order that is not working, if any.
pub(super) fn completed_reason(order: &OrderData) -> Option<ProviderNote> {
    let not_working = matches!(
        order.order_state.status,
        OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled | OrderStatusKind::Inactive
    );
    let text = single_line(&order.order_state.completed_status);
    (not_working && !text.is_empty()).then_some(ProviderNote { code: None, text })
}

/// Whether IBKR may still work an order with this status: submitted, held,
/// in flight, or reported with a status `ibapi` does not model.
///
/// Only a final status (filled, cancelled, inactive) rules an order out. An
/// unrecognized status counts as working, so checks that guard against
/// overlapping exits or confirm a cancel never overlook a live order.
pub(super) fn may_be_working(status: &OrderStatusKind) -> bool {
    !status.is_terminal()
}

/// Read IBKR order state until `decide` settles or the budget runs out.
///
/// # Arguments
///
/// * `budget` - Longest the follow-up may take.
/// * `read` - Reads IBKR's open and completed orders.
/// * `decide` - Returns a value once the snapshot settles the order.
///
/// # Returns
///
/// The settled value, or none at the deadline. Failed reads are logged and
/// retried with backoff.
pub(super) async fn follow_up<T, R, Fut>(
    budget: Duration,
    mut read: R,
    mut decide: impl FnMut(&ProviderOrders) -> Option<T>,
) -> Option<T>
where
    R: FnMut() -> Fut,
    Fut: Future<Output = Result<ProviderOrders, GatewayError>>,
{
    tokio::time::timeout(budget, async {
        let mut delay = FOLLOW_UP_FIRST_DELAY.min(budget / 4);
        loop {
            tokio::time::sleep(delay).await;
            match read().await {
                Ok(orders) => {
                    if let Some(settled) = decide(&orders) {
                        return settled;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "IBKR order follow-up read failed");
                }
            }
            delay = (delay * 2).min(FOLLOW_UP_MAX_DELAY);
        }
    })
    .await
    .ok()
}

/// Deadlines for turning one order's provider events into an outcome.
#[derive(Clone, Copy, Debug)]
pub(super) struct OutcomeDeadlines {
    /// Longest the order's event stream is read.
    pub(super) acknowledgement: Duration,
    /// Longest the stream is still read after a status that
    /// [`LegState::awaits_settlement`], bounded by `acknowledgement`.
    pub(super) settle: Duration,
    /// Longest IBKR order state is read after a follow-up message.
    pub(super) follow_up: Duration,
}

/// Identity of one submitted order.
#[derive(Clone, Copy, Debug)]
pub(super) struct SubmittedOrder<'a> {
    /// Order id issued to this client.
    pub(super) order_id: i32,
    /// Account the order was sent for.
    pub(super) account: &'a str,
    /// Caller-generated `sunk-<uuid>` reference sent as `order_ref`.
    pub(super) customer_order_id: &'a str,
    /// Quantity the order was submitted for.
    pub(super) quantity: f64,
    /// IBKR can execute or end the order as soon as it arrives (see
    /// [`changes_on_arrival`]), so a working report alone is not answered
    /// before the settle grace window.
    pub(super) changes_on_arrival: bool,
}

/// Whether IBKR can execute or end `order` as soon as it arrives, so its
/// first working report is likely followed at once by a fill or a
/// cancellation.
///
/// That holds for time in force `IOC` and `FOK`, which IBKR cancels
/// unless they execute at once, and for market orders that are not
/// on-open auction orders (`MKT` with `OPG` waits for the opening auction).
/// Resting orders (limits, stops, GTC) are not: their working report is
/// their answer.
///
/// # Arguments
///
/// * `order` - The order as sent to IBKR.
///
/// # Returns
///
/// True when the order's working report is held for the settle grace.
pub(super) fn changes_on_arrival(order: &Order) -> bool {
    let immediate_tif = matches!(
        order.tif,
        TimeInForce::ImmediateOrCancel | TimeInForce::FillOrKill
    );
    let market =
        order.order_type.trim().eq_ignore_ascii_case("MKT") && order.tif != TimeInForce::OnOpen;
    immediate_tif || market
}

impl SubmittedOrder<'_> {
    fn indeterminate(&self, detail: &str) -> OrderResponse {
        indeterminate_response(
            self.account.to_string(),
            Some(self.customer_order_id.to_string()),
            detail,
        )
    }
}

/// One plain order's lifecycle and what its event stream has shown.
///
/// Events fold into one [`LegState`]. A state that
/// [`LegState::awaits_settlement`] is answered only once the stream ends or
/// the caller's grace window passes, so a 201 or an execution queued right
/// behind an `Inactive` or `Cancelled` status, or the `Filled` status behind
/// an execution, still counts. An order that [`changes_on_arrival`] (IOC,
/// FOK, market) waits the same way on an acknowledgement (`PendingSubmit`,
/// `PreSubmitted`, `Submitted`), since its fill or cancellation usually
/// follows at once; a resting order is answered on its first working
/// report.
#[derive(Debug)]
struct PlainOrder<'a> {
    order: SubmittedOrder<'a>,
    state: LegState,
    /// The order's size and executed quantity.
    fill: LegFill,
    notes: Vec<ProviderNote>,
    /// IBKR's rejection message, kept for a rejected answer.
    rejection: Option<String>,
    /// IBKR was ending the order when a read-back still listed it working,
    /// so only a final snapshot entry settles it.
    awaiting_final: bool,
}

impl<'a> PlainOrder<'a> {
    /// Start tracking a submitted order.
    fn new(order: SubmittedOrder<'a>) -> Self {
        Self {
            order,
            state: LegState::default(),
            fill: LegFill::new(order.quantity),
            notes: Vec::new(),
            rejection: None,
            awaiting_final: false,
        }
    }

    /// Fold one provider event into the state, after taking the size and
    /// execution it reports (see [`LegFill`]).
    fn fold(&mut self, event: &PlaceOrder) -> Option<LegEvent> {
        let completes = self.fill.observe(self.order.order_id, event);
        let fact = LegEvent::from_provider(self.order.order_id, self.fill.size(), event);
        if let Some(fact) = fact {
            self.state = self.state.after(fact);
        }
        if completes {
            self.state = self.state.after(LegEvent::Filled);
            return Some(LegEvent::Filled);
        }
        fact
    }

    fn response(&self) -> Option<OrderResponse> {
        order_state_response(
            self.order.account,
            self.order.customer_order_id,
            self.order.order_id,
            self.state,
            self.rejection.as_deref(),
        )
    }

    fn annotated(&self, response: OrderResponse) -> OrderResponse {
        with_provider_notes(response, &self.notes)
    }

    /// Whether the order has an answer that only a short grace window may
    /// still strengthen: a state that [`LegState::awaits_settlement`], or an
    /// acknowledgement of an order that [`changes_on_arrival`].
    fn settling(&self) -> bool {
        self.state.awaits_settlement()
            || (self.order.changes_on_arrival
                && matches!(self.state, LegState::Submitting | LegState::Working))
    }

    /// Apply one stream item.
    ///
    /// A message this runtime does not classify, or a failed stream, answers
    /// `indeterminate` at once only while the order is undecided; a decided
    /// order goes on through the same grace window and read-back as any
    /// other item, like a bracket parent.
    ///
    /// # Arguments
    ///
    /// * `item` - One item of the order's `place_order` stream.
    ///
    /// # Returns
    ///
    /// The final response once the stream decided the order, or none while
    /// more of the stream is needed.
    fn apply(
        &mut self,
        item: Result<SubscriptionItem<PlaceOrder>, ibapi::Error>,
    ) -> Option<OrderResponse> {
        let (notice, ended_stream) = match item {
            Ok(SubscriptionItem::Data(event)) => {
                self.fold(&event);
                return self.decided();
            }
            Ok(SubscriptionItem::Notice(notice)) => (notice, false),
            Err(ibapi::Error::Notice(notice)) => (notice, true),
            Err(error) => {
                if self.response().is_none() {
                    return Some(
                        self.order
                            .indeterminate(&format!("the order event stream failed: {error}")),
                    );
                }
                return self.decided();
            }
        };
        match classify_order_message(notice.code, &notice.message) {
            OrderMessage::FollowUp(note) => {
                if note.is_cancellation() {
                    self.state = self.state.after(LegEvent::Ending { executed: false });
                }
                self.notes.push(note);
                self.decided()
            }
            OrderMessage::Rejected(text) => {
                self.state = self.state.after(LegEvent::Rejected);
                self.rejection = Some(format!("[{}] {text}", notice.code));
                self.decided()
            }
            OrderMessage::Unknown if self.response().is_none() => {
                let detail = if ended_stream {
                    format!(
                        "the order event stream failed: [{}] {}",
                        notice.code, notice.message
                    )
                } else {
                    format!(
                        "IBKR returned a post-submission warning: [{}] {}",
                        notice.code, notice.message
                    )
                };
                Some(self.order.indeterminate(&detail))
            }
            OrderMessage::Unknown => self.decided(),
        }
    }

    fn decided(&self) -> Option<OrderResponse> {
        if self.settling() {
            return None;
        }
        self.response()
    }

    /// The answer once the stream ended or the grace window passed, if the
    /// events already decide it.
    fn settled(&self) -> Option<OrderResponse> {
        self.response().map(|response| self.annotated(response))
    }

    /// Whether the order must be read back from IBKR to be decided: IBKR is
    /// ending it without its final quantities (including a pending
    /// cancellation after an execution, which still has an answer), or it
    /// is undecided and IBKR attached an informational message.
    fn needs_follow_up(&self) -> bool {
        self.state.is_ending() || (self.response().is_none() && !self.notes.is_empty())
    }

    /// Fold one read-back snapshot.
    ///
    /// An order IBKR is ending, or reported ended after a fill, only settles
    /// on a final entry (see [`LegState::awaits_final_entry`]): a working
    /// entry can predate the end. Its fill still counts at once, so an
    /// execution is kept even when the final entry reports no quantity. An
    /// entry that leaves the order ending (a pending cancellation) keeps the
    /// follow-up reading too, even when an execution already answers it.
    ///
    /// # Returns
    ///
    /// The final response once the snapshot decides the order.
    fn apply_snapshot(&mut self, orders: &ProviderOrders) -> Option<OrderResponse> {
        let found = orders.find(self.order.account, self.order.customer_order_id)?;
        let ending = self.state.awaits_final_entry() || self.awaiting_final;
        if ending && !found.order_state.status.is_terminal() {
            self.awaiting_final = true;
            if found.order.filled_quantity > 0.0 {
                self.state = self.state.after(LegEvent::Executed);
            }
            return None;
        }
        // Same mapping as the live stream: `PendingSubmit` is an
        // acknowledgement, while `ApiPending` and `PendingCancel` keep
        // reading. Reconciliation (`reconciled_order_status`) instead counts
        // any listed order as found, because it only proves that the order
        // reached IBKR.
        self.fold(&snapshot_status_event(self.order.order_id, &found))?;
        self.awaiting_final = false;
        if self.state.is_ending() {
            return None;
        }
        let outcome = self.response()?;
        if !outcome.ok
            && let Some(reason) = completed_reason(&found)
        {
            self.notes.push(reason);
        }
        Some(self.annotated(outcome))
    }

    /// The answer when neither the stream nor a read-back decided the order.
    ///
    /// # Arguments
    ///
    /// * `timed_out` - Whether the acknowledgement deadline ended the stream.
    /// * `read_back` - Whether IBKR order state was read back.
    ///
    /// An order the last read-back still listed working after IBKR reported
    /// it ending keeps its safe-side status, with a message that it may still
    /// be working at IBKR.
    fn finish(self, timed_out: bool, read_back: bool) -> OrderResponse {
        if self.awaiting_final {
            return match self.response() {
                Some(response) if response.ok => self.annotated(OrderResponse {
                    message: format!("{EXECUTED_STILL_LISTED_WORKING} ({})", self.order.order_id),
                    ..response
                }),
                _ => self.order.indeterminate(STILL_LISTED_WORKING),
            };
        }
        if let Some(outcome) = self.settled() {
            return outcome;
        }
        let detail = match (read_back, self.notes.is_empty()) {
            (true, false) => format!(
                "IBKR sent {} but did not confirm the order state",
                describe_notes(&self.notes)
            ),
            (true, true) => {
                "IBKR reported the order ending but did not confirm its final state".to_string()
            }
            (false, _) if timed_out => "the order acknowledgement timed out".to_string(),
            (false, _) => "the order event stream ended without a definitive state".to_string(),
        };
        self.order.indeterminate(&detail)
    }
}

/// Turn one order's provider events into its outcome.
///
/// Events are read until a definitive state. Documented informational codes
/// are kept as details and reading continues. A state that
/// [`LegState::awaits_settlement`], or an acknowledgement of an order that
/// [`changes_on_arrival`], keeps reading for `deadlines.settle`, restarted
/// whenever the state changes and never past the acknowledgement deadline,
/// so a rejection, execution or cancellation queued behind it is not lost.
/// When IBKR is ending the order without its final quantities (a pending
/// cancellation included, with or without an execution), or the order is
/// still undecided after an informational message, its state is read back
/// from IBKR's open and completed orders. Unknown codes and transport
/// failures on an undecided order, and deadlines, stay `indeterminate`; on a
/// decided order they settle like any other item.
///
/// # Arguments
///
/// * `events` - The order's event stream; dropped before any follow-up read so
///   IBKR's snapshot replies reach the snapshot reader.
/// * `order` - Identity of the submitted order.
/// * `deadlines` - Stream, grace and follow-up deadlines.
/// * `read` - Reads IBKR's open and completed orders.
///
/// # Returns
///
/// The normalized order response.
pub(super) async fn single_order_outcome<S, R, Fut>(
    mut events: S,
    order: SubmittedOrder<'_>,
    deadlines: OutcomeDeadlines,
    read: R,
) -> OrderResponse
where
    S: Stream<Item = Result<SubscriptionItem<PlaceOrder>, ibapi::Error>> + Unpin,
    R: FnMut() -> Fut,
    Fut: Future<Output = Result<ProviderOrders, GatewayError>>,
{
    let mut tracker = PlainOrder::new(order);
    let acknowledgement = tokio::time::Instant::now() + deadlines.acknowledgement;
    let mut settle_by = None;
    let (decided, timed_out) = loop {
        let deadline = settle_by.map_or(acknowledgement, |at| acknowledgement.min(at));
        match tokio::time::timeout_at(deadline, events.next()).await {
            Ok(Some(item)) => {
                let before = tracker.state;
                if let Some(outcome) = tracker.apply(item) {
                    break (Some(outcome), false);
                }
                settle_by = match settle_by {
                    _ if !tracker.settling() => None,
                    Some(at) if tracker.state == before => Some(at),
                    _ => Some(tokio::time::Instant::now() + deadlines.settle),
                };
            }
            Ok(None) => break (None, false),
            Err(_) => break (None, true),
        }
    };
    // Release the order channel so snapshot replies for this order are routed
    // to the snapshot reader instead of the ended subscription.
    drop(events);
    if let Some(outcome) = decided {
        return tracker.annotated(outcome);
    }
    if !tracker.needs_follow_up() {
        return tracker.finish(timed_out, false);
    }
    match follow_up(deadlines.follow_up, read, |orders| {
        tracker.apply_snapshot(orders)
    })
    .await
    {
        Some(outcome) => outcome,
        None => tracker.finish(timed_out, true),
    }
}

#[cfg(feature = "sim")]
pub(crate) mod sim;
