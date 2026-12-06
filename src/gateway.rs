//! Bounded Interactive Brokers TWS API operations.
//!
//! The module owns IB Gateway discovery, connection reuse, provider contract
//! resolution, market-data normalization, and fail-closed order outcomes. Its
//! callers do not select arbitrary provider methods or addresses.

use crate::contract::{
    AccountOpenOrder, AccountPosition, AccountStateRequest, AccountStateResponse,
    AccountValueSummary, AdaptivePriority, AlgoStrategy, CancelOrderRequest, Candle, CandleRequest,
    GatewayDetection, InstrumentKind, OptionChainRequest, OptionChainResponse, OptionContract,
    OptionContractRight, OptionQuoteRequest, OptionQuoteResponse, OrderAlgo, OrderOutcomeStatus,
    OrderPreviewResponse, OrderProtection, OrderRequest, OrderResponse, OrderType,
    PROTOCOL_VERSION, PriceIncrementRule, ProbeResponse, ProtectionLegKind, ProtectionLegOutcome,
    ProtectionLegRequest, ProtectionOutcome, ProtectionStatus, QuoteDataType,
    ReconcileOrderRequest, ReconcileOrderResponse, ReconcileOrderState, ServerLink, StockQuote,
    StockQuoteRequest,
};
use crate::order_events::{OrderEventHub, OrderEventSubscription};
use chrono::{NaiveDate, Utc};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use ibapi::accounts::types::AccountGroup;
use ibapi::accounts::{AccountSummary, AccountSummaryResult, AccountSummaryTags, PositionUpdate};
use ibapi::contracts::tick_types::TickType;
use ibapi::contracts::{
    Contract, ContractDetails, OptionChain, OptionRight, SecurityType, TagValue,
};
use ibapi::market_data::historical::{
    BarSize as HistoricalBarSize, BarTimestamp, Duration as HistoricalDuration,
    HistoricalBarUpdate, WhatToShow as HistoricalWhatToShow,
};
use ibapi::market_data::realtime::TickTypes;
use ibapi::market_data::{MarketDataType, TradingHours};
use ibapi::orders::{
    Action, CancelOrder, ExecutionData, ExecutionFilter, Executions, OcaType, Order, OrderData,
    OrderState, OrderStatusKind, Orders, PlaceOrder, TimeInForce,
};
use ibapi::prelude::{Client, NoticeCategory, SubscriptionItem};
use ibapi::subscriptions::{
    FilterDataStream, NoticeStream, Subscription, SubscriptionItemStreamExt,
};
use std::collections::HashMap;
use std::env;
use std::fmt::{Debug, Display, Formatter};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::Mutex;
use uuid::Uuid;

pub(crate) mod leg_state;
pub(crate) mod linked_exits;
pub(crate) mod order_messages;
pub(crate) mod server_link;
#[cfg(feature = "sim")]
pub(crate) mod sim;

use leg_state::{LegEvent, LegFill, LegState};
use linked_exits::{
    CancelPlan, ExitBook, LinkedSession, NewExitPlan, own_working_order, plan_cancel,
    plan_new_exit, working_orders,
};
use order_messages::{
    EXECUTED_STILL_LISTED_WORKING, ORDER_FOLLOW_UP_TIMEOUT, ORDER_SETTLE_GRACE, OrderMessage,
    OutcomeDeadlines, ProviderNote, ProviderOrders, STILL_LISTED_WORKING, SubmittedOrder,
    changes_on_arrival, classify_order_message, completed_reason, describe_notes, follow_up,
    may_be_working, read_provider_orders, single_order_outcome, snapshot_status_event,
    with_provider_notes,
};
use server_link::ServerLinkWatch;

/// Standard paper-trading socket exposed by IB Gateway.
pub const DEFAULT_PAPER_GATEWAY_ADDRESS: &str = "127.0.0.1:4002";
/// Standard live-trading socket exposed by IB Gateway.
pub const DEFAULT_LIVE_GATEWAY_ADDRESS: &str = "127.0.0.1:4001";
/// Default TWS client id used by the browser bridge process.
pub const DEFAULT_BRIDGE_CLIENT_ID: i32 = 17_654;
/// Default TWS client id used by the Electron native sidecar process.
pub const DEFAULT_DESKTOP_CLIENT_ID: i32 = 17_655;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
const MANAGED_ACCOUNTS_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a live connection's managed accounts are reused before the next
/// connection lookup asks IB Gateway for them again. IBKR fixes the list at
/// login, so this only bounds how long a re-login under the same API session
/// can go unnoticed.
const MANAGED_ACCOUNTS_REFRESH: Duration = Duration::from_secs(30);
/// Longest wait for IB Gateway to answer a connection probe's live round trip.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Consecutive unanswered managed-accounts re-reads after which a client that
/// still reports itself connected is treated as wedged and replaced. With
/// [`MANAGED_ACCOUNTS_REFRESH`] this is roughly 60 to 90 seconds of silence.
const MAX_FAILED_ACCOUNT_REFRESHES: u32 = 3;
const READ_TIMEOUT: Duration = Duration::from_secs(12);
const QUOTE_TIMEOUT: Duration = Duration::from_secs(6);
/// Longest single-option quote read, its reconnect retry included. The
/// desktop sidecar's and the web app's deadlines are longer, so neither gives
/// up before the read ends.
const OPTION_QUOTE_BUDGET: Duration = Duration::from_secs(15);
/// Longest wait for one historical-candle read or candle-stream setup, its
/// turn on the history lock included. Shorter than the desktop sidecar's and
/// the web app's deadlines (15 s), so a read the caller has given up on
/// leaves the queue instead of holding the lock for every later chart.
const HISTORY_READ_BUDGET: Duration = Duration::from_secs(14);
/// Longest stock quote snapshot read, contract lookup and reconnect retry
/// included. The desktop sidecar's and the web app's deadlines are longer,
/// so neither gives up before the read ends.
const STOCK_QUOTE_SNAPSHOT_BUDGET: Duration = Duration::from_secs(15);
/// Longest what-if order check, waits for the earlier check and the order
/// lock included. The desktop sidecar's and the web app's deadlines are
/// longer, so neither gives up on a check still running.
const ORDER_PREVIEW_BUDGET: Duration = Duration::from_secs(12);
/// Longest IBKR warning a preview carries, in characters: well under the
/// 2,000 UTF-16 units the desktop and web schemas accept.
const MAX_PREVIEW_WARNING_CHARS: usize = 1_000;
/// How long IB Gateway may take to answer one what-if order.
const ORDER_PREVIEW_RESPONSE_TIMEOUT: Duration = Duration::from_secs(8);
const ORDER_OPERATION_LOCK_TIMEOUT: Duration = Duration::from_secs(1);
/// Longest a live stock quote may go without any provider tick before its
/// subscription is treated as silently lost and resubscribed.
const LIVE_QUOTE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a stock quote may stay delayed before its line is first
/// requested again.
///
/// IBKR falls back to delayed data when live data is unavailable at request
/// time, which can be transient: IB Gateway still connecting its
/// market-data farms after a restart, or another live session holding the
/// subscription. IBKR documents no upgrade of an existing line once live
/// data returns, so a line opened then could stay delayed, refusing every
/// protected market order, until it is requested again.
const DELAYED_QUOTE_RECHECK_INTERVAL: Duration = Duration::from_secs(30);
/// Longest wait between re-requests of a line that stays delayed, so an
/// account without live data does not re-request every line every 30
/// seconds for as long as it is open.
const DELAYED_QUOTE_RECHECK_MAX_INTERVAL: Duration = Duration::from_secs(300);
/// Unrouted TWS notices after which existing market-data lines deliver
/// nothing: connectivity lost (1100), restored with data lost (1101), and
/// socket port reset (1300).
const QUOTE_CONNECTIVITY_LOSS_CODES: [i32; 3] = [1100, 1101, 1300];
/// IBKR notice code for a request no security definition matches.
const NO_SECURITY_DEFINITION_CODE: i32 = 200;
const ORDER_PREPARATION_TIMEOUT: Duration = Duration::from_secs(14);
const ORDER_SUBMISSION_TIMEOUT: Duration = Duration::from_secs(2);
const ORDER_ACKNOWLEDGEMENT_TIMEOUT: Duration = Duration::from_secs(6);
/// How long a cancellation's stream may still report a status after IBKR's
/// `202` before the `202` stands as the answer.
const CANCEL_STATUS_GRACE: Duration = Duration::from_millis(250);
/// Event-stream and follow-up deadlines once an order was handed to TWS.
const ORDER_OUTCOME_DEADLINES: OutcomeDeadlines = OutcomeDeadlines {
    acknowledgement: ORDER_ACKNOWLEDGEMENT_TIMEOUT,
    settle: ORDER_SETTLE_GRACE,
    follow_up: ORDER_FOLLOW_UP_TIMEOUT,
};
/// Bounds one order-reference reconciliation across its three provider reads.
const ORDER_RECONCILIATION_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest OCA group name reported in account state (renderer contract bound).
const MAX_OCA_GROUP_LENGTH: usize = 512;
/// Prefix of every caller-generated IBKR order reference.
const CUSTOMER_ORDER_ID_PREFIX: &str = "sunk-";
/// The shortest deadline a caller (the desktop sidecar or the web app) gives an
/// order or cancellation; the simulations check every operation ends before it.
#[cfg(feature = "sim")]
const ORDER_CALLER_TIMEOUT_FLOOR: Duration = Duration::from_secs(30);
const MAX_STRIKES_PER_SIDE: usize = 20;
/// Strike candidates resolved per kept strike for a requested expiry. The
/// chain's strike list is the union of every expiry's, and a later expiry
/// often lists only every second or fourth of them.
const REQUESTED_EXPIRY_STRIKE_CANDIDATES: usize = 3;
const MAX_HISTORY_POINTS: usize = 1_000;
/// Keeps contract-detail requests below the provider's conservative pacing limit.
const OPTION_CONTRACT_RESOLUTION_CONCURRENCY: usize = 8;
/// Bounds a maximum 80-contract chain to two quote waves before caller timeout.
const OPTION_QUOTE_CONCURRENCY: usize = MAX_STRIKES_PER_SIDE * 2;
/// Longest option-chain read, its reconnect retry included. The web app
/// gives up after this long and the desktop sidecar later, so a chain still
/// running then has no reader. The bound also keeps one lookup IB Gateway
/// never answers from holding `option_reads`, and every later chain, for good.
const OPTION_CHAIN_BUDGET: Duration = Duration::from_secs(45);
const DETECTION_CLIENT_ID_OFFSET: i32 = 100;
/// IBKR codes for an option quote with only partially entitled market data:
/// 10090 (part of the data is not subscribed) and 10091 (part of it needs an
/// additional API subscription). The quote's bid and ask may still be live.
const PARTIAL_OPTION_MARKET_DATA_CODES: [i32; 2] = [10_090, 10_091];
const HISTORICAL_DATA_ERROR_CODE: i32 = 162;
const HISTORICAL_NO_DATA_MESSAGE: &str = "HMDS query returned no data";

/// Validated same-machine IB Gateway configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GatewayConfig {
    addresses: Vec<SocketAddr>,
    client_id: i32,
}

impl GatewayConfig {
    /// Validate ordered loopback IB Gateway socket candidates and a TWS client id.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty candidate list, a non-IPv4-loopback
    /// address, a non-positive client id, or a client id that cannot reserve a
    /// distinct transient discovery id.
    pub fn new(addresses: Vec<SocketAddr>, client_id: i32) -> Result<Self, GatewayError> {
        if addresses.is_empty() {
            return Err(GatewayError::Configuration(
                "at least one IB Gateway address is required".to_string(),
            ));
        }
        if client_id <= 0 {
            return Err(GatewayError::Configuration(
                "IB Gateway client id must be positive and must not use client id 0".to_string(),
            ));
        }
        if client_id > i32::MAX - DETECTION_CLIENT_ID_OFFSET {
            return Err(GatewayError::Configuration(
                "IB Gateway client id is too large to reserve a discovery client id".to_string(),
            ));
        }
        if addresses
            .iter()
            .any(|address| !matches!(address.ip(), IpAddr::V4(ip) if ip.is_loopback()))
        {
            return Err(GatewayError::Configuration(
                "IB Gateway addresses must use an explicit IPv4 loopback address".to_string(),
            ));
        }
        Ok(Self {
            addresses,
            client_id,
        })
    }

    /// Build the standard paper-first IB Gateway configuration.
    ///
    /// # Errors
    ///
    /// Returns an error only if an internal default is invalid.
    pub fn standard(client_id: i32) -> Result<Self, GatewayError> {
        Self::new(default_gateway_addresses(), client_id)
    }

    /// Build configuration from optional process-local advanced overrides.
    ///
    /// `SUNK_IBKR_GATEWAY_ADDRESS` replaces the standard paper/live candidates,
    /// and `SUNK_IBKR_CLIENT_ID` replaces the supplied process default.
    ///
    /// # Errors
    ///
    /// Returns an error when an override is malformed or unsafe.
    pub fn from_env(default_client_id: i32) -> Result<Self, GatewayError> {
        let client_id = match env::var("SUNK_IBKR_CLIENT_ID") {
            Ok(value) => value.parse::<i32>().map_err(|error| {
                GatewayError::Configuration(format!(
                    "SUNK_IBKR_CLIENT_ID must be a positive integer: {error}"
                ))
            })?,
            Err(env::VarError::NotPresent) => default_client_id,
            Err(error) => {
                return Err(GatewayError::Configuration(format!(
                    "could not read SUNK_IBKR_CLIENT_ID: {error}"
                )));
            }
        };
        let addresses = match env::var("SUNK_IBKR_GATEWAY_ADDRESS") {
            Ok(value) => vec![parse_gateway_address(&value)?],
            Err(env::VarError::NotPresent) => default_gateway_addresses(),
            Err(error) => {
                return Err(GatewayError::Configuration(format!(
                    "could not read SUNK_IBKR_GATEWAY_ADDRESS: {error}"
                )));
            }
        };
        Self::new(addresses, client_id)
    }

    /// Return the ordered IB Gateway socket candidates.
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// Return the TWS client id for this process.
    pub fn client_id(&self) -> i32 {
        self.client_id
    }

    fn detection_client_id(&self) -> i32 {
        self.client_id + DETECTION_CLIENT_ID_OFFSET
    }

    /// Return a stable key suitable for a process-local client registry.
    pub fn registry_key(&self) -> String {
        format!(
            "{}@{}",
            self.client_id,
            self.addresses
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}

fn default_gateway_addresses() -> Vec<SocketAddr> {
    vec![
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4002),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4001),
    ]
}

/// Parse one explicit IPv4 loopback socket.
///
/// # Errors
///
/// Returns an error for malformed, hostname, IPv6, or non-loopback input.
pub fn parse_gateway_address(value: &str) -> Result<SocketAddr, GatewayError> {
    let address = value.trim().parse::<SocketAddr>().map_err(|error| {
        GatewayError::Configuration(format!("invalid IB Gateway address: {error}"))
    })?;
    if !matches!(address.ip(), IpAddr::V4(ip) if ip.is_loopback()) {
        return Err(GatewayError::Configuration(
            "IB Gateway address must use an explicit IPv4 loopback address".to_string(),
        ));
    }
    Ok(address)
}

/// Stateful direct client for one same-machine IB Gateway process.
///
/// One instance owns connection selection, exclusive mutation/reset operations,
/// and ambiguous order state for the lifetime of its browser bridge or Electron
/// sidecar.
pub struct Gateway {
    config: GatewayConfig,
    /// The shared TWS client every read, stream and order uses.
    active: Mutex<Option<ActiveClient>>,
    /// Serializes order and cancellation work. Shared so that a linked exit,
    /// which places and cancels several orders, can keep holding it in its
    /// own task when the caller stops waiting.
    operation: Arc<Mutex<()>>,
    /// Serializes IBKR's connection-wide market-data mode with the single
    /// request that depends on it: each quote line, stock snapshot and option
    /// quote holds it only to switch the mode and send its own `reqMktData`
    /// (see [`lock_market_data_mode`]), so a quote stream and an option chain
    /// cannot subscribe under each other's mode and neither waits for the
    /// other's whole operation. Orders never take it. Shared with open quote
    /// streams so an idle resubscribe takes it too.
    market_data_mode: Arc<Mutex<()>>,
    pending_orders: Arc<Mutex<HashMap<String, String>>>,
    /// Serializes IBKR snapshot reads (positions, open and completed orders).
    ///
    /// `ibapi` routes the replies to these requests through shared broadcast
    /// channels, so two reads in flight at once see each other's rows and end
    /// markers, and one can end early without some orders. Account-state
    /// polling, reconciliation and order follow-ups each take it for one read.
    snapshots: Arc<Mutex<()>>,
    /// One what-if order check at a time, so checks queue here rather than
    /// in front of orders on `operation`, which a check holds only to take
    /// its order id and send.
    previews: Mutex<()>,
    /// One option chain at a time. A chain opens up to 40 quote lines at
    /// once, so two in parallel could pass IBKR's market-data line limit. A
    /// single option quote opens one line and never waits for it, so pricing
    /// an order is not held up by a chain. Orders never take it.
    option_reads: Mutex<()>,
    /// One historical-candle read or candle-stream setup at a time, which
    /// keeps bursts of news-row candle polls inside IBKR's history pacing.
    /// Orders never take it.
    history_reads: Mutex<()>,
    /// Source of [`ActiveClient::generation`].
    connection_generation: std::sync::atomic::AtomicU64,
    /// One discovery at a time: each opens a temporary client with the same
    /// detection client id, which TWS refuses twice (code 326). Orders never
    /// take it.
    detections: Mutex<()>,
    /// Every IBKR market-rule lookup, one at a time (see [`MarketRuleCache`]).
    market_rules: Arc<MarketRuleCache>,
    /// IB Gateway's link to IBKR's servers, watched on the current connection.
    server_link: Mutex<Option<ServerLinkWatch>>,
    /// Order-update fan-out for the current TWS client, started by the first
    /// order-event consumer and replaced when the connection changes.
    order_events: Mutex<Option<OrderEventHub>>,
}

/// The shared TWS client and the managed accounts it last reported.
///
/// Connection lookups reuse the list instead of asking IB Gateway on every
/// read: a busy Gateway can be slow to answer, and treating one slow answer
/// as a dead session replaced the connection and ended every stream on it.
struct ActiveClient {
    client: Arc<Client>,
    accounts: Vec<String>,
    /// When `accounts` was last asked of IB Gateway, answered or not.
    accounts_checked_at: tokio::time::Instant,
    /// Re-reads of `accounts` in a row that IB Gateway did not answer.
    failed_account_refreshes: u32,
    /// Distinguishes this client from the one it replaced, so a read that
    /// failed on an earlier client retries even after another caller has
    /// already reconnected.
    generation: u64,
}

/// Selected IBKR account value normalized for USD balance consumers.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountBalance {
    /// Selected managed account identifier.
    pub account_ref: String,
    /// Net liquidation value in USD, converted from the base currency when needed.
    pub balance_usd: f64,
    /// Net liquidation, total cash, available funds, and gross position value.
    pub summary: AccountValueSummary,
}

/// Long-lived provider subscription for one selected IBKR account summary.
pub struct AccountBalanceSubscription {
    account_ref: String,
    subscription: Subscription<AccountSummaryResult>,
    summaries: FilterDataStream<Subscription<AccountSummaryResult>>,
    state: AccountSummaryState,
    initial_snapshot_seen: bool,
}

/// Account-summary tags shown for the selected account, all in its base currency.
const ACCOUNT_SUMMARY_VALUE_TAGS: [&str; 4] = [
    AccountSummaryTags::NET_LIQUIDATION,
    AccountSummaryTags::TOTAL_CASH_VALUE,
    AccountSummaryTags::AVAILABLE_FUNDS,
    AccountSummaryTags::GROSS_POSITION_VALUE,
];
/// Ledger rows for the account's USD balance, which carry the USD exchange rate.
///
/// The rate converts base-currency summary values into dollars without a
/// third-party FX source; see [`usd_per_base_unit`] for how it is read.
const USD_LEDGER_TAG: &str = "$LEDGER:USD";
/// Ledger tag carrying the exchange rate between the ledger and base currencies.
const EXCHANGE_RATE_TAG: &str = "ExchangeRate";
/// Prefix TWS/IB Gateway 10.47 and later put on per-currency ledger tags when
/// "Prepend '$LEDGER-' prefix to per-currency account values" is on (the
/// default for new installs), turning `ExchangeRate` into
/// `$LEDGER-ExchangeRate`. Account-level tags keep their names.
const LEDGER_TAG_PREFIX: &str = "$LEDGER-";

/// Names a per-currency ledger tag the same whichever way the gateway's
/// `$LEDGER-` prefix setting is set.
///
/// Only ledger rows go through this: an account-level tag such as
/// `NetLiquidation` must match exactly, so a prefixed per-currency row can
/// never stand in for it.
fn ledger_tag_name(tag: &str) -> &str {
    tag.strip_prefix(LEDGER_TAG_PREFIX).unwrap_or(tag)
}
/// Every tag requested by one account-summary subscription: the tracked value
/// tags followed by the USD ledger.
///
/// Built from [`ACCOUNT_SUMMARY_VALUE_TAGS`] so a newly tracked value is always
/// requested.
const ACCOUNT_SUMMARY_REQUEST_TAGS: [&str; ACCOUNT_SUMMARY_VALUE_TAGS.len() + 1] = {
    let mut tags = [USD_LEDGER_TAG; ACCOUNT_SUMMARY_VALUE_TAGS.len() + 1];
    let mut index = 0;
    while index < ACCOUNT_SUMMARY_VALUE_TAGS.len() {
        tags[index] = ACCOUNT_SUMMARY_VALUE_TAGS[index];
        index += 1;
    }
    tags
};

/// Converts the USD ledger's `ExchangeRate` into US dollars per base-currency unit.
///
/// IBKR documents a ledger's `ExchangeRate` as the rate of that ledger's
/// currency to the account's base currency, and its own ledger examples price
/// in base units (a USD-base account shows EUR at 1.155135 and AUD at
/// 0.650378). The USD ledger's rate is therefore base-currency units per one
/// US dollar, and dollars per base unit is its reciprocal. Not yet observed on
/// a live non-USD-base account; the owner's paper account is USD-base, where
/// every rate is 1.
///
/// Returns `None` for a zero, negative or non-finite rate.
fn usd_per_base_unit(usd_ledger_rate: f64) -> Option<f64> {
    let rate = 1.0 / usd_ledger_rate;
    (usd_ledger_rate > 0.0 && rate.is_finite()).then_some(rate)
}

/// One account-summary amount in the currency IBKR labelled it with.
#[derive(Clone, Debug, PartialEq)]
struct NativeAmount {
    amount: f64,
    currency: String,
}

/// Latest provider values for one account, accumulated across summary rows.
///
/// IBKR sends one row per tag, so a coherent summary is assembled here and
/// converted to USD only when a snapshot is taken.
#[derive(Clone, Debug, Default, PartialEq)]
struct AccountSummaryState {
    values: HashMap<&'static str, NativeAmount>,
    /// Raw positive `ExchangeRate` of the USD ledger, read by [`usd_per_base_unit`].
    usd_ledger_rate: Option<f64>,
}

impl AccountSummaryState {
    /// Records one provider row for `account_ref`.
    ///
    /// Returns whether a tracked value or the USD exchange rate changed. Rows
    /// for other accounts and untracked tags are ignored; a blank value clears
    /// the tag because IBKR no longer reports it. A malformed secondary value
    /// (total cash, available funds, gross position or the USD rate) is logged
    /// and treated as not reported, so it cannot hide a valid net liquidation.
    ///
    /// # Errors
    ///
    /// Returns a contract error only for a malformed or non-finite net
    /// liquidation, the one value the balance cannot do without.
    fn apply(&mut self, summary: &AccountSummary, account_ref: &str) -> Result<bool, GatewayError> {
        if summary.account != account_ref {
            return Ok(false);
        }
        if ledger_tag_name(&summary.tag) == EXCHANGE_RATE_TAG {
            if !summary.currency.trim().eq_ignore_ascii_case("USD") {
                return Ok(false);
            }
            let rate = parse_secondary_summary_amount(&summary.value, EXCHANGE_RATE_TAG)
                .filter(|rate| *rate > 0.0);
            let changed = self.usd_ledger_rate != rate;
            self.usd_ledger_rate = rate;
            return Ok(changed);
        }
        let Some(tag) = ACCOUNT_SUMMARY_VALUE_TAGS
            .into_iter()
            .find(|tag| *tag == summary.tag)
        else {
            return Ok(false);
        };
        let amount = if tag == AccountSummaryTags::NET_LIQUIDATION {
            parse_summary_amount(&summary.value, tag)?
        } else {
            parse_secondary_summary_amount(&summary.value, tag)
        };
        let next = amount.map(|amount| NativeAmount {
            amount,
            currency: summary.currency.trim().to_string(),
        });
        let changed = self.values.get(tag) != next.as_ref();
        match next {
            Some(value) => {
                self.values.insert(tag, value);
            }
            None => {
                self.values.remove(tag);
            }
        }
        Ok(changed)
    }

    /// Whether IBKR has reported net liquidation for the account.
    fn has_net_liquidation(&self) -> bool {
        self.values
            .contains_key(AccountSummaryTags::NET_LIQUIDATION)
    }

    /// Currency of the non-ledger summary rows, which IBKR reports in base currency.
    fn base_currency(&self) -> Option<&str> {
        ACCOUNT_SUMMARY_VALUE_TAGS
            .into_iter()
            .find_map(|tag| self.values.get(tag))
            .map(|value| value.currency.as_str())
    }

    /// US dollars per one unit of `currency`, when IBKR provided enough data.
    fn usd_per_unit(&self, currency: &str) -> Option<f64> {
        let (major, minor_units) = currency_major_unit(currency)?;
        let major_rate = if major == "USD" {
            1.0
        } else {
            let base = self.base_currency().and_then(currency_major_unit)?;
            if base.0 != major {
                return None;
            }
            usd_per_base_unit(self.usd_ledger_rate?)?
        };
        let rate = major_rate / minor_units;
        rate.is_finite().then_some(rate)
    }

    fn usd_value(&self, tag: &str) -> Option<f64> {
        let value = self.values.get(tag)?;
        let usd = value.amount * self.usd_per_unit(&value.currency)?;
        usd.is_finite().then_some(usd)
    }

    /// USD-normalized view of the accumulated values.
    fn summary(&self) -> AccountValueSummary {
        let net_liquidation = self.values.get(AccountSummaryTags::NET_LIQUIDATION);
        AccountValueSummary {
            net_liquidation_usd: self.usd_value(AccountSummaryTags::NET_LIQUIDATION),
            total_cash_usd: self.usd_value(AccountSummaryTags::TOTAL_CASH_VALUE),
            available_funds_usd: self.usd_value(AccountSummaryTags::AVAILABLE_FUNDS),
            gross_position_value_usd: self.usd_value(AccountSummaryTags::GROSS_POSITION_VALUE),
            native_currency: net_liquidation.map(|value| value.currency.clone()),
            native_net_liquidation: net_liquidation.map(|value| value.amount),
            fx_rate_to_usd: net_liquidation.and_then(|value| self.usd_per_unit(&value.currency)),
        }
    }

    /// Builds the balance update for `account_ref`.
    ///
    /// # Errors
    ///
    /// Returns an availability error when net liquidation is missing or IBKR
    /// did not provide the exchange rate needed to express it in USD. The
    /// value is never relabelled as dollars.
    fn balance(&self, account_ref: &str) -> Result<AccountBalance, GatewayError> {
        let summary = self.summary();
        let Some(balance_usd) = summary.net_liquidation_usd else {
            return Err(GatewayError::Unavailable(match &summary.native_currency {
                Some(currency) => format!(
                    "IBKR reported net liquidation in {currency} without a USD exchange rate"
                ),
                None => "IBKR did not report net liquidation for the account".to_string(),
            }));
        };
        Ok(AccountBalance {
            account_ref: account_ref.to_string(),
            balance_usd,
            summary,
        })
    }
}

/// Parses one account-summary amount; a blank value means "not reported".
fn parse_summary_amount(value: &str, tag: &str) -> Result<Option<f64>, GatewayError> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    let amount = value.parse::<f64>().map_err(|_| {
        GatewayError::Contract(format!("IBKR returned an invalid {tag} account value"))
    })?;
    if !amount.is_finite() {
        return Err(GatewayError::Contract(format!(
            "IBKR returned a non-finite {tag} account value"
        )));
    }
    Ok(Some(amount))
}

/// Parses an account-summary amount the balance can do without.
///
/// A malformed or non-finite value is logged and read as "not reported", so
/// the update still carries net liquidation with this field set to `null`.
fn parse_secondary_summary_amount(value: &str, tag: &str) -> Option<f64> {
    parse_summary_amount(value, tag).unwrap_or_else(|error| {
        tracing::warn!(tag, %error, "ignoring a malformed IBKR account summary value");
        None
    })
}

/// Resolves a currency label to its ISO major currency and minor units per major unit.
///
/// Pence-quoted sterling (`GBp`, also written `GBX`) is 1/100 of `GBP`. The
/// lowercase `p` is significant, so plain `GBP` is never read as pence. Returns
/// `None` for labels that are not three-letter currency codes.
fn currency_major_unit(currency: &str) -> Option<(String, f64)> {
    let currency = currency.trim();
    if currency == "GBp" || currency.eq_ignore_ascii_case("GBX") {
        return Some(("GBP".to_string(), 100.0));
    }
    (currency.len() == 3
        && currency
            .chars()
            .all(|character| character.is_ascii_alphabetic()))
    .then(|| (currency.to_ascii_uppercase(), 1.0))
}

/// Long-lived provider subscription for one IBKR stock candle series.
pub struct CandleSubscription {
    subscription: Subscription<HistoricalBarUpdate>,
    updates: FilterDataStream<Subscription<HistoricalBarUpdate>>,
    /// The connection's unrouted TWS notices, which say when IB Gateway
    /// lost the market-data connection the request rides on.
    notices: NoticeStream,
    timeframe_ms: i64,
}

/// Long-lived provider market-data subscription for one IBKR stock quote.
///
/// Each [`StockQuoteSubscription::next`] call yields the full normalized quote
/// after any change to its prices, last-trade time, or market-data mode.
pub struct StockQuoteSubscription {
    line: IbkrStockQuoteLine,
    notices: NoticeStream,
    state: StockQuoteState,
    /// The contract's tick rules once a lookup succeeds; dropping the
    /// subscription stops the lookup.
    price_rules: QuoteRules,
    /// When a delayed line is next requested again.
    delayed_recheck: DelayedQuoteRecheck,
}

/// Re-request schedule for a stock quote line IBKR serves delayed.
///
/// The deadline is armed by the first wait that starts on a delayed quote,
/// or on a re-requested line whose mode is not known yet, and kept across
/// waits, so a steady stream of delayed ticks cannot postpone it. Each
/// re-request that does not turn the line non-delayed doubles the next
/// interval up to `max_interval`; a non-delayed mode resets it.
#[derive(Debug)]
struct DelayedQuoteRecheck {
    interval: Duration,
    max_interval: Duration,
    /// Re-requests since the line was last seen not delayed.
    attempts: u32,
    /// Armed while waiting on a delayed quote, or on a re-requested line
    /// whose mode is not known yet; cleared once the line is not delayed.
    deadline: Option<tokio::time::Instant>,
}

impl DelayedQuoteRecheck {
    fn new(interval: Duration, max_interval: Duration) -> Self {
        Self {
            interval,
            max_interval,
            attempts: 0,
            deadline: None,
        }
    }

    /// Returns the re-request deadline for a quote in `data_type`.
    ///
    /// A delayed quote arms the deadline if none is set, and so does an
    /// unknown mode after a re-request, so a new line that never reports
    /// its mode is still requested again. A known non-delayed mode clears
    /// the deadline and the backoff. A fresh line of unknown mode waits for
    /// IBKR's report without a deadline.
    fn deadline_for(&mut self, data_type: Option<QuoteDataType>) -> Option<tokio::time::Instant> {
        match data_type {
            Some(data_type) if !is_delayed_quote(data_type) => {
                self.attempts = 0;
                self.deadline = None;
                None
            }
            None if self.attempts == 0 => None,
            _ => {
                let interval = self
                    .interval
                    .saturating_mul(2_u32.saturating_pow(self.attempts))
                    .min(self.max_interval);
                Some(
                    *self
                        .deadline
                        .get_or_insert_with(|| tokio::time::Instant::now() + interval),
                )
            }
        }
    }

    /// Records that the deadline fired and the line is being requested again.
    fn fired(&mut self) {
        self.attempts = self.attempts.saturating_add(1);
        self.deadline = None;
    }
}

/// Whether a quote mode is delayed exchange data, frozen or not.
fn is_delayed_quote(data_type: QuoteDataType) -> bool {
    matches!(
        data_type,
        QuoteDataType::Delayed | QuoteDataType::DelayedFrozen
    )
}

/// The contract's tick rules as a background lookup reports them.
struct QuoteRules {
    receiver: tokio::sync::watch::Receiver<Option<Vec<PriceIncrementRule>>>,
    /// Whether the lookup task can still report.
    open: bool,
}

impl QuoteRules {
    fn new(receiver: tokio::sync::watch::Receiver<Option<Vec<PriceIncrementRule>>>) -> Self {
        Self {
            receiver,
            open: true,
        }
    }
}

impl StockQuoteSubscription {
    /// Cancels the provider market-data request and waits for the request to be sent.
    pub async fn cancel(&self) {
        self.line.subscription.cancel().await;
    }

    /// Waits for the next changed quote.
    ///
    /// IBKR controls the update cadence and only sends changed fields, so a
    /// quiet market yields nothing while its quote ages. A live quote that
    /// receives no provider item at all for [`LIVE_QUOTE_IDLE_TIMEOUT`] is
    /// resubscribed in place on the same connection and contract; that is
    /// not an outage, so nothing is returned for it unless the resubscribe
    /// itself fails. A delayed quote's line is requested again the same way
    /// after [`DELAYED_QUOTE_RECHECK_INTERVAL`], backing off while it stays
    /// delayed, so it turns live once IBKR can serve live data.
    ///
    /// # Errors
    ///
    /// Returns a provider error when IBKR ends the subscription with an
    /// error, for example a missing contract definition. Returns an
    /// availability error when TWS reports lost market-data connectivity
    /// (1100, 1101, 1300). Returns the resubscribe's error when an idle or
    /// delayed line cannot be replaced. The caller then reports the outage and
    /// resubscribes from scratch.
    ///
    /// When the contract's tick rules arrive, the current quote is returned
    /// again with them, so a quiet market does not wait for its next tick.
    pub async fn next(&mut self) -> Option<Result<StockQuote, GatewayError>> {
        next_stock_quote_resubscribing(
            &mut self.line,
            self.notices.stream(),
            &mut self.state,
            &mut self.price_rules,
            current_time_ms,
            LIVE_QUOTE_IDLE_TIMEOUT,
            &mut self.delayed_recheck,
        )
        .await
    }
}

/// One stock quote market-data line that can be replaced in place.
///
/// The seam lets the resubscribe policy be tested without a Gateway.
trait StockQuoteLine {
    /// Provider items of the current line.
    type Ticks: Stream<Item = Result<SubscriptionItem<TickTypes>, ibapi::Error>> + Unpin;

    /// Current line's provider items.
    fn ticks(&mut self) -> &mut Self::Ticks;

    /// Cancels the current line and opens a new one for the same contract.
    fn resubscribe(&mut self) -> impl Future<Output = Result<(), GatewayError>> + Send;
}

/// Live IBKR market-data line for one resolved stock contract.
struct IbkrStockQuoteLine {
    client: Arc<Client>,
    contract: Contract,
    market_data_mode: Arc<Mutex<()>>,
    subscription: Subscription<TickTypes>,
}

impl StockQuoteLine for IbkrStockQuoteLine {
    type Ticks = Subscription<TickTypes>;

    fn ticks(&mut self) -> &mut Self::Ticks {
        &mut self.subscription
    }

    /// Reuses the connection and resolved contract, so an idle line costs
    /// one cancel and one market-data request rather than a reconnect and a
    /// contract lookup.
    ///
    /// The mode lock is taken before the old line is cancelled, so the stock
    /// is without a line only for the cancel, the mode switch and one
    /// request, never while another request holds the mode.
    async fn resubscribe(&mut self) -> Result<(), GatewayError> {
        let held = lock_market_data_mode(&self.market_data_mode).await?;
        self.subscription.cancel().await;
        self.subscription = subscribe_stock_quote_line(&self.client, &self.contract, &held).await?;
        Ok(())
    }
}

/// Proof that the caller holds the gateway's market-data mode lock.
type MarketDataModeGuard<'a> = tokio::sync::MutexGuard<'a, ()>;

/// Waits for the connection-wide market-data mode lock.
///
/// Every holder keeps it only for one mode switch and one market-data
/// request, together bounded by `QUOTE_TIMEOUT`, so a wait longer than that
/// means the provider socket has stalled.
///
/// # Errors
///
/// Returns an availability error when the lock is not free within
/// `QUOTE_TIMEOUT`.
async fn lock_market_data_mode(
    market_data_mode: &Mutex<()>,
) -> Result<MarketDataModeGuard<'_>, GatewayError> {
    tokio::time::timeout(QUOTE_TIMEOUT, market_data_mode.lock())
        .await
        .map_err(|_| GatewayError::Unavailable("IBKR market data mode timed out".to_string()))
}

/// Switches IBKR's connection-wide market-data mode, then sends one request.
///
/// TWS applies the mode that is current when a `reqMktData` arrives, so the
/// caller's lock only has to cover the switch and the send. The caller
/// releases it as soon as this returns and reads the ticks afterwards. Both
/// steps share one `QUOTE_TIMEOUT`, which bounds how long any holder keeps
/// the lock.
///
/// # Errors
///
/// Returns an availability error when the two steps do not finish within
/// `QUOTE_TIMEOUT`, or the provider error either step failed with.
async fn send_market_data_request<T>(
    client: &Client,
    _held: &MarketDataModeGuard<'_>,
    mode: MarketDataType,
    label: &str,
    request: impl Future<Output = Result<T, ibapi::Error>>,
) -> Result<T, GatewayError> {
    provider_timeout(QUOTE_TIMEOUT, label, async {
        client
            .switch_market_data_type(mode)
            .await
            .map_err(|error| provider_error("market data mode", error))?;
        request.await.map_err(|error| provider_error(label, error))
    })
    .await
}

/// Opens one market-data line for a stock contract under the held mode lock.
///
/// Delayed-frozen asks for real-time data first and falls back to delayed or
/// frozen values when the account lacks a live subscription or the market is
/// closed.
async fn subscribe_stock_quote_line(
    client: &Client,
    contract: &Contract,
    held: &MarketDataModeGuard<'_>,
) -> Result<Subscription<TickTypes>, GatewayError> {
    send_market_data_request(
        client,
        held,
        MarketDataType::DelayedFrozen,
        "stock quote",
        client.market_data(contract).subscribe(),
    )
    .await
}

impl CandleSubscription {
    /// Cancels the provider historical-data stream and waits for the request to be sent.
    pub async fn cancel(&self) {
        self.subscription.cancel().await;
    }

    /// Waits for the latest initial candle or the next provider-paced update.
    ///
    /// A keep-up-to-date request delivers nothing once IB Gateway loses its
    /// market-data connection (1100, 1101, 1300), yet IBKR never ends it, so
    /// those notices end the wait with an availability error and the caller
    /// requests the series again. An update bar that cannot be normalized is
    /// skipped; the next one replaces it.
    ///
    /// # Errors
    ///
    /// Returns a provider error when the initial history has no usable bar
    /// or IBKR ends the stream with an error, and an
    /// availability error for lost market-data connectivity.
    pub async fn next(&mut self) -> Option<Result<Candle, GatewayError>> {
        next_candle(
            &mut self.updates,
            self.notices.stream(),
            self.timeframe_ms,
            || Utc::now().timestamp_millis(),
        )
        .await
    }
}

/// Waits for the next candle of a keep-up-to-date historical stream.
///
/// See [`CandleSubscription::next`]; the streams are parameters so the
/// policy can be tested without a Gateway.
async fn next_candle<S, Ns, N>(
    updates: &mut S,
    mut notices: Ns,
    timeframe_ms: i64,
    now_ms: N,
) -> Option<Result<Candle, GatewayError>>
where
    S: Stream<Item = Result<HistoricalBarUpdate, ibapi::Error>> + Unpin,
    Ns: Stream<Item = ibapi::Notice> + Unpin,
    N: Fn() -> i64,
{
    let mut notices_open = true;
    loop {
        let update = tokio::select! {
            update = updates.next() => match update? {
                Ok(update) => update,
                Err(error) => return Some(Err(provider_error("historical data stream", error))),
            },
            notice = notices.next(), if notices_open => {
                match notice {
                    Some(notice) if QUOTE_CONNECTIVITY_LOSS_CODES.contains(&notice.code) => {
                        return Some(Err(GatewayError::Unavailable(format!(
                            "IBKR market data connection was interrupted ({})",
                            notice.code
                        ))));
                    }
                    Some(_) => {}
                    None => notices_open = false,
                }
                continue;
            }
        };
        match update {
            HistoricalBarUpdate::Historical(history) => {
                let Some(mut candle) = history.bars.iter().filter_map(normalize_bar).next_back()
                else {
                    // An empty history says nothing about the contract: IBKR
                    // may have no bars yet, so the series is requested again.
                    return Some(Err(GatewayError::Provider(
                        "IBKR returned no usable streaming candles".to_string(),
                    )));
                };
                candle.is_snapshot = Some(true);
                candle.confirmed = candle.timestamp.saturating_add(timeframe_ms) <= now_ms();
                return Some(Ok(candle));
            }
            HistoricalBarUpdate::Update(bar) => {
                let Some(mut candle) = normalize_bar(&bar) else {
                    tracing::warn!("skipping an IBKR streaming candle that cannot be normalized");
                    continue;
                };
                candle.is_snapshot = Some(false);
                candle.confirmed = false;
                return Some(Ok(candle));
            }
            HistoricalBarUpdate::End { .. } => {}
        }
    }
}

impl AccountBalanceSubscription {
    /// Cancels the provider account-summary request and waits for the request to be sent.
    pub async fn cancel(&self) {
        self.subscription.cancel().await;
    }

    /// Waits for the initial account summary, then for each changed value.
    ///
    /// The first call collects rows until IBKR's initial snapshot-end marker,
    /// so the four summary values and the USD exchange rate arrive as one
    /// coherent update. Later calls return whenever a tracked value or the
    /// exchange rate changes; IBKR controls that cadence.
    ///
    /// # Errors
    ///
    /// Returns a contract error for a malformed net liquidation, an
    /// availability error when net liquidation cannot be expressed in USD or
    /// the initial snapshot times out, or a classified provider error when the
    /// stream fails.
    pub async fn next(&mut self) -> Option<Result<AccountBalance, GatewayError>> {
        if self.initial_snapshot_seen {
            return match apply_until_account_change(
                &mut self.summaries,
                &mut self.state,
                &self.account_ref,
            )
            .await
            {
                Ok(true) => Some(self.state.balance(&self.account_ref)),
                Ok(false) => None,
                Err(error) => Some(Err(error)),
            };
        }
        let initial = tokio::time::timeout(
            READ_TIMEOUT,
            apply_until_snapshot_end(&mut self.summaries, &mut self.state, &self.account_ref),
        )
        .await;
        match initial {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => return None,
            Ok(Err(error)) => return Some(Err(error)),
            // A snapshot whose end marker is late still has usable rows.
            Err(_) if self.state.has_net_liquidation() => {}
            Err(_) => {
                return Some(Err(GatewayError::Unavailable(
                    "IBKR initial account summary timed out".to_string(),
                )));
            }
        }
        self.initial_snapshot_seen = true;
        Some(self.state.balance(&self.account_ref))
    }
}

/// Provider state resolved before an order crosses the submission boundary.
struct PreparedOrder {
    client: Arc<Client>,
    account: String,
    details: ContractDetails,
    order_id: i32,
    /// Tick-aligned bracket children, empty for a plain order.
    protection: Vec<AlignedProtectionLeg>,
    /// Where a reduce-only exit goes beside the position's other exits.
    exit: Option<NewExitPlan>,
}

/// One bracket child after its price was moved onto the contract's increment.
#[derive(Clone, Debug, PartialEq)]
struct AlignedProtectionLeg {
    kind: ProtectionLegKind,
    price: f64,
    customer_order_id: String,
}

impl Debug for Gateway {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Gateway")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Gateway {
    /// Construct one stateful TWS API client facade.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration is empty or unsafe.
    pub fn new(config: GatewayConfig) -> Result<Self, GatewayError> {
        GatewayConfig::new(config.addresses.clone(), config.client_id)?;
        Ok(Self {
            config,
            active: Mutex::new(None),
            operation: Arc::new(Mutex::new(())),
            market_data_mode: Arc::new(Mutex::new(())),
            pending_orders: Arc::new(Mutex::new(HashMap::new())),
            snapshots: Arc::new(Mutex::new(())),
            previews: Mutex::new(()),
            option_reads: Mutex::new(()),
            history_reads: Mutex::new(()),
            connection_generation: std::sync::atomic::AtomicU64::new(0),
            detections: Mutex::new(()),
            market_rules: Arc::new(MarketRuleCache::default()),
            server_link: Mutex::new(None),
            order_events: Mutex::new(None),
        })
    }

    /// Detect a running IB Gateway without selecting an account or retaining a client.
    ///
    /// # Errors
    ///
    /// Returns an availability error when no configured Gateway accepts a TWS
    /// API connection or exposes at least one managed account.
    pub async fn detect(&self) -> Result<GatewayDetection, GatewayError> {
        let _detection = self.detections.lock().await;
        let (client, accounts) = self
            .connect_new_for_account(None, self.config.detection_client_id())
            .await?;
        client.disconnect().await;
        if accounts.is_empty() {
            return Err(GatewayError::Unavailable(
                "IB Gateway returned no managed accounts".to_string(),
            ));
        }
        Ok(GatewayDetection::Connected {
            message: "IB Gateway TWS API is connected".to_string(),
            accounts,
        })
    }

    /// Inspect managed accounts and select the requested accessible account.
    ///
    /// The probe asks IB Gateway for its managed accounts on the shared
    /// connection, so a live Gateway answers it in about one round trip
    /// (plus a connect when there is no connection yet). It takes no
    /// operation lock, because it changes nothing and must not wait behind an
    /// order, and a slow answer fails only the probe, never the connection
    /// other reads and streams are using.
    ///
    /// # Errors
    ///
    /// Returns an error for transport failures, a Gateway that does not answer
    /// within the probe timeout, or ambiguous/missing account selection.
    pub async fn probe(&self, account_ref: Option<String>) -> Result<ProbeResponse, GatewayError> {
        let (client, _) = self.connect_for_account(account_ref.as_deref()).await?;
        let accounts = load_managed_accounts_within(&client, PROBE_TIMEOUT).await?;
        let account = select_account(&accounts, account_ref.as_deref())?;
        Ok(ProbeResponse {
            version: PROTOCOL_VERSION,
            provider: "ibkr",
            ok: true,
            status: "connected".to_string(),
            message: "IB Gateway TWS API is connected".to_string(),
            account_ref: Some(account),
        })
    }

    /// Fetch an authoritative position and working-order snapshot for one account.
    ///
    /// The read is retried once only when connection setup fails before a
    /// provider subscription is established. The returned rows retain IBKR
    /// contract and order identifiers so later local actions do not guess from
    /// display symbols.
    ///
    /// # Errors
    ///
    /// Returns an error for unavailable sessions, ambiguous account selection,
    /// rejected subscriptions, timeouts, or malformed provider values.
    pub async fn account_state(
        &self,
        request: AccountStateRequest,
    ) -> Result<AccountStateResponse, GatewayError> {
        if request.version != PROTOCOL_VERSION {
            return Err(GatewayError::Input(format!(
                "account-state protocol version must be {PROTOCOL_VERSION}"
            )));
        }
        // Provider snapshots can each wait for READ_TIMEOUT. Keep those reads
        // outside the mutation mutex so polling cannot starve an order or cancel.
        self.read_reconnecting_once(|| self.account_state_once(request.account_ref.as_deref()))
            .await
    }

    async fn account_state_once(
        &self,
        requested_account_ref: Option<&str>,
    ) -> Result<AccountStateResponse, GatewayError> {
        let (client, accounts) = self.connect_for_account(requested_account_ref).await?;
        let account_ref = select_account(&accounts, requested_account_ref)?;
        let positions = {
            let _snapshots = self.snapshots.lock().await;
            collect_account_positions(&client, &account_ref).await?
        };
        let orders = {
            let _snapshots = self.snapshots.lock().await;
            collect_account_orders(&client, &account_ref).await?
        };
        let server_link = self
            .server_link
            .lock()
            .await
            .as_ref()
            .and_then(|watch| watch.link_of(&client))
            .unwrap_or(ServerLink::Connected);
        Ok(AccountStateResponse {
            version: PROTOCOL_VERSION,
            provider: "ibkr",
            account_ref,
            positions,
            orders,
            server_link,
        })
    }

    /// Cancel one local-session IBKR order without retrying after the send boundary.
    ///
    /// IBKR cancels every order of an OCA group when one is cancelled, so an
    /// order whose group holds other exits of a held position has those
    /// siblings re-placed into a fresh group first
    /// (`linked_exits::LinkedSession::cancel_keeping_siblings`); cancelling a take profit
    /// keeps its stop loss.
    ///
    /// # Errors
    ///
    /// Returns an error only when validation or connection setup fails before
    /// cancellation is sent. Any uncertain post-send outcome is returned as an
    /// `indeterminate` response for explicit reconciliation.
    pub async fn cancel_order(
        &self,
        request: CancelOrderRequest,
    ) -> Result<OrderResponse, GatewayError> {
        validate_cancel_order_request(&request)?;
        let requested_account = request
            .account_ref
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                GatewayError::Input("accountRef is required for cancellation".to_string())
            })?;
        let operation = tokio::time::timeout(
            ORDER_OPERATION_LOCK_TIMEOUT,
            Arc::clone(&self.operation).lock_owned(),
        )
        .await
        .map_err(|_| {
            GatewayError::Unavailable(
                "IBKR cancellation could not start before its deadline".to_string(),
            )
        })?;
        let order_id = request.order_id;
        let client_id = self.config.client_id;
        // Connection, snapshots and the next order id share one deadline, so
        // a relinking cancellation still answers inside the caller's 30 s.
        let prepared = tokio::time::timeout(ORDER_PREPARATION_TIMEOUT, async {
            let (client, accounts) = self
                .connect_for_account(Some(requested_account.as_str()))
                .await?;
            let account = select_account(&accounts, Some(requested_account.as_str()))?;
            let all_open = {
                let _snapshots = self.snapshots.lock().await;
                collect_order_snapshot(&client, OrderSnapshot::AllOpen).await?
            };
            let working = working_orders(&all_open, &account);
            let Some(target) = own_working_order(&working, client_id, order_id).cloned() else {
                return Ok::<_, GatewayError>((client, account, None));
            };
            if target.order.oca_group.is_empty() {
                // A loose order cancels alone; nothing else to read.
                return Ok((
                    client,
                    account,
                    Some((
                        CancelPlan::Plain {
                            cascades: Vec::new(),
                        },
                        None,
                    )),
                ));
            }
            let position = {
                let _snapshots = self.snapshots.lock().await;
                read_position(&client, &account, target.contract_id).await?
            };
            let book = ExitBook::new(working, target.contract_id, position, client_id);
            let plan = match plan_cancel(&book, order_id, &fresh_oca_group()) {
                Ok(plan) => plan,
                Err(reason) => {
                    return Ok((client, account, Some((CancelPlan::Refused(reason), None))));
                }
            };
            let relink_from = match &plan {
                CancelPlan::Relink { .. } => Some((
                    book,
                    client
                        .next_valid_order_id()
                        .await
                        .map_err(|error| provider_error("next order id", error))?,
                )),
                _ => None,
            };
            Ok((client, account, Some((plan, relink_from))))
        })
        .await
        .map_err(|_| {
            GatewayError::Unavailable(
                "IBKR cancellation preparation timed out before submission".to_string(),
            )
        })??;
        let (client, account, Some((plan, relink_from))) = prepared else {
            let (_, account, _) = prepared;
            return Ok(cancel_response(
                &account,
                order_id,
                false,
                OrderOutcomeStatus::Rejected,
                "IBKR order is not open for the selected account",
            ));
        };
        match (plan, relink_from) {
            (CancelPlan::Refused(reason), _) => Ok(cancel_response(
                &account,
                order_id,
                false,
                OrderOutcomeStatus::Rejected,
                &format!("IBKR order {order_id} was not cancelled: {reason}"),
            )),
            (CancelPlan::Relink { group, relink }, Some((book, first_order_id))) => {
                let snapshots = Arc::clone(&self.snapshots);
                // The task keeps the operation lock and finishes re-placing
                // and cancelling even if the caller stops waiting.
                let task = tokio::spawn(async move {
                    let _operation = operation;
                    let session = LinkedSession::new(
                        &client,
                        &account,
                        client_id,
                        &snapshots,
                        linked_exits::LINKED_EXIT_BUDGET,
                    );
                    session
                        .cancel_keeping_siblings(&book, order_id, &group, &relink, first_order_id)
                        .await
                });
                Ok(task.await.unwrap_or_else(|error| {
                    cancel_indeterminate_response(
                        requested_account,
                        order_id,
                        &format!("the cancellation task failed: {error}"),
                    )
                }))
            }
            (CancelPlan::Relink { .. }, None) => Ok(cancel_response(
                &account,
                order_id,
                false,
                OrderOutcomeStatus::Rejected,
                &format!(
                    "IBKR order {order_id} was not cancelled: its linked exits could not be prepared for re-placing"
                ),
            )),
            (CancelPlan::Plain { cascades }, _) => {
                let deadline = tokio::time::Instant::now()
                    + ORDER_SUBMISSION_TIMEOUT
                    + ORDER_ACKNOWLEDGEMENT_TIMEOUT;
                let mut response = cancel_outcome_response(
                    &account,
                    order_id,
                    cancel_and_confirm(&client, order_id, deadline).await,
                );
                drop(operation);
                if response.ok && !cascades.is_empty() {
                    response.message = format!(
                        "{}. IBKR also cancelled the linked orders {} (OCA group)",
                        response.message,
                        linked_exits::order_names(cascades.iter().map(|order| order.order_id)),
                    );
                }
                Ok(response)
            }
        }
    }

    /// Subscribes to the selected account's USD-normalized account summary.
    ///
    /// One provider request carries net liquidation, total cash, available
    /// funds, gross position value, and the USD ledger whose exchange rate
    /// converts a non-USD base currency to dollars.
    ///
    /// # Errors
    ///
    /// Returns an error for transport failures, ambiguous or inaccessible
    /// account selection, or a rejected account-summary subscription.
    pub async fn account_balance_stream(
        &self,
        account_ref: Option<String>,
    ) -> Result<AccountBalanceSubscription, GatewayError> {
        self.read_reconnecting_once(|| self.account_balance_stream_once(account_ref.as_deref()))
            .await
    }

    async fn account_balance_stream_once(
        &self,
        account_ref: Option<&str>,
    ) -> Result<AccountBalanceSubscription, GatewayError> {
        let (client, accounts) = self.connect_for_account(account_ref).await?;
        let account_ref = select_account(&accounts, account_ref)?;
        let subscription = client
            .account_summary(
                &AccountGroup("All".to_string()),
                &ACCOUNT_SUMMARY_REQUEST_TAGS,
            )
            .await
            .map_err(|error| provider_error("account summary", error))?;
        let summaries = subscription.clone().filter_data();
        Ok(AccountBalanceSubscription {
            account_ref,
            subscription,
            summaries,
            state: AccountSummaryState::default(),
            initial_snapshot_seen: false,
        })
    }

    /// Fetch and normalize bounded historical candles.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid inputs, unavailable sessions, unsupported
    /// timeframes, or unusable provider data.
    pub async fn candles(&self, request: CandleRequest) -> Result<Vec<Candle>, GatewayError> {
        tokio::time::timeout(HISTORY_READ_BUDGET, async {
            let _history = self.history_reads.lock().await;
            self.read_reconnecting_once(|| self.candles_once(&request))
                .await
        })
        .await
        .map_err(|_| GatewayError::Provider(history_budget_exceeded("historical candles")))?
    }

    async fn candles_once(&self, request: &CandleRequest) -> Result<Vec<Candle>, GatewayError> {
        let symbol = normalized_symbol(&request.symbol)?;
        let (client, _) = self.connect_for_account(None).await?;
        let contract = history_stock_contract(&client, &symbol, request.conid).await?;
        let bar_size = history_bar(&request.timeframe)?;
        let limit = request.limit.unwrap_or(500).clamp(1, MAX_HISTORY_POINTS);
        let fallback_ms = history_bar_millis(&request.timeframe)?.saturating_mul(limit as i64);
        let duration = history_duration(request.from, request.to, fallback_ms);
        let end = history_end(request.to)?;
        let response = tokio::time::timeout(
            READ_TIMEOUT,
            client
                .historical_data(&contract, bar_size)
                .what_to_show(HistoricalWhatToShow::Trades)
                .trading_hours(TradingHours::Extended)
                .duration(duration)
                .ending(end)
                .fetch(),
        )
        .await
        .map_err(|_| GatewayError::Unavailable("IBKR historical data timed out".to_string()))?;
        let response = match response {
            Ok(response) => response,
            Err(error) if is_empty_historical_data_error(&error) => return Ok(Vec::new()),
            Err(error) => return Err(provider_error("historical data", error)),
        };
        let normalized = response
            .bars
            .iter()
            .filter_map(normalize_bar)
            .collect::<Vec<_>>();
        // Bars that are all malformed are a provider fault; well-formed bars
        // that all fall outside the window (a weekend, a long halt) are an
        // empty window, which charts answer by searching further back.
        if normalized.is_empty() && !response.bars.is_empty() {
            return Err(GatewayError::Contract(
                "IBKR returned no usable historical candles".to_string(),
            ));
        }
        let mut candles = normalized
            .into_iter()
            .filter(|candle| request.from.is_none_or(|from| candle.timestamp >= from))
            .filter(|candle| request.to.is_none_or(|to| candle.timestamp < to))
            .collect::<Vec<_>>();
        candles.sort_by_key(|candle| candle.timestamp);
        if candles.len() > limit {
            candles.drain(..candles.len() - limit);
        }
        Ok(candles)
    }

    /// Subscribes to provider-paced updates for one IBKR stock candle series.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid inputs, unavailable sessions, unsupported
    /// timeframes, or a rejected historical-data stream.
    pub async fn candle_stream(
        &self,
        request: CandleRequest,
    ) -> Result<CandleSubscription, GatewayError> {
        tokio::time::timeout(HISTORY_READ_BUDGET, async {
            let _history = self.history_reads.lock().await;
            self.read_reconnecting_once(|| self.candle_stream_once(&request))
                .await
        })
        .await
        .map_err(|_| GatewayError::Unavailable(history_budget_exceeded("candle stream setup")))?
    }

    async fn candle_stream_once(
        &self,
        request: &CandleRequest,
    ) -> Result<CandleSubscription, GatewayError> {
        let symbol = normalized_symbol(&request.symbol)?;
        let (client, _) = self.connect_for_account(None).await?;
        let contract = history_stock_contract(&client, &symbol, request.conid).await?;
        let bar_size = history_bar(&request.timeframe)?;
        let timeframe_ms = history_bar_millis(&request.timeframe)?;
        let limit = request.limit.unwrap_or(500).clamp(1, MAX_HISTORY_POINTS);
        let duration = history_duration(None, None, timeframe_ms.saturating_mul(limit as i64));
        // Subscribed before the request, so a connectivity notice that lands
        // while it is sent is not missed.
        let notices = client
            .notice_stream()
            .map_err(|error| provider_error("notice stream", error))?;
        let subscription = client
            .historical_data(&contract, bar_size)
            .what_to_show(HistoricalWhatToShow::Trades)
            .trading_hours(TradingHours::Extended)
            .duration(duration)
            .stream()
            .await
            .map_err(|error| provider_error("historical data stream", error))?;
        Ok(CandleSubscription {
            updates: subscription.clone().filter_data(),
            subscription,
            notices,
            timeframe_ms,
        })
    }

    /// Subscribes to streaming top-of-book quotes for one IBKR stock contract.
    ///
    /// The connection requests IBKR's delayed-frozen market-data mode, which
    /// returns live data to entitled accounts and falls back to delayed or
    /// frozen data otherwise. Each quote reports the mode IBKR actually used.
    ///
    /// Setup never takes the order mutex and never resets the shared
    /// connection: a slow contract lookup must not delay an order, and one
    /// quote's timeout must not tear down every other stream. A dead client
    /// is replaced by the next connection lookup instead, and the caller's
    /// stream loop retries with backoff.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid inputs, unavailable sessions, unresolved
    /// contracts, or a rejected market-data request.
    pub async fn stock_quote_stream(
        &self,
        request: StockQuoteRequest,
    ) -> Result<StockQuoteSubscription, GatewayError> {
        let symbol = stock_quote_symbol(&request.symbol, request.conid)?;
        let (client, _) = self.connect_for_account(None).await?;
        let contract = provider_timeout(
            READ_TIMEOUT,
            "stock contract details",
            resolve_stock_contract(&client, &symbol, request.conid),
        )
        .await?;
        // The contract's tick rules, so the web app prices limits on the grid
        // order validation uses. Looked up beside the quote and retried until
        // it succeeds; until then quotes carry an empty list, which the web
        // app refuses to price a protected order from.
        let price_rules_lookup = {
            let client = Arc::clone(&client);
            let contract = contract.clone();
            let market_rules = Arc::clone(&self.market_rules);
            spawn_retrying_price_rules(
                move || {
                    let client = Arc::clone(&client);
                    let contract = contract.clone();
                    let market_rules = Arc::clone(&market_rules);
                    async move {
                        provider_timeout(READ_TIMEOUT, "stock price increments", async {
                            let details = first_contract_details(&client, &contract).await?;
                            price_rules(&client, &market_rules, &details).await
                        })
                        .await
                    }
                },
                price_rules_retry_delay,
            )
        };
        let contract = route_stock_quote_contract(contract);
        let notices = client
            .notice_stream()
            .map_err(|error| provider_error("notice stream", error))?;
        let subscription = {
            let held = lock_market_data_mode(&self.market_data_mode).await?;
            subscribe_stock_quote_line(&client, &contract, &held).await?
        };
        let canonical_symbol = contract.symbol.to_string();
        let state = StockQuoteState::new(
            if canonical_symbol.is_empty() {
                symbol
            } else {
                canonical_symbol
            },
            i64::from(contract.contract_id),
            contract.currency.to_string(),
            Vec::new(),
        );
        Ok(StockQuoteSubscription {
            price_rules: QuoteRules::new(price_rules_lookup),
            line: IbkrStockQuoteLine {
                client,
                contract,
                market_data_mode: Arc::clone(&self.market_data_mode),
                subscription,
            },
            notices,
            state,
            delayed_recheck: DelayedQuoteRecheck::new(
                DELAYED_QUOTE_RECHECK_INTERVAL,
                DELAYED_QUOTE_RECHECK_MAX_INTERVAL,
            ),
        })
    }

    /// Subscribes to order status changes and executions of one account.
    ///
    /// Every consumer of the current TWS client shares one provider
    /// order-update subscription (TWS allows one per client); the first
    /// consumer starts it and a changed connection replaces it. The
    /// subscription replays the account's latest statuses and recent
    /// executions before live events. Like quotes, setup never takes the
    /// order mutex and never resets the shared connection.
    ///
    /// # Errors
    ///
    /// Returns an input error for ambiguous or inaccessible account
    /// selection, and an availability error when IB Gateway is unreachable
    /// or refuses the order-update subscription.
    pub async fn order_event_stream(
        &self,
        account_ref: Option<String>,
    ) -> Result<OrderEventSubscription, GatewayError> {
        let (client, accounts) = self.connect_for_account(account_ref.as_deref()).await?;
        let account = select_account(&accounts, account_ref.as_deref())?;
        let mut hub = self.order_events.lock().await;
        if let Some(current) = hub.as_ref()
            && current.serves(&client)
        {
            return Ok(current.subscribe(account));
        }
        // Drop a hub for an old connection before subscribing again.
        *hub = None;
        let started = OrderEventHub::start(&client).await?;
        let subscription = started.subscribe(account);
        *hub = Some(started);
        Ok(subscription)
    }

    /// Fetch a bounded near-the-money option chain with executable quote metadata.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid inputs, unavailable sessions, missing
    /// contracts, or unusable provider responses.
    pub async fn option_chain(
        &self,
        request: OptionChainRequest,
    ) -> Result<OptionChainResponse, GatewayError> {
        let _options = self.option_reads.lock().await;
        tokio::time::timeout(
            OPTION_CHAIN_BUDGET,
            self.read_reconnecting_once(|| self.option_chain_once(&request)),
        )
        .await
        .map_err(|_| GatewayError::Unavailable("IBKR option chain timed out".to_string()))?
    }

    async fn option_chain_once(
        &self,
        request: &OptionChainRequest,
    ) -> Result<OptionChainResponse, GatewayError> {
        let symbol = normalized_symbol(&request.symbol)?;
        if !(1..=MAX_STRIKES_PER_SIDE).contains(&request.max_strikes_per_side) {
            return Err(GatewayError::Input(format!(
                "maxStrikesPerSide must be between 1 and {MAX_STRIKES_PER_SIDE}"
            )));
        }
        let requested_expiry = request
            .expiry
            .as_deref()
            .map(|value| {
                NaiveDate::parse_from_str(value, "%Y-%m-%d")
                    .ok()
                    .filter(|date| date.format("%Y-%m-%d").to_string() == value)
                    .ok_or_else(|| {
                        GatewayError::Input("expiry must be a YYYY-MM-DD date".to_string())
                    })
            })
            .transpose()?;
        let (client, _) = self.connect_for_account(None).await?;
        let mode = &*self.market_data_mode;
        let market_rules = &*self.market_rules;
        let underlying = resolve_stock_contract(&client, &symbol, None).await?;
        let underlying_quote = snapshot_quote(&client, mode, &underlying, false).await?;
        let underlying_price = underlying_quote.reference_price().ok_or_else(|| {
            GatewayError::Contract("IBKR omitted the underlying price".to_string())
        })?;
        let Some(chain) = load_smart_option_chain(&client, &underlying, &symbol).await? else {
            return Ok(OptionChainResponse {
                version: PROTOCOL_VERSION,
                underlying_symbol: symbol,
                underlying_price,
                expirations: Vec::new(),
                contracts: Vec::new(),
            });
        };
        let listed = listed_expiries(&chain.expirations);
        let expiry = match requested_expiry {
            Some(date) => listed
                .iter()
                .find(|(listed, _)| *listed == date)
                .ok_or_else(|| {
                    GatewayError::Contract(format!(
                        "IBKR lists no {symbol} options expiring {}",
                        date.format("%Y-%m-%d")
                    ))
                })?,
            None => listed.first().ok_or_else(|| {
                GatewayError::Contract("IBKR returned no nonexpired option expiry".to_string())
            })?,
        }
        .1
        .clone();
        let expirations = listed
            .iter()
            .map(|(date, _)| date.format("%Y-%m-%d").to_string())
            .collect();
        let later_expiry = requested_expiry
            .is_some_and(|date| listed.first().is_some_and(|(nearest, _)| *nearest != date));
        let candidates_per_side = if later_expiry {
            (request.max_strikes_per_side * REQUESTED_EXPIRY_STRIKE_CANDIDATES)
                .min(MAX_STRIKES_PER_SIDE)
                .max(request.max_strikes_per_side)
        } else {
            request.max_strikes_per_side
        };
        let strikes = select_strikes(&chain.strikes, underlying_price, candidates_per_side);
        let specs = strikes.into_iter().flat_map(|strike| {
            [OptionRight::Call, OptionRight::Put]
                .into_iter()
                .map(move |right| (strike, right))
        });
        let trading_class = chain.trading_class.clone();
        let multiplier = chain.multiplier.clone();
        let contracts = stream::iter(specs)
            .map(|(strike, right)| {
                let client = Arc::clone(&client);
                let symbol = symbol.clone();
                let expiry = expiry.clone();
                let trading_class = trading_class.clone();
                let multiplier = multiplier.clone();
                async move {
                    resolve_option_contract(
                        &client,
                        &symbol,
                        &expiry,
                        strike,
                        right,
                        &trading_class,
                        &multiplier,
                    )
                    .await
                }
            })
            .buffer_unordered(OPTION_CONTRACT_RESOLUTION_CONCURRENCY)
            .filter_map(|result| async move { skip_expected_option_contract_miss(result) })
            .try_collect::<Vec<_>>()
            .await?;
        let contracts = require_option_contracts(contracts, &symbol)?;
        // Only the nearest strikes the expiry actually lists are quoted.
        let contracts =
            keep_nearest_listed_strikes(contracts, underlying_price, request.max_strikes_per_side);
        let normalized = stream::iter(contracts)
            .map(|details| {
                let client = Arc::clone(&client);
                async move { normalize_option_contract(&client, mode, market_rules, details).await }
            })
            .buffer_unordered(OPTION_QUOTE_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        let mut normalized = require_option_contracts(normalized, &symbol)?;
        normalized.sort_by(|left, right| {
            left.expiry
                .cmp(&right.expiry)
                .then_with(|| left.strike.total_cmp(&right.strike))
                .then_with(|| left.right.cmp(&right.right))
        });
        Ok(OptionChainResponse {
            version: PROTOCOL_VERSION,
            underlying_symbol: symbol,
            underlying_price,
            expirations,
            contracts: normalized,
        })
    }

    /// Quote one listed option by contract id.
    ///
    /// The web app prices a capped option order, such as a position close
    /// carrying the venue slippage cap, from this quote, so the quote is read
    /// for each request and never cached. It has the option chain's fields
    /// and tradability rules (`normalize_option_contract`). The response
    /// names the underlying, whose option session applies.
    ///
    /// Like the chain, the read retries once on a fresh connection only when
    /// the shared connection dropped (`read_reconnecting_once`). The whole
    /// read is bounded by `OPTION_QUOTE_BUDGET`, inside the web app's own
    /// deadline.
    ///
    /// # Arguments
    ///
    /// * `request` - Versioned request naming the option's IBKR conid.
    ///
    /// # Returns
    ///
    /// The option's definition, quote and tick rules, and its underlying.
    ///
    /// # Errors
    ///
    /// Returns an input error for a conid that is not a positive 32-bit id,
    /// a contract error when the conid is not a listed option, and an
    /// availability or provider error when IB Gateway cannot quote it in
    /// time.
    pub async fn option_quote(
        &self,
        request: OptionQuoteRequest,
    ) -> Result<OptionQuoteResponse, GatewayError> {
        if request.conid <= 0 || i32::try_from(request.conid).is_err() {
            return Err(GatewayError::Input(
                "option quote conid must be a positive IBKR contract id".to_string(),
            ));
        }
        tokio::time::timeout(
            OPTION_QUOTE_BUDGET,
            self.read_reconnecting_once(|| self.option_quote_once(&request)),
        )
        .await
        .map_err(|_| GatewayError::Unavailable("IBKR option quote timed out".to_string()))?
    }

    async fn option_quote_once(
        &self,
        request: &OptionQuoteRequest,
    ) -> Result<OptionQuoteResponse, GatewayError> {
        let (client, _) = self.connect_for_account(None).await?;
        let details = provider_timeout(
            READ_TIMEOUT,
            "option contract details",
            option_contract_details(&client, request.conid),
        )
        .await?;
        let underlying_symbol = details.contract.symbol.to_string();
        let contract =
            normalize_option_contract(&client, &self.market_data_mode, &self.market_rules, details)
                .await?;
        Ok(OptionQuoteResponse {
            version: PROTOCOL_VERSION,
            underlying_symbol,
            contract,
        })
    }

    /// Takes one IBKR regulatory snapshot of a stock's live top of book.
    ///
    /// A streaming line is delayed when the account has no streaming
    /// subscription for the listing (for example only IBKR's "US Securities
    /// Snapshot and Futures Value Bundle"), and no re-request turns it live. A protected market order still needs a live touch to
    /// price its limit from, so it asks for this snapshot instead: IBKR's
    /// NBBO for US stocks taken at request time in real-time mode, billed
    /// by IBKR at USD 0.01 per request (capped at the listing's streaming
    /// fee each month). Each call is one new request, sent again only when
    /// the connection drops mid-read; nothing is cached.
    ///
    /// # Arguments
    ///
    /// * `request` - Stock symbol, and the contract id when known.
    ///
    /// # Returns
    ///
    /// A `live` quote with the contract's tick rules, aged from the moment
    /// its prices arrived.
    ///
    /// # Errors
    ///
    /// Returns an input error for an invalid symbol, a contract error when
    /// IBKR resolves no stock, a provider error when IBKR refuses the
    /// snapshot (for example an account without the snapshot bundle) or
    /// answers it with delayed data, and an availability error when IB
    /// Gateway is unreachable or the snapshot does not finish within
    /// [`STOCK_QUOTE_SNAPSHOT_BUDGET`].
    pub async fn stock_quote_snapshot(
        &self,
        request: StockQuoteRequest,
    ) -> Result<StockQuote, GatewayError> {
        let symbol = stock_quote_symbol(&request.symbol, request.conid)?;
        tokio::time::timeout(
            STOCK_QUOTE_SNAPSHOT_BUDGET,
            self.read_reconnecting_once(|| self.stock_quote_snapshot_once(&symbol, request.conid)),
        )
        .await
        .map_err(|_| GatewayError::Unavailable("IBKR stock quote snapshot timed out".to_string()))?
    }

    async fn stock_quote_snapshot_once(
        &self,
        symbol: &str,
        conid: Option<i64>,
    ) -> Result<StockQuote, GatewayError> {
        let (client, _) = self.connect_for_account(None).await?;
        let (contract, price_increment_rules) =
            provider_timeout(READ_TIMEOUT, "stock contract details", async {
                let contract = resolve_stock_contract(&client, symbol, conid).await?;
                let details = first_contract_details(&client, &contract).await?;
                let rules = price_rules(&client, &self.market_rules, &details).await?;
                Ok((contract, rules))
            })
            .await?;
        let contract = route_stock_quote_contract(contract);
        let canonical_symbol = contract.symbol.to_string();
        let mut state = StockQuoteState::new(
            if canonical_symbol.is_empty() {
                symbol.to_string()
            } else {
                canonical_symbol
            },
            i64::from(contract.contract_id),
            contract.currency.to_string(),
            price_increment_rules,
        );
        let mut subscription =
            request_stock_quote_snapshot(&client, &self.market_data_mode, &contract).await?;
        let result = collect_stock_quote_snapshot(
            &mut subscription,
            &mut state,
            current_time_ms,
            QUOTE_TIMEOUT,
        )
        .await;
        if !matches!(result, Ok(SnapshotEnd::Ended)) {
            // Ended early on a full book, an error or the deadline: the
            // request may still be open at IBKR.
            subscription.cancel().await;
        }
        result?;
        live_snapshot_quote(state)
    }

    /// Validate and submit one order without retrying an ambiguous side effect.
    ///
    /// A `reduceOnly` order is a linked exit: it is clamped to the position
    /// and placed in one IBKR OCA group with the position's other exits
    /// (`gateway::linked_exits`), so together they never close more than the
    /// position.
    ///
    /// # Errors
    ///
    /// Returns an error only before submission begins. Every uncertain state
    /// after the provider submission boundary becomes an `indeterminate`
    /// response and leaves the account blocked for manual reconciliation.
    pub async fn order(&self, request: OrderRequest) -> Result<OrderResponse, GatewayError> {
        validate_order_request(&request)?;
        let requested_account = request
            .account_ref
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .ok_or_else(|| GatewayError::Input("accountRef is required for orders".to_string()))?;
        let operation = tokio::time::timeout(
            ORDER_OPERATION_LOCK_TIMEOUT,
            Arc::clone(&self.operation).lock_owned(),
        )
        .await
        .map_err(|_| {
            GatewayError::Unavailable(
                "IBKR order operation could not start before its deadline".to_string(),
            )
        })?;
        if let Some(customer_order_id) = self
            .pending_orders
            .lock()
            .await
            .get(&requested_account)
            .cloned()
        {
            // The new request is not submitted. The response carries the earlier
            // unresolved reference so the caller can reconcile that order.
            return Ok(indeterminate_response(
                requested_account,
                Some(customer_order_id),
                "a prior IBKR submission for this account has an unresolved outcome and this order was not sent; reconcile the earlier order reference first",
            ));
        }
        let PreparedOrder {
            client,
            account,
            details,
            order_id,
            protection,
            exit,
        } = tokio::time::timeout(
            ORDER_PREPARATION_TIMEOUT,
            self.prepare_order(&request, &requested_account),
        )
        .await
        .map_err(|_| {
            GatewayError::Unavailable(
                "IBKR order preparation timed out before submission".to_string(),
            )
        })??;
        let customer_order_id = request.customer_order_id.clone();
        if let Some(plan) = exit {
            self.pending_orders
                .lock()
                .await
                .insert(account.clone(), customer_order_id.clone());
            let pending_orders = Arc::clone(&self.pending_orders);
            let snapshots = Arc::clone(&self.snapshots);
            let client_id = self.config.client_id;
            let task_account = account.clone();
            // Placing copies, the exit and cancelling originals must run to the
            // end once started, so the work owns the operation lock in its own
            // task and survives a caller that stops waiting.
            let task = tokio::spawn(async move {
                let _operation = operation;
                let session = LinkedSession::new(
                    &client,
                    &task_account,
                    client_id,
                    &snapshots,
                    linked_exits::LINKED_EXIT_BUDGET,
                );
                let outcome = session
                    .submit_exit(&details.contract, &request, plan, order_id)
                    .await;
                if outcome.status != OrderOutcomeStatus::Indeterminate {
                    pending_orders.lock().await.remove(&task_account);
                }
                outcome
            });
            return Ok(task.await.unwrap_or_else(|error| {
                indeterminate_response(
                    account,
                    Some(customer_order_id),
                    &format!("the linked exit task failed: {error}"),
                )
            }));
        }
        if !protection.is_empty() {
            let plan = build_bracket(&request, &account, order_id, &protection);
            self.pending_orders
                .lock()
                .await
                .insert(account.clone(), customer_order_id.clone());
            let outcome =
                submit_bracket(&client, &details.contract, plan, &account, &self.snapshots).await;
            if outcome.status != OrderOutcomeStatus::Indeterminate {
                self.pending_orders.lock().await.remove(&account);
            }
            return Ok(outcome);
        }
        let provider_order = build_order(&request, &account, &customer_order_id);
        self.pending_orders
            .lock()
            .await
            .insert(account.clone(), customer_order_id.clone());
        let events = match tokio::time::timeout(
            ORDER_SUBMISSION_TIMEOUT,
            client.place_order(order_id, &details.contract, &provider_order),
        )
        .await
        {
            Ok(Ok(events)) => events,
            Ok(Err(error)) => {
                return Ok(indeterminate_response(
                    account,
                    Some(customer_order_id),
                    &format!("the order submission transport failed: {error}"),
                ));
            }
            Err(_) => {
                return Ok(indeterminate_response(
                    account,
                    Some(customer_order_id),
                    "the order submission call timed out",
                ));
            }
        };
        let outcome = single_order_outcome(
            events,
            SubmittedOrder {
                order_id,
                account: &account,
                customer_order_id: &customer_order_id,
                quantity: provider_order.total_quantity,
                changes_on_arrival: changes_on_arrival(&provider_order),
            },
            ORDER_OUTCOME_DEADLINES,
            || read_provider_orders_serialized(&client, &self.snapshots),
        )
        .await;
        if outcome.status != OrderOutcomeStatus::Indeterminate {
            self.pending_orders.lock().await.remove(&account);
        }
        Ok(outcome)
    }

    /// Estimate one order's commission and margin effect without placing it.
    ///
    /// The order is built as [`Gateway::order`] would send it and sent with
    /// IBKR's what-if flag, so IB Gateway checks it and answers with its
    /// estimate instead of working it. Its fields are validated like an
    /// order's, but its price increments and a reduce-only exit plan are
    /// not: IBKR's own check refuses an off-tick price, and the estimate
    /// covers the order itself, without bracket children or the linked-exit
    /// grouping. It neither waits for nor clears an account's unresolved
    /// submission.
    ///
    /// Checks run one at a time, and each holds the order lock only to take
    /// an order id and send, so an order or cancellation never waits behind
    /// IBKR's answer.
    ///
    /// # Errors
    ///
    /// Returns an input error for invalid order fields, an availability
    /// error when IB Gateway is unreachable, and a provider error naming
    /// IBKR's reason when it refuses the check or does not answer in time.
    pub async fn preview_order(
        &self,
        request: OrderRequest,
    ) -> Result<OrderPreviewResponse, GatewayError> {
        validate_order_request(&request)?;
        let requested_account = request
            .account_ref
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                GatewayError::Input("accountRef is required for order previews".to_string())
            })?;
        tokio::time::timeout(ORDER_PREVIEW_BUDGET, async {
            let _preview = self.previews.lock().await;
            self.preview_order_once(&request, &requested_account).await
        })
        .await
        .map_err(|_| {
            GatewayError::Provider("IBKR did not estimate the order in time".to_string())
        })?
    }

    async fn preview_order_once(
        &self,
        request: &OrderRequest,
        requested_account: &str,
    ) -> Result<OrderPreviewResponse, GatewayError> {
        let (client, accounts) = self.connect_for_account(Some(requested_account)).await?;
        let account = select_account(&accounts, Some(requested_account))?;
        let details = order_contract_details(&client, request).await?;
        let order = build_what_if_order(request, &account);
        // Orders take their ids under this lock too, so the two never share
        // one; their readers ignore a what-if answer all the same.
        let (order_id, subscription) = {
            let _operation = self.operation.lock().await;
            let order_id = provider_timeout(ORDER_SUBMISSION_TIMEOUT, "next order id", async {
                client
                    .next_valid_order_id()
                    .await
                    .map_err(|error| provider_error("next order id", error))
            })
            .await?;
            let subscription = provider_timeout(ORDER_SUBMISSION_TIMEOUT, "order preview", async {
                client
                    .place_order(order_id, &details.contract, &order)
                    .await
                    .map_err(|error| provider_error("order preview", error))
            })
            .await?;
            (order_id, subscription)
        };
        let state = tokio::time::timeout(ORDER_PREVIEW_RESPONSE_TIMEOUT, async {
            let mut responses = subscription.filter_data();
            while let Some(response) = responses.next().await {
                match response.map_err(|error| provider_error("order preview", error))? {
                    PlaceOrder::OpenOrder(data) if data.order_id == order_id => {
                        return Ok(data.order_state);
                    }
                    _ => {}
                }
            }
            Err(GatewayError::Provider(
                "IBKR ended the order preview without an estimate".to_string(),
            ))
        })
        .await
        .map_err(|_| {
            GatewayError::Provider("IBKR did not estimate the order in time".to_string())
        })??;
        Ok(order_preview_response(account, state))
    }

    /// Reconcile one earlier submission by its exact caller-generated order reference.
    ///
    /// The account's current open orders from every API client, today's
    /// completed orders, and today's executions are searched for an order whose
    /// IBKR `order_ref` equals `customerOrderId`. Only a positive match clears
    /// this process's unresolved-order block for the account. An empty or
    /// non-matching snapshot returns `not_found` and clears nothing, because a
    /// lost acknowledgement can precede the order's appearance in IBKR state.
    ///
    /// With `release`, IBKR is not queried: the operator attests that the order
    /// was checked manually, and only a block for this exact reference is
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid input, unavailable sessions, account
    /// selection failures, provider read failures, or the reconciliation
    /// deadline. Errors never clear a block.
    pub async fn reconcile_order(
        &self,
        request: ReconcileOrderRequest,
    ) -> Result<ReconcileOrderResponse, GatewayError> {
        validate_reconcile_order_request(&request)?;
        let account_ref = request.account_ref.trim().to_string();
        let customer_order_id = request.customer_order_id;
        if request.release {
            let released = self
                .release_pending_order(&account_ref, &customer_order_id)
                .await;
            tracing::warn!(
                account = %account_ref,
                customer_order_id = %customer_order_id,
                released_local_block = released,
                "operator released an unresolved IBKR order reference without a provider match"
            );
            return Ok(ReconcileOrderResponse {
                version: PROTOCOL_VERSION,
                provider: "ibkr".to_string(),
                account_ref,
                customer_order_id,
                state: ReconcileOrderState::Released,
                status: None,
                order_id: None,
                message: "The unresolved IBKR order reference was released by the operator"
                    .to_string(),
            });
        }
        // Reads stay outside the mutation mutex, like account-state polling, so
        // a slow reconciliation cannot starve orders for other accounts.
        let (account, found) = tokio::time::timeout(ORDER_RECONCILIATION_TIMEOUT, async {
            let (client, accounts) = self.connect_for_account(Some(&account_ref)).await?;
            let account = select_account(&accounts, Some(&account_ref))?;
            let found = {
                let _snapshots = self.snapshots.lock().await;
                find_order_reference(&client, &account, &customer_order_id).await?
            };
            Ok::<_, GatewayError>((account, found))
        })
        .await
        .map_err(|_| {
            GatewayError::Unavailable("IBKR order reconciliation timed out".to_string())
        })??;
        let Some(found) = found else {
            return Ok(ReconcileOrderResponse {
                version: PROTOCOL_VERSION,
                provider: "ibkr".to_string(),
                account_ref: account,
                customer_order_id,
                state: ReconcileOrderState::NotFound,
                status: None,
                order_id: None,
                message: "IBKR open orders, completed orders, and executions do not contain this order reference yet".to_string(),
            });
        };
        self.release_pending_order(&account, &customer_order_id)
            .await;
        let source = match found.state {
            ReconcileOrderState::Open => "open orders",
            ReconcileOrderState::Completed => "completed orders",
            _ => "executions",
        };
        Ok(ReconcileOrderResponse {
            version: PROTOCOL_VERSION,
            provider: "ibkr".to_string(),
            account_ref: account,
            customer_order_id,
            state: found.state,
            status: Some(found.status.to_string()),
            order_id: found.order_id.map(|order_id| order_id.to_string()),
            message: match found.order_id {
                Some(order_id) => {
                    format!("IBKR {source} contain this order reference ({order_id})")
                }
                None => format!("IBKR {source} contain this order reference"),
            },
        })
    }

    /// Drop the account's unresolved-order block only when it is for this reference.
    async fn release_pending_order(&self, account_ref: &str, customer_order_id: &str) -> bool {
        let mut pending = self.pending_orders.lock().await;
        if pending
            .get(account_ref)
            .is_some_and(|pending_id| pending_id == customer_order_id)
        {
            pending.remove(account_ref);
            return true;
        }
        false
    }

    /// Resolve all fallible provider state before order submission may begin.
    async fn prepare_order(
        &self,
        request: &OrderRequest,
        requested_account: &str,
    ) -> Result<PreparedOrder, GatewayError> {
        let (client, accounts) = self.connect_for_account(Some(requested_account)).await?;
        let account = select_account(&accounts, Some(requested_account))?;
        let details = order_contract_details(&client, request).await?;
        // A stop-limit or limit-if-touched order carries both prices, and
        // IBKR rejects either one off the contract's price increment.
        let prices = [
            request.limit_price.map(|price| ("limitPrice", price)),
            request.stop_price.map(|price| ("stopPrice", price)),
        ];
        let mut protection = Vec::new();
        if prices.iter().any(Option::is_some) || request.protection.is_some() {
            let rules = price_rules(&client, &self.market_rules, &details).await?;
            for (field, price) in prices.into_iter().flatten() {
                validate_price_increment(field, price, &rules)?;
            }
            if let Some(requested) = &request.protection {
                protection = align_protection(request, requested, &rules)?;
            }
        }
        let exit = if request.reduce_only {
            Some(
                self.plan_linked_exit(&client, &account, &details, request)
                    .await?,
            )
        } else {
            None
        };
        let order_id = client
            .next_valid_order_id()
            .await
            .map_err(|error| provider_error("next order id", error))?;
        Ok(PreparedOrder {
            client,
            account,
            details,
            order_id,
            protection,
            exit,
        })
    }

    /// Read the position and its exits, and decide where a reduce-only exit goes.
    ///
    /// # Errors
    ///
    /// Returns an input error naming the reason when the exit is refused, or
    /// the provider failure of either snapshot. Nothing has been sent yet.
    async fn plan_linked_exit(
        &self,
        client: &Arc<Client>,
        account: &str,
        details: &ContractDetails,
        request: &OrderRequest,
    ) -> Result<NewExitPlan, GatewayError> {
        let contract_id = details.contract.contract_id;
        let position = {
            let _snapshots = self.snapshots.lock().await;
            read_position(client, account, contract_id).await?
        };
        let open = {
            let _snapshots = self.snapshots.lock().await;
            collect_order_snapshot(client, OrderSnapshot::AllOpen).await?
        };
        let book = ExitBook::new(
            working_orders(&open, account),
            contract_id,
            position,
            self.config.client_id,
        );
        plan_new_exit(
            &book,
            request.side == "sell",
            request.quantity.unwrap_or_default(),
            &format!("oca-{}", request.customer_order_id),
        )
        .map_err(|reason| GatewayError::Input(format!("IBKR linked exit refused: {reason}")))
    }

    /// Return the shared client and its managed accounts, connecting first
    /// when there is no live client serving the requested account.
    ///
    /// A connected client is reused with its last account list, asked of IB
    /// Gateway again only once that list is older than
    /// [`MANAGED_ACCOUNTS_REFRESH`] or lacks the requested account. A refresh
    /// that fails or times out keeps the client and its last list: the
    /// socket is still up, and replacing the client would end every quote,
    /// candle, balance and order-event stream on it. Only a disconnected
    /// client, or a fresh list without the requested account, is replaced.
    async fn connect_for_account(
        &self,
        requested_account: Option<&str>,
    ) -> Result<(Arc<Client>, Vec<String>), GatewayError> {
        let mut active = self.active.lock().await;
        if let Some(current) = active.as_mut()
            && current.client.is_connected()
        {
            if current.accounts_checked_at.elapsed() >= MANAGED_ACCOUNTS_REFRESH
                || !account_matches(&current.accounts, requested_account)
            {
                match load_managed_accounts(&current.client).await {
                    Ok(accounts) if !accounts.is_empty() => {
                        current.accounts = accounts;
                        current.failed_account_refreshes = 0;
                    }
                    _ => current.failed_account_refreshes += 1,
                }
                current.accounts_checked_at = tokio::time::Instant::now();
            }
            if current.failed_account_refreshes < MAX_FAILED_ACCOUNT_REFRESHES
                && account_matches(&current.accounts, requested_account)
            {
                return Ok((Arc::clone(&current.client), current.accounts.clone()));
            }
        }
        if let Some(current) = active.take() {
            tracing::warn!(
                connected = current.client.is_connected(),
                failed_account_refreshes = current.failed_account_refreshes,
                "replacing the shared IB Gateway connection"
            );
            current.client.disconnect().await;
        }
        let (client, accounts) = self
            .connect_new_for_account(requested_account, self.config.client_id)
            .await?;
        // Taken before the client is published, so a caller cancelled from
        // here on cannot leave the new client watched by the old watch.
        let mut server_link = self.server_link.lock().await;
        *active = Some(ActiveClient {
            client: Arc::clone(&client),
            accounts: accounts.clone(),
            accounts_checked_at: tokio::time::Instant::now(),
            failed_account_refreshes: 0,
            generation: self
                .connection_generation
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        });
        // Each connection gets its own watch, so a reconnect starts clean.
        *server_link = ServerLinkWatch::start(&client);
        Ok((client, accounts))
    }

    /// Open one validated TWS client with the supplied id without retaining it.
    async fn connect_new_for_account(
        &self,
        requested_account: Option<&str>,
        client_id: i32,
    ) -> Result<(Arc<Client>, Vec<String>), GatewayError> {
        let mut failures = Vec::new();
        for address in &self.config.addresses {
            let target = address.to_string();
            let connected =
                tokio::time::timeout(CONNECT_TIMEOUT, Client::connect(&target, client_id)).await;
            let client = match connected {
                Ok(Ok(client)) => Arc::new(client),
                Ok(Err(error)) => {
                    failures.push(format!("{address}: {error}"));
                    continue;
                }
                Err(_) => {
                    failures.push(format!("{address}: connection timed out"));
                    continue;
                }
            };
            let accounts = match load_managed_accounts(&client).await {
                Ok(accounts) if !accounts.is_empty() => accounts,
                Ok(_) => {
                    failures.push(format!("{address}: no managed accounts"));
                    client.disconnect().await;
                    continue;
                }
                Err(error) => {
                    failures.push(format!("{address}: {error}"));
                    client.disconnect().await;
                    continue;
                }
            };
            if !account_matches(&accounts, requested_account) {
                failures.push(format!("{address}: requested account is unavailable"));
                client.disconnect().await;
                continue;
            }
            return Ok((client, accounts));
        }
        let suffix = if failures.is_empty() {
            String::new()
        } else {
            format!(" ({})", failures.join("; "))
        };
        Err(GatewayError::Unavailable(format!(
            "IB Gateway is unavailable on the configured TWS API sockets{suffix}"
        )))
    }

    /// Run one read on the shared connection, retrying it once only when
    /// that connection itself dropped.
    ///
    /// A read that times out, or fails while the connection stays up, fails
    /// alone: discarding the connection for it would end every quote, candle,
    /// balance and order-event stream on it and fail the account-state read
    /// in flight, which the terminal showed as all positions dropping and
    /// reloading. After an availability failure the read is retried when the
    /// shared client is no longer connected, or has been replaced since the
    /// read started (another read may already have reconnected); the retry's
    /// connection lookup then opens or reuses the new client. Reads take no
    /// operation lock, so none of them waits behind, or delays, an order.
    ///
    /// # Arguments
    ///
    /// * `read` - Starts one attempt of the read.
    ///
    /// # Returns
    ///
    /// The first attempt's result, or the retry's after the connection dropped.
    async fn read_reconnecting_once<T, F, Fut>(&self, read: F) -> Result<T, GatewayError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, GatewayError>>,
    {
        let before = self.shared_client().await;
        match read().await {
            Err(error @ GatewayError::Unavailable(_))
                if connection_dropped(before, self.shared_client().await) =>
            {
                tracing::warn!(%error, "IBKR read lost its connection; retrying on a new one");
                read().await
            }
            result => result,
        }
    }

    /// The shared client's generation and whether it is connected, or none
    /// when there is no shared client.
    async fn shared_client(&self) -> Option<(u64, bool)> {
        self.active
            .lock()
            .await
            .as_ref()
            .map(|current| (current.generation, current.client.is_connected()))
    }
}

/// Whether a read's connection dropped while it ran.
///
/// # Arguments
///
/// * `before` - Shared client generation and connected state before the read.
/// * `after` - The same after the read failed.
///
/// # Returns
///
/// True when there is no connected shared client now, or when the connected
/// one replaced the client the read started on.
fn connection_dropped(before: Option<(u64, bool)>, after: Option<(u64, bool)>) -> bool {
    match after {
        None | Some((_, false)) => true,
        Some((generation, true)) => {
            before.is_some_and(|(previous, connected)| connected && previous != generation)
        }
    }
}

/// Normalize IBKR's what-if order state into the bridge's preview.
///
/// IBKR marks an amount it did not compute with `f64::MAX`; older Gateway
/// wire formats can deliver that sentinel as a huge finite number, so any
/// non-finite or implausibly large amount is dropped.
fn order_preview_response(account: String, state: OrderState) -> OrderPreviewResponse {
    let amount = |value: Option<f64>| value.filter(|value| value.is_finite() && value.abs() < 1e15);
    let text = |value: &str| {
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_string())
    };
    // IBKR explains a check it would refuse in either field.
    let warning = text(&state.warning_text)
        .or_else(|| text(&state.reject_reason))
        .map(|warning| warning.chars().take(MAX_PREVIEW_WARNING_CHARS).collect());
    OrderPreviewResponse {
        version: PROTOCOL_VERSION,
        account_ref: account,
        commission: amount(state.commission),
        min_commission: amount(state.minimum_commission),
        max_commission: amount(state.maximum_commission),
        commission_currency: text(&state.commission_currency),
        initial_margin_change: amount(state.initial_margin_change),
        initial_margin_after: amount(state.initial_margin_after),
        maintenance_margin_change: amount(state.maintenance_margin_change),
        maintenance_margin_after: amount(state.maintenance_margin_after),
        equity_with_loan_after: amount(state.equity_with_loan_after),
        margin_currency: text(&state.margin_currency),
        warning,
    }
}

/// Resolve the IBKR contract an order request names.
///
/// # Errors
///
/// Returns an input error for an option instrument that is not a conid, and
/// the provider or contract error of a lookup that finds no single contract.
async fn order_contract_details(
    client: &Arc<Client>,
    request: &OrderRequest,
) -> Result<ContractDetails, GatewayError> {
    let contract = match request.instrument_kind {
        InstrumentKind::Stock => {
            let conid = request.instrument.parse::<i64>().ok();
            resolve_stock_contract(client, &request.instrument, conid).await?
        }
        InstrumentKind::Option => {
            let conid = request
                .instrument
                .parse::<i64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    GatewayError::Input("option instrument must be an IBKR conid".to_string())
                })?;
            resolve_contract_id(client, option_order_query(conid)?).await?
        }
    };
    first_contract_details(client, &contract).await
}

/// Why a history read ran out of [`HISTORY_READ_BUDGET`], waiting for its
/// turn or for IBKR. A candle read reports it as a provider error, since the
/// session still answers other reads; a stream setup reports it as
/// unavailable, so the stream retries on its normal backoff instead of the
/// longer wait after an IBKR rejection.
fn history_budget_exceeded(label: &str) -> String {
    format!(
        "IBKR {label} did not finish within {} seconds; earlier history requests or IBKR's history pacing are holding it up",
        HISTORY_READ_BUDGET.as_secs()
    )
}

async fn provider_timeout<T, F>(
    duration: Duration,
    label: &str,
    future: F,
) -> Result<T, GatewayError>
where
    F: Future<Output = Result<T, GatewayError>>,
{
    tokio::time::timeout(duration, future)
        .await
        .map_err(|_| GatewayError::Unavailable(format!("IBKR {label} timed out")))?
}

async fn load_managed_accounts(client: &Arc<Client>) -> Result<Vec<String>, GatewayError> {
    load_managed_accounts_within(client, MANAGED_ACCOUNTS_TIMEOUT).await
}

async fn load_managed_accounts_within(
    client: &Arc<Client>,
    timeout: Duration,
) -> Result<Vec<String>, GatewayError> {
    provider_timeout(timeout, "managed accounts", async {
        client
            .managed_accounts()
            .await
            .map_err(|error| provider_error("managed accounts", error))
    })
    .await
}

/// Applies provider rows until IBKR marks the end of the initial snapshot.
///
/// Returns `Ok(true)` at the end marker and `Ok(false)` when the stream closes
/// first.
async fn apply_until_snapshot_end<S>(
    summaries: &mut S,
    state: &mut AccountSummaryState,
    account_ref: &str,
) -> Result<bool, GatewayError>
where
    S: Stream<Item = Result<AccountSummaryResult, ibapi::Error>> + Unpin,
{
    while let Some(result) = summaries.next().await {
        match result.map_err(|error| provider_error("account summary", error))? {
            AccountSummaryResult::Summary(summary) => {
                state.apply(&summary, account_ref)?;
            }
            AccountSummaryResult::End => return Ok(true),
        }
    }
    Ok(false)
}

/// Applies provider rows until a tracked value for `account_ref` changes.
///
/// Returns `Ok(true)` after a change and `Ok(false)` when the stream closes.
/// Later end markers are ignored because the subscription stays open.
async fn apply_until_account_change<S>(
    summaries: &mut S,
    state: &mut AccountSummaryState,
    account_ref: &str,
) -> Result<bool, GatewayError>
where
    S: Stream<Item = Result<AccountSummaryResult, ibapi::Error>> + Unpin,
{
    while let Some(result) = summaries.next().await {
        match result.map_err(|error| provider_error("account summary", error))? {
            AccountSummaryResult::Summary(summary) => {
                if state.apply(&summary, account_ref)? {
                    return Ok(true);
                }
            }
            AccountSummaryResult::End => {}
        }
    }
    Ok(false)
}

fn account_matches(accounts: &[String], requested: Option<&str>) -> bool {
    requested
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .is_none_or(|requested| accounts.iter().any(|account| account == requested))
}

fn select_account(accounts: &[String], requested: Option<&str>) -> Result<String, GatewayError> {
    match requested.map(str::trim).filter(|value| !value.is_empty()) {
        Some(requested) if accounts.iter().any(|account| account == requested) => {
            Ok(requested.to_string())
        }
        Some(_) => Err(GatewayError::Input(
            "configured account is not returned by IBKR".to_string(),
        )),
        None if accounts.len() == 1 => Ok(accounts[0].clone()),
        None => Err(GatewayError::Input(
            "select one of the accounts returned by IBKR".to_string(),
        )),
    }
}

fn normalized_symbol(value: &str) -> Result<String, GatewayError> {
    let symbol = value.trim().to_ascii_uppercase();
    if symbol.is_empty()
        || symbol.len() > 32
        || !symbol
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '-'))
    {
        return Err(GatewayError::Input(
            "symbol must be a supported IBKR ticker".to_string(),
        ));
    }
    Ok(symbol)
}

async fn resolve_stock_contract(
    client: &Arc<Client>,
    symbol: &str,
    conid: Option<i64>,
) -> Result<Contract, GatewayError> {
    if let Some(conid) = conid.filter(|value| *value > 0) {
        return resolve_contract_id(client, stock_conid_query(conid)?).await;
    }
    let query = Contract::stock(normalized_symbol(symbol)?).build();
    let details = contract_details(client, &query)
        .await
        .map_err(|error| contract_lookup_error("stock contract details", error))?;
    details
        .into_iter()
        .filter(|details| details.contract.security_type == SecurityType::Stock)
        .max_by_key(|details| {
            i32::from(details.contract.currency.as_str() == "USD")
                + i32::from(details.contract.exchange.as_str() == "SMART")
        })
        .map(|details| details.contract)
        .ok_or_else(|| GatewayError::Contract(format!("IBKR did not resolve stock {symbol}")))
}

/// Resolves the stock contract a candle read or stream setup requests, routed
/// for historical data.
///
/// The lookup is bounded because candle work holds the history lock while it
/// runs, and the shared connection is kept through a slow read: a lookup IB
/// Gateway never answers would otherwise hold the lock for good, and every
/// later IBKR candle load would time out behind it.
///
/// # Errors
///
/// Returns an availability error when IBKR does not answer within
/// `READ_TIMEOUT`, and the lookup's own error otherwise.
async fn history_stock_contract(
    client: &Arc<Client>,
    symbol: &str,
    conid: Option<i64>,
) -> Result<Contract, GatewayError> {
    provider_timeout(
        READ_TIMEOUT,
        "stock contract details",
        resolve_stock_contract(client, symbol, conid),
    )
    .await
    .map(route_stock_market_data_contract)
}

/// Replaces IBKR's non-queryable stock display venue with SMART routing.
///
/// Contract detail responses may identify `BEST` as their display exchange,
/// but historical requests reject that venue. The contract identifier and
/// primary exchange continue to disambiguate the listed security, while other
/// directly queryable exchanges remain unchanged.
fn route_stock_market_data_contract(mut contract: Contract) -> Contract {
    if contract.exchange.as_str() == "BEST" {
        contract.exchange = "SMART".into();
    }
    contract
}

/// Validates the caller's symbol for a quote request.
///
/// A symbol-only request must be a searchable ticker. With a conid the
/// symbol only labels the quote until IBKR returns the canonical one, so
/// IBKR position symbols such as `BRK B` are accepted.
fn stock_quote_symbol(value: &str, conid: Option<i64>) -> Result<String, GatewayError> {
    if conid.is_none_or(|conid| conid <= 0) {
        return normalized_symbol(value);
    }
    let symbol = value.trim().to_ascii_uppercase();
    if symbol.is_empty()
        || symbol.len() > 32
        || symbol.chars().any(|character| character.is_control())
    {
        return Err(GatewayError::Input(
            "symbol must be a supported IBKR ticker".to_string(),
        ));
    }
    Ok(symbol)
}

/// Routes a resolved stock contract's quote request through SMART.
///
/// The conid and primary exchange still identify the listing, while SMART
/// works with IBKR's standard consolidated market-data bundles instead of
/// requiring a direct-exchange subscription.
fn route_stock_quote_contract(mut contract: Contract) -> Contract {
    contract.exchange = "SMART".into();
    contract
}

fn current_time_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// Accumulates IBKR ticks for one stock contract into a normalized quote.
#[derive(Debug)]
struct StockQuoteState {
    symbol: String,
    conid: i64,
    currency: String,
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
    previous_close: Option<f64>,
    reported_type: Option<MarketDataType>,
    delayed_ticks: bool,
    updated_at_ms: i64,
    last_trade_at_ms: Option<i64>,
    price_increment_rules: Vec<PriceIncrementRule>,
}

/// Price fields whose change refreshes a quote's age.
type StockQuotePrices = (
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<i64>,
);

impl StockQuoteState {
    fn new(
        symbol: String,
        conid: i64,
        currency: String,
        price_increment_rules: Vec<PriceIncrementRule>,
    ) -> Self {
        Self {
            price_increment_rules,
            symbol,
            conid,
            currency,
            bid: None,
            ask: None,
            last: None,
            previous_close: None,
            reported_type: None,
            delayed_ticks: false,
            updated_at_ms: 0,
            last_trade_at_ms: None,
        }
    }

    /// Records the contract's tick rules and reports whether they changed.
    fn set_price_increment_rules(&mut self, rules: Vec<PriceIncrementRule>) -> bool {
        if self.price_increment_rules == rules {
            return false;
        }
        self.price_increment_rules = rules;
        true
    }

    /// Forgets the market-data mode and every price of a replaced line, so
    /// it starts like a fresh one: nothing is published until the new
    /// line's mode is known and it has a price.
    fn forget_mode_and_prices(&mut self) {
        self.reported_type = None;
        self.delayed_ticks = false;
        self.previous_close = None;
        self.clear_prices();
    }

    /// Drops the bid, ask, last and last-trade time.
    fn clear_prices(&mut self) {
        self.bid = None;
        self.ask = None;
        self.last = None;
        self.last_trade_at_ms = None;
    }

    fn prices(&self) -> StockQuotePrices {
        (
            self.bid,
            self.ask,
            self.last,
            self.previous_close,
            self.last_trade_at_ms,
        )
    }

    /// Applies one tick and reports whether a published quote field changed.
    ///
    /// Only a price change refreshes the quote's age. Size-only ticks change
    /// nothing, and a market-data mode change republishes the quote with its
    /// existing age, because the prices themselves are no newer.
    fn apply(&mut self, tick: TickTypes, now_ms: i64) -> bool {
        let prices_before = self.prices();
        let type_before = self.data_type();
        match tick {
            TickTypes::Price(value) => self.apply_price(value.tick_type, value.price),
            TickTypes::PriceSize(value) => self.apply_price(value.price_tick_type, value.price),
            TickTypes::MarketDataType(data_type) => {
                if data_type != MarketDataType::Unknown {
                    self.reported_type = Some(data_type);
                    self.delayed_ticks = false;
                    if type_before.is_some_and(is_delayed_quote)
                        && !self.data_type().is_some_and(is_delayed_quote)
                    {
                        // Delayed prices are minutes old: they must not
                        // pass for the new mode's until its own ticks land.
                        self.clear_prices();
                    }
                }
            }
            TickTypes::String(value)
                if matches!(
                    value.tick_type,
                    TickType::LastTimestamp | TickType::DelayedLastTimestamp
                ) =>
            {
                if value.tick_type == TickType::DelayedLastTimestamp {
                    self.delayed_ticks = true;
                }
                if let Some(seconds) = value
                    .value
                    .trim()
                    .parse::<i64>()
                    .ok()
                    .filter(|seconds| *seconds > 0)
                {
                    self.last_trade_at_ms = Some(seconds.saturating_mul(1_000));
                }
            }
            _ => {}
        }
        let prices_changed = prices_before != self.prices();
        if prices_changed {
            self.updated_at_ms = now_ms;
        }
        prices_changed || type_before != self.data_type()
    }

    fn apply_price(&mut self, tick_type: TickType, price: f64) {
        let price = stock_quote_price(price);
        match tick_type {
            TickType::Bid => self.bid = price,
            TickType::Ask => self.ask = price,
            TickType::Last => self.last = price.or(self.last),
            TickType::Close => self.previous_close = price.or(self.previous_close),
            TickType::DelayedBid => {
                self.delayed_ticks = true;
                self.bid = price;
            }
            TickType::DelayedAsk => {
                self.delayed_ticks = true;
                self.ask = price;
            }
            TickType::DelayedLast => {
                self.delayed_ticks = true;
                self.last = price.or(self.last);
            }
            TickType::DelayedClose => {
                self.delayed_ticks = true;
                self.previous_close = price.or(self.previous_close);
            }
            _ => {}
        }
    }

    /// Resolves the market-data mode, or none until IBKR has identified it.
    ///
    /// A delayed tick is proof of delayed data even before the mode report.
    /// Undelayed ticks alone are not proof of live data because frozen data
    /// uses the same tick types, so those quotes wait for IBKR's report.
    fn data_type(&self) -> Option<QuoteDataType> {
        let reported = match self.reported_type {
            Some(MarketDataType::Realtime) => Some(QuoteDataType::Live),
            Some(MarketDataType::Frozen) => Some(QuoteDataType::Frozen),
            Some(MarketDataType::Delayed) => Some(QuoteDataType::Delayed),
            Some(MarketDataType::DelayedFrozen) => Some(QuoteDataType::DelayedFrozen),
            Some(MarketDataType::Unknown) | None => None,
        };
        match (reported, self.delayed_ticks) {
            (Some(QuoteDataType::Live), true) => Some(QuoteDataType::Delayed),
            (Some(QuoteDataType::Frozen), true) => Some(QuoteDataType::DelayedFrozen),
            (Some(data_type), _) => Some(data_type),
            (None, true) => Some(QuoteDataType::Delayed),
            (None, false) => None,
        }
    }

    /// Builds the publishable quote, or none until its mode and a price exist.
    ///
    /// Frozen values are replayed from the close, so their age is measured
    /// from the last trade when IBKR reported one rather than from arrival.
    fn quote(&self) -> Option<StockQuote> {
        let data_type = self.data_type()?;
        if self.bid.is_none()
            && self.ask.is_none()
            && self.last.is_none()
            && self.previous_close.is_none()
        {
            return None;
        }
        let updated_at_ms = match (data_type, self.last_trade_at_ms) {
            (QuoteDataType::Frozen | QuoteDataType::DelayedFrozen, Some(last_trade_at_ms)) => {
                self.updated_at_ms.min(last_trade_at_ms)
            }
            _ => self.updated_at_ms,
        };
        Some(StockQuote {
            symbol: self.symbol.clone(),
            conid: self.conid,
            currency: self.currency.clone(),
            bid: self.bid,
            ask: self.ask,
            last: self.last,
            previous_close: self.previous_close,
            data_type,
            updated_at_ms,
            last_trade_at_ms: self.last_trade_at_ms,
            price_increment_rules: self.price_increment_rules.clone(),
        })
    }
}

/// First delay before retrying a failed tick-rule lookup.
const PRICE_RULES_RETRY_INITIAL: Duration = Duration::from_secs(1);
/// Longest delay between tick-rule lookups.
const PRICE_RULES_RETRY_MAX: Duration = Duration::from_secs(60);

/// Delay before tick-rule lookup attempt `attempt` (1 for the first retry):
/// doubling from one second, capped at a minute.
fn price_rules_retry_delay(attempt: u32) -> Duration {
    PRICE_RULES_RETRY_INITIAL
        .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1).min(16)))
        .min(PRICE_RULES_RETRY_MAX)
}

/// Looks up a contract's tick rules in the background until it succeeds.
///
/// A failed lookup is never recorded as "no rules": the receiver holds none
/// until a lookup succeeds, and the task retries after `delay(attempt)`.
/// It stops after the first success, or once every receiver is dropped.
///
/// # Arguments
///
/// * `lookup` - One lookup attempt.
/// * `delay` - Wait before retry `attempt`, counting from 1.
///
/// # Returns
///
/// A receiver that holds the rules once a lookup succeeds.
fn spawn_retrying_price_rules<F, Fut, D>(
    mut lookup: F,
    delay: D,
) -> tokio::sync::watch::Receiver<Option<Vec<PriceIncrementRule>>>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<Vec<PriceIncrementRule>, GatewayError>> + Send,
    D: Fn(u32) -> Duration + Send + 'static,
{
    let (sender, receiver) = tokio::sync::watch::channel(None);
    tokio::spawn(async move {
        let mut attempt = 0;
        loop {
            tokio::select! {
                () = sender.closed() => return,
                result = lookup() => match result {
                    Ok(rules) => {
                        let _ = sender.send(Some(rules));
                        return;
                    }
                    Err(error) => {
                        attempt += 1;
                        tracing::debug!(%error, attempt, "IBKR stock tick-rule lookup failed; retrying");
                    }
                },
            }
            tokio::select! {
                () = sender.closed() => return,
                () = tokio::time::sleep(delay(attempt)) => {}
            }
        }
    });
    receiver
}

/// Keeps a finite positive stock price; IBKR reports a missing side as `-1`.
fn stock_quote_price(price: f64) -> Option<f64> {
    (price.is_finite() && price > 0.0).then_some(price)
}

/// Outcome of waiting on one stock quote market-data line.
#[derive(Debug)]
enum StockQuoteWait {
    /// The quote changed.
    Quote(StockQuote),
    /// A live line delivered no provider item within the idle timeout.
    Idle,
    /// The line or the connection failed.
    Failed(GatewayError),
    /// IBKR ended the line.
    Ended,
}

/// Waits for the next changed quote, replacing a live line that went idle
/// and requesting a delayed line again on `delayed_recheck`'s schedule.
///
/// A delayed line that is requested again forgets its mode and prices, so
/// the new line publishes nothing until its own mode is known.
///
/// An idle line is not an outage: it is resubscribed in place and the wait
/// continues, so consumers see no unavailable update. A delayed line is
/// resubscribed the same way, so IBKR serves it live once the account's
/// live data is available again (see [`DELAYED_QUOTE_RECHECK_INTERVAL`]).
/// Only a failed resubscribe ends the wait, with that failure.
async fn next_stock_quote_resubscribing<L, Ns, N>(
    line: &mut L,
    mut notices: Ns,
    state: &mut StockQuoteState,
    rules: &mut QuoteRules,
    mut now_ms: N,
    idle_timeout: Duration,
    delayed_recheck: &mut DelayedQuoteRecheck,
) -> Option<Result<StockQuote, GatewayError>>
where
    L: StockQuoteLine,
    Ns: Stream<Item = ibapi::Notice> + Unpin,
    N: FnMut() -> i64,
{
    /// What ended one wait.
    enum Woke {
        Rules(Result<(), tokio::sync::watch::error::RecvError>),
        Ticks(StockQuoteWait),
        DelayedRecheck,
    }
    loop {
        let recheck_at = delayed_recheck.deadline_for(state.data_type());
        // Only the tick wait races the rules: it is cancel-safe (an applied
        // tick stays in the state, an unread one in the stream). A started
        // resubscribe is never raced, because dropping it after the old line
        // is cancelled would leave the stock without a line.
        let woke = tokio::select! {
            changed = rules.receiver.changed(), if rules.open => Woke::Rules(changed),
            wait = next_stock_quote(line.ticks(), &mut notices, state, &mut now_ms, idle_timeout) => {
                Woke::Ticks(wait)
            }
            () = tokio::time::sleep_until(recheck_at.unwrap_or_else(tokio::time::Instant::now)),
                if recheck_at.is_some() => Woke::DelayedRecheck,
        };
        match woke {
            Woke::Rules(Err(_)) => rules.open = false,
            Woke::Rules(Ok(())) => {
                let latest = rules.receiver.borrow_and_update().clone();
                // The current quote is sent again with its rules, so a quiet
                // market does not wait for its next tick.
                if let Some(latest) = latest
                    && state.set_price_increment_rules(latest)
                    && let Some(quote) = state.quote()
                {
                    return Some(Ok(quote));
                }
            }
            Woke::Ticks(StockQuoteWait::Quote(quote)) => return Some(Ok(quote)),
            Woke::Ticks(StockQuoteWait::Failed(error)) => return Some(Err(error)),
            Woke::Ticks(StockQuoteWait::Ended) => return None,
            Woke::Ticks(StockQuoteWait::Idle) => {
                if let Err(error) = line.resubscribe().await {
                    return Some(Err(error));
                }
            }
            Woke::DelayedRecheck => {
                delayed_recheck.fired();
                if let Err(error) = line.resubscribe().await {
                    return Some(Err(error));
                }
                // The new line's mode report classifies its own ticks.
                state.forget_mode_and_prices();
            }
        }
    }
}

/// Sends one regulatory snapshot request for a stock in real-time mode.
///
/// Real-time mode (`reqMarketDataType(1)`) keeps IBKR from falling back to
/// delayed data; an account that cannot have live data gets IBKR's refusal
/// instead. The mode lock is released before the ticks are collected.
///
/// # Errors
///
/// Returns an availability error when the mode lock or the request does not
/// complete within `QUOTE_TIMEOUT`, or the provider error either step failed
/// with.
async fn request_stock_quote_snapshot(
    client: &Client,
    market_data_mode: &Mutex<()>,
    contract: &Contract,
) -> Result<Subscription<TickTypes>, GatewayError> {
    let held = lock_market_data_mode(market_data_mode).await?;
    send_market_data_request(
        client,
        &held,
        MarketDataType::Realtime,
        "stock quote snapshot",
        client
            .market_data(contract)
            .snapshot()
            .regulatory_snapshot()
            .subscribe(),
    )
    .await
}

/// How a stock quote snapshot's collection ended.
#[derive(Debug, PartialEq)]
enum SnapshotEnd {
    /// IBKR ended the snapshot (`tickSnapshotEnd`, or the stream closed).
    Ended,
    /// A live bid and ask arrived, so the rest was not waited for.
    Complete,
    /// The deadline passed after some live price arrived: a one-sided or
    /// last-only book that IBKR would end only after its own wait.
    Deadline,
}

/// IBKR data advisories that mean no live data follows a real-time
/// request: 10089 (the API needs an additional subscription; delayed data is
/// available) and 10167 (displaying delayed data instead).
const NO_LIVE_DATA_ADVISORY_CODES: [i32; 2] = [10089, 10167];

/// Collects one stock quote snapshot's ticks into `state`.
///
/// Collection stops at IBKR's snapshot end, or as soon as the book has a
/// positive bid and ask from non-delayed ticks: IBKR can take up to eleven
/// seconds to end a snapshot whose other fields never arrive, and an order
/// is waiting on it. At `timeout` the prices collected so far are kept when
/// there are any, so a one-sided book still prices. Farm-status warnings
/// and other advisories are skipped; connectivity notices reach only the
/// connection's notice stream, so a lost Gateway shows as the deadline.
///
/// # Errors
///
/// Returns a provider error carrying IBKR's own message for an error notice
/// (a competing live session, an unknown contract) or an advisory saying no
/// live data follows (a missing subscription), a provider error for a failed
/// stream, and an availability error when the deadline passes before any
/// price arrived.
async fn collect_stock_quote_snapshot<S, N>(
    stream: &mut S,
    state: &mut StockQuoteState,
    mut now_ms: N,
    timeout: Duration,
) -> Result<SnapshotEnd, GatewayError>
where
    S: Stream<Item = Result<SubscriptionItem<TickTypes>, ibapi::Error>> + Unpin,
    N: FnMut() -> i64,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let Ok(item) = tokio::time::timeout_at(deadline, stream.next()).await else {
            let priced = [state.bid, state.ask, state.last]
                .iter()
                .any(|price| price.is_some_and(|price| price > 0.0));
            return if priced {
                Ok(SnapshotEnd::Deadline)
            } else {
                Err(GatewayError::Unavailable(
                    "IBKR stock quote snapshot timed out".to_string(),
                ))
            };
        };
        let notice = match item {
            None | Some(Ok(SubscriptionItem::Data(TickTypes::SnapshotEnd))) => {
                return Ok(SnapshotEnd::Ended);
            }
            Some(Ok(SubscriptionItem::Data(tick))) => {
                state.apply(tick, now_ms());
                if !state.delayed_ticks
                    && state.bid.is_some_and(|bid| bid > 0.0)
                    && state.ask.is_some_and(|ask| ask > 0.0)
                {
                    return Ok(SnapshotEnd::Complete);
                }
                continue;
            }
            Some(Ok(SubscriptionItem::Notice(notice)) | Err(ibapi::Error::Notice(notice))) => {
                notice
            }
            Some(Err(error)) => return Err(provider_error("stock quote snapshot", error)),
        };
        let informational = matches!(
            notice.category(),
            NoticeCategory::Warning
                | NoticeCategory::DataAdvisory
                | NoticeCategory::Cancellation
                | NoticeCategory::SystemMessage
        );
        if informational && !NO_LIVE_DATA_ADVISORY_CODES.contains(&notice.code) {
            continue;
        }
        return Err(GatewayError::Provider(format!(
            "IBKR refused a live snapshot ({}): {}",
            notice.code,
            notice.message.trim()
        )));
    }
}

/// The live quote a collected snapshot priced, or why it cannot be one.
///
/// The snapshot is requested in real-time mode, so its plain ticks are
/// live even when IBKR sends no mode report; a delayed tick or a non-live
/// mode report means IBKR did not serve live data after all.
///
/// # Errors
///
/// Returns a provider error for delayed or frozen data, and a contract
/// error when the snapshot carried no bid, ask or last.
fn live_snapshot_quote(mut state: StockQuoteState) -> Result<StockQuote, GatewayError> {
    if state.reported_type.is_none() && !state.delayed_ticks {
        state.reported_type = Some(MarketDataType::Realtime);
    }
    // Unreachable after the default above; an unknown mode is never live.
    let data_type = state.data_type().unwrap_or(QuoteDataType::Delayed);
    if data_type != QuoteDataType::Live {
        return Err(GatewayError::Provider(format!(
            "IBKR answered the stock quote snapshot with {} data",
            quote_data_type_label(data_type)
        )));
    }
    let has_price = [state.bid, state.ask, state.last]
        .iter()
        .any(|price| price.is_some_and(|price| price > 0.0));
    if !has_price {
        return Err(GatewayError::Contract(format!(
            "IBKR returned no bid, ask or last for {}",
            state.symbol
        )));
    }
    state.quote().ok_or_else(|| {
        GatewayError::Contract(format!("IBKR returned no quote for {}", state.symbol))
    })
}

/// Human label of a market-data mode for messages.
fn quote_data_type_label(data_type: QuoteDataType) -> &'static str {
    match data_type {
        QuoteDataType::Live => "live",
        QuoteDataType::Frozen => "frozen",
        QuoteDataType::Delayed => "delayed",
        QuoteDataType::DelayedFrozen => "delayed frozen",
    }
}

/// Waits for the next changed quote on a provider market-data stream.
///
/// `notices` carries the connection's unrouted TWS notices. Connectivity
/// loss ends the wait with an availability error. A live quote that
/// receives no provider item at all within `idle_timeout` ends it as
/// [`StockQuoteWait::Idle`]: IBKR can drop a market-data line without ending
/// its request, which would otherwise leave a stale quote looking current.
///
/// The idle deadline is one timer for the whole wait, pushed back only when
/// this line's own stream yields. Connection-wide notices (farm status, or
/// notices caused by other streams on the shared client) never extend it, so
/// a steady trickle of them cannot hide a line that went silent.
async fn next_stock_quote<S, Ns, N>(
    stream: &mut S,
    mut notices: Ns,
    state: &mut StockQuoteState,
    mut now_ms: N,
    idle_timeout: Duration,
) -> StockQuoteWait
where
    S: Stream<Item = Result<SubscriptionItem<TickTypes>, ibapi::Error>> + Unpin,
    Ns: Stream<Item = ibapi::Notice> + Unpin,
    N: FnMut() -> i64,
{
    let mut notices_open = true;
    let idle = tokio::time::sleep(idle_timeout);
    tokio::pin!(idle);
    loop {
        let watch_idle = state.data_type() == Some(QuoteDataType::Live);
        tokio::select! {
            item = stream.next() => {
                idle.as_mut().reset(tokio::time::Instant::now() + idle_timeout);
                match item {
                Some(Ok(SubscriptionItem::Data(tick))) => {
                    if state.apply(tick, now_ms())
                        && let Some(quote) = state.quote()
                    {
                        return StockQuoteWait::Quote(quote);
                    }
                }
                Some(Ok(SubscriptionItem::Notice(_))) => {}
                Some(Err(error)) => {
                    return StockQuoteWait::Failed(contract_lookup_error("stock quote stream", error));
                }
                None => return StockQuoteWait::Ended,
                }
            },
            notice = notices.next(), if notices_open => match notice {
                Some(notice) if QUOTE_CONNECTIVITY_LOSS_CODES.contains(&notice.code) => {
                    return StockQuoteWait::Failed(GatewayError::Unavailable(format!(
                        "IBKR market data connection was interrupted ({})",
                        notice.code
                    )));
                }
                Some(_) => {}
                None => notices_open = false,
            },
            () = &mut idle, if watch_idle => {
                return StockQuoteWait::Idle;
            }
        }
    }
}

/// Builds a contract-details query for one IBKR contract id and type.
///
/// ibapi sends the query's `security_type` on the wire (`sec_type`), and its
/// default is `Stock` (`STK`), so a query by conid must name the type it
/// expects: an option conid sent as `STK` resolves nothing.
///
/// # Errors
///
/// Returns an input error for a conid that is not a positive 32-bit id.
fn contract_id_query(conid: i64, security_type: SecurityType) -> Result<Contract, GatewayError> {
    let contract_id = i32::try_from(conid)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| GatewayError::Input("IBKR conid is out of range".to_string()))?;
    Ok(Contract {
        contract_id,
        security_type,
        ..Default::default()
    })
}

/// Query for the listed option an option order names by conid.
fn option_order_query(conid: i64) -> Result<Contract, GatewayError> {
    contract_id_query(conid, SecurityType::Option)
}

/// Query for the listed option the single-option quote names by conid.
fn option_quote_query(conid: i64) -> Result<Contract, GatewayError> {
    contract_id_query(conid, SecurityType::Option)
}

/// Query for the stock a stock order or quote names by conid.
fn stock_conid_query(conid: i64) -> Result<Contract, GatewayError> {
    contract_id_query(conid, SecurityType::Stock)
}

/// Resolves one contract from a by-conid query ([`contract_id_query`]),
/// keeping only details of the query's security type.
///
/// # Errors
///
/// Returns a contract error when IBKR resolves no contract of that type.
async fn resolve_contract_id(
    client: &Arc<Client>,
    query: Contract,
) -> Result<Contract, GatewayError> {
    let details = contract_details(client, &query)
        .await
        .map_err(|error| contract_lookup_error("contract details", error))?;
    details
        .into_iter()
        .find(|details| details.contract.security_type == query.security_type)
        .map(|details| details.contract)
        .ok_or_else(|| {
            GatewayError::Contract(format!("IBKR did not resolve conid {}", query.contract_id))
        })
}

/// Looks up one listed option's details by contract id in a single request.
///
/// # Errors
///
/// Returns an input error for an out-of-range conid and a contract error
/// when IBKR resolves no option with that id.
async fn option_contract_details(
    client: &Arc<Client>,
    conid: i64,
) -> Result<ContractDetails, GatewayError> {
    let query = option_quote_query(conid)?;
    let contract_id = query.contract_id;
    contract_details(client, &query)
        .await
        .map_err(|error| contract_lookup_error("option contract details", error))?
        .into_iter()
        .find(|details| {
            details.contract.contract_id == contract_id
                && details.contract.security_type == SecurityType::Option
        })
        .ok_or_else(|| GatewayError::Contract(format!("IBKR did not resolve option conid {conid}")))
}

/// Requests contract details and keeps only the date in each non-bond
/// contract's `last_trade_date_or_contract_month`.
///
/// IB Gateway sends that field as `YYYYMMDD HH:MM:SS Zone` for options
/// (`20261127 13:15:00 US/Eastern`). IBKR's own clients split it on decode,
/// but `ibapi` does so only for bonds, and a contract sent back with the
/// suffix is rejected (error 10372), which failed every option quote and
/// order. Every lookup goes through here, and open-order contracts that are
/// placed again are trimmed in `linked_exits::working_orders`.
///
/// # Errors
///
/// Returns the `ibapi` error when the contract-details request fails.
async fn contract_details(
    client: &Arc<Client>,
    query: &Contract,
) -> Result<Vec<ContractDetails>, ibapi::Error> {
    let mut details = client.contract_details(query).await?;
    for entry in &mut details {
        normalize_last_trade_date(&mut entry.contract);
    }
    Ok(details)
}

/// Trims a non-bond `last_trade_date_or_contract_month` to its leading
/// date or contract month; see [`contract_details`].
///
/// Splits like IBKR's reference clients: on `-` when present, otherwise on
/// whitespace.
fn normalize_last_trade_date(contract: &mut Contract) {
    if contract.security_type == SecurityType::Bond {
        return;
    }
    let raw = &contract.last_trade_date_or_contract_month;
    let date = if raw.contains('-') {
        raw.split('-').next().unwrap_or("")
    } else {
        raw.split_whitespace().next().unwrap_or("")
    };
    if date.len() != raw.len() {
        contract.last_trade_date_or_contract_month = date.to_string();
    }
}

async fn first_contract_details(
    client: &Arc<Client>,
    contract: &Contract,
) -> Result<ContractDetails, GatewayError> {
    contract_details(client, contract)
        .await
        .map_err(|error| provider_error("contract details", error))?
        .into_iter()
        .find(|details| details.contract.contract_id == contract.contract_id)
        .ok_or_else(|| GatewayError::Contract("IBKR returned no contract details".to_string()))
}

fn history_bar(value: &str) -> Result<HistoricalBarSize, GatewayError> {
    match value.trim() {
        "1m" => Ok(HistoricalBarSize::Min),
        "2m" => Ok(HistoricalBarSize::Min2),
        "3m" => Ok(HistoricalBarSize::Min3),
        "5m" => Ok(HistoricalBarSize::Min5),
        "10m" => Ok(HistoricalBarSize::Min10),
        "15m" => Ok(HistoricalBarSize::Min15),
        "30m" => Ok(HistoricalBarSize::Min30),
        "1h" => Ok(HistoricalBarSize::Hour),
        "2h" => Ok(HistoricalBarSize::Hour2),
        "3h" => Ok(HistoricalBarSize::Hour3),
        "4h" => Ok(HistoricalBarSize::Hour4),
        "8h" => Ok(HistoricalBarSize::Hour8),
        "1d" => Ok(HistoricalBarSize::Day),
        "1w" => Ok(HistoricalBarSize::Week),
        _ => Err(GatewayError::Input(
            "timeframe is not supported by IBKR history".to_string(),
        )),
    }
}

fn history_bar_millis(value: &str) -> Result<i64, GatewayError> {
    match value.trim() {
        "1m" => Ok(60_000),
        "2m" => Ok(120_000),
        "3m" => Ok(180_000),
        "5m" => Ok(300_000),
        "10m" => Ok(600_000),
        "15m" => Ok(900_000),
        "30m" => Ok(1_800_000),
        "1h" => Ok(3_600_000),
        "2h" => Ok(7_200_000),
        "3h" => Ok(10_800_000),
        "4h" => Ok(14_400_000),
        "8h" => Ok(28_800_000),
        "1d" => Ok(86_400_000),
        "1w" => Ok(604_800_000),
        _ => Err(GatewayError::Input(
            "timeframe is not supported by IBKR history".to_string(),
        )),
    }
}

fn history_duration(from: Option<i64>, to: Option<i64>, fallback_ms: i64) -> HistoricalDuration {
    let millis = match (from, to) {
        (Some(from), Some(to)) if to > from => to - from,
        _ => fallback_ms,
    }
    .max(1_000);
    if millis <= 86_400_000 {
        HistoricalDuration::seconds(
            i32::try_from((millis + 999) / 1_000)
                .unwrap_or(i32::MAX)
                .max(1),
        )
    } else if millis <= 365 * 86_400_000 {
        HistoricalDuration::days(
            i32::try_from((millis + 86_399_999) / 86_400_000)
                .unwrap_or(365)
                .max(1),
        )
    } else {
        HistoricalDuration::years(
            i32::try_from((millis + 31_535_999_999) / 31_536_000_000)
                .unwrap_or(20)
                .clamp(1, 20),
        )
    }
}

/// The end of a history request: the caller's bound, never later than now.
///
/// Charts ask through the forming candle's close, which lies in the future;
/// IBKR's end time names data that exists, so a later bound is read as now.
fn history_end(to: Option<i64>) -> Result<OffsetDateTime, GatewayError> {
    let now = OffsetDateTime::now_utc();
    match to {
        Some(to) => OffsetDateTime::from_unix_timestamp(to / 1_000)
            .map(|end| end.min(now))
            .map_err(|error| {
                GatewayError::Input(format!("invalid historical end timestamp: {error}"))
            }),
        None => Ok(now),
    }
}

fn normalize_bar(bar: &ibapi::market_data::historical::Bar) -> Option<Candle> {
    let timestamp = match bar.date {
        BarTimestamp::Date(date) => date.midnight().assume_utc().unix_timestamp() * 1_000,
        BarTimestamp::DateTime(date_time) => date_time.unix_timestamp() * 1_000,
    };
    (timestamp > 0
        && bar.open.is_finite()
        && bar.high.is_finite()
        && bar.low.is_finite()
        && bar.close.is_finite()
        && bar.open > 0.0
        && bar.high >= bar.low
        && bar.low > 0.0
        && bar.close > 0.0)
        .then_some(Candle {
            timestamp,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume.max(0.0),
            confirmed: true,
            is_snapshot: None,
        })
}

struct SelectedOptionChain {
    trading_class: String,
    multiplier: String,
    expirations: Vec<String>,
    strikes: Vec<f64>,
}

async fn load_smart_option_chain(
    client: &Arc<Client>,
    underlying: &Contract,
    symbol: &str,
) -> Result<Option<SelectedOptionChain>, GatewayError> {
    // The builder's exchange is IBKR's `futFopExchange`, a futures-option
    // filter; a stock underlying leaves it unset to list every exchange.
    let subscription = client
        .option_chain(symbol, SecurityType::Stock, underlying.contract_id)
        .subscribe()
        .await
        .map_err(|error| provider_error("option chain parameters", error))?;
    let mut data = subscription.filter_data();
    let chains = tokio::time::timeout(READ_TIMEOUT, async {
        let mut chains = Vec::new();
        while let Some(item) = data.next().await {
            chains.push(item.map_err(|error| provider_error("option chain parameters", error))?);
        }
        Ok::<_, GatewayError>(chains)
    })
    .await
    .map_err(|_| GatewayError::Unavailable("IBKR option chain timed out".to_string()))??;
    Ok(select_smart_option_chain(chains))
}

/// Selects the richest SMART-routable stock option parameters, when available.
fn select_smart_option_chain(chains: Vec<OptionChain>) -> Option<SelectedOptionChain> {
    chains
        .into_iter()
        .filter(|chain| chain.exchange == "SMART")
        .max_by_key(|chain| chain.expirations.len().saturating_mul(chain.strikes.len()))
        .map(|chain| SelectedOptionChain {
            trading_class: chain.trading_class,
            multiplier: chain.multiplier,
            expirations: chain.expirations,
            strikes: chain.strikes,
        })
}

/// The chain's unexpired expiries, nearest first, each with IBKR's own value.
fn listed_expiries(values: &[String]) -> Vec<(NaiveDate, String)> {
    let today = Utc::now().date_naive();
    let mut listed = values
        .iter()
        .filter_map(|value| {
            NaiveDate::parse_from_str(value.trim(), "%Y%m%d")
                .ok()
                .filter(|date| *date >= today)
                .map(|date| (date, value.trim().to_string()))
        })
        .collect::<Vec<_>>();
    listed.sort();
    listed.dedup_by_key(|(date, _)| *date);
    listed
}

/// Keep the contracts on the `per_side` nearest resolved strikes each side of
/// `price`; the rest were candidates for an expiry that lists fewer strikes.
fn keep_nearest_listed_strikes(
    contracts: Vec<ContractDetails>,
    price: f64,
    per_side: usize,
) -> Vec<ContractDetails> {
    // A call and a put share each strike, which must count once per side.
    let mut listed = contracts
        .iter()
        .map(|details| details.contract.strike)
        .collect::<Vec<_>>();
    listed.sort_by(f64::total_cmp);
    listed.dedup_by(|left, right| left.total_cmp(right).is_eq());
    let kept = select_strikes(&listed, price, per_side);
    contracts
        .into_iter()
        .filter(|details| {
            kept.iter()
                .any(|strike| strike.total_cmp(&details.contract.strike).is_eq())
        })
        .collect()
}

fn select_strikes(values: &[f64], price: f64, per_side: usize) -> Vec<f64> {
    let mut below = values
        .iter()
        .copied()
        .filter(|strike| strike.is_finite() && *strike <= price)
        .collect::<Vec<_>>();
    below.sort_by(|left, right| right.total_cmp(left));
    below.truncate(per_side);
    let mut above = values
        .iter()
        .copied()
        .filter(|strike| strike.is_finite() && *strike > price)
        .collect::<Vec<_>>();
    above.sort_by(f64::total_cmp);
    above.truncate(per_side);
    below.extend(above);
    below.sort_by(f64::total_cmp);
    below.dedup_by(|left, right| left.total_cmp(right).is_eq());
    below
}

async fn resolve_option_contract(
    client: &Arc<Client>,
    symbol: &str,
    expiry: &str,
    strike: f64,
    right: OptionRight,
    trading_class: &str,
    multiplier: &str,
) -> Result<ContractDetails, GatewayError> {
    let mut query = Contract::option(symbol, expiry, strike, right);
    query.trading_class = trading_class.to_string();
    query.multiplier = multiplier.to_string();
    let details = contract_details(client, &query)
        .await
        .map_err(|error| contract_lookup_error("option contract details", error))?;
    details
        .into_iter()
        .find(|details| details.contract.exchange.as_str() == "SMART")
        .ok_or_else(|| {
            GatewayError::Contract("IBKR did not resolve an option contract".to_string())
        })
}

fn skip_expected_option_contract_miss<T>(
    result: Result<T, GatewayError>,
) -> Option<Result<T, GatewayError>> {
    match result {
        Err(GatewayError::Contract(_)) => None,
        result => Some(result),
    }
}

fn require_option_contracts<T>(contracts: Vec<T>, symbol: &str) -> Result<Vec<T>, GatewayError> {
    if contracts.is_empty() {
        return Err(GatewayError::Contract(format!(
            "IBKR returned no usable nearby option contracts for {symbol}"
        )));
    }
    Ok(contracts)
}

#[derive(Default)]
struct MarketQuote {
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
    mark: Option<f64>,
    close: Option<f64>,
    bid_size: Option<f64>,
    ask_size: Option<f64>,
    volume: Option<f64>,
    open_interest: Option<f64>,
    delta: Option<f64>,
    delayed: bool,
    /// Whether a plain (not delayed) positive bid or ask arrived. Delayed
    /// data comes as IBKR's delayed tick types, so such a book is live (or
    /// frozen) even when delayed greeks or volume arrived with it.
    live_book: bool,
    partial_entitlement: bool,
    quote_timestamp_ms: i64,
    /// The quoted option's right. IB Gateway sends an option both call and
    /// put open-interest and volume ticks, one of them zero, so only the
    /// ticks for this right are kept.
    right: Option<OptionRight>,
}

impl MarketQuote {
    fn reference_price(&self) -> Option<f64> {
        self.last
            .filter(|value| *value > 0.0)
            .or_else(|| self.mark.filter(|value| *value > 0.0))
            .or_else(|| {
                Some(
                    (self.bid.filter(|value| *value > 0.0)?
                        + self.ask.filter(|value| *value > 0.0)?)
                        / 2.0,
                )
            })
            .or_else(|| self.close.filter(|value| *value > 0.0))
    }
}

/// Collects a stock snapshot or a bounded, cancellable option quote stream.
///
/// The request is sent in delayed mode under `market_data_mode`, which is
/// released before the ticks are collected.
async fn snapshot_quote(
    client: &Arc<Client>,
    market_data_mode: &Mutex<()>,
    contract: &Contract,
    option: bool,
) -> Result<MarketQuote, GatewayError> {
    let builder = client.market_data(contract);
    let builder = if option {
        builder.generic_ticks(&["100", "101"])
    } else {
        builder.snapshot()
    };
    let label = if option {
        "option market data"
    } else {
        "market-data snapshot"
    };
    let mut subscription = {
        let held = lock_market_data_mode(market_data_mode).await?;
        send_market_data_request(
            client,
            &held,
            MarketDataType::Delayed,
            label,
            builder.subscribe(),
        )
        .await?
    };
    let deadline = tokio::time::Instant::now() + QUOTE_TIMEOUT;
    let mut quote = MarketQuote {
        right: if option { contract.right } else { None },
        ..MarketQuote::default()
    };
    loop {
        let item = match tokio::time::timeout_at(deadline, subscription.next()).await {
            Ok(Some(item)) => item,
            Ok(None) => break,
            Err(_) if option => break,
            Err(_) => {
                return Err(GatewayError::Unavailable(
                    "IBKR market-data snapshot timed out".to_string(),
                ));
            }
        };
        match item {
            Ok(SubscriptionItem::Data(TickTypes::SnapshotEnd)) => break,
            Ok(SubscriptionItem::Data(tick)) => apply_tick(&mut quote, tick),
            Ok(SubscriptionItem::Notice(notice)) => {
                apply_quote_notice(&mut quote, &notice, option, label)?;
            }
            Err(ibapi::Error::Notice(notice))
                if option && apply_partial_option_notice(&mut quote, &notice) => {}
            Err(error) => return Err(provider_error(label, error)),
        }
        if option && option_quote_collection_complete(&quote) {
            break;
        }
    }
    if option {
        subscription.cancel().await;
    }
    Ok(quote)
}

/// Applies one notice from a quote stream.
///
/// An option notice of partial entitlement makes the quote non-tradable. An
/// option is marked delayed only by IBKR's no-live-data advisories (10089,
/// 10167); its other advisories (a market-depth reset, a farm notice) leave a
/// live bid and ask live, since a live quote tagged delayed would be bought
/// as an uncapped market order when delayed buys are allowed. A stock
/// snapshot keeps treating every data advisory as delayed.
///
/// # Errors
///
/// Returns a provider error for an error notice.
fn apply_quote_notice(
    quote: &mut MarketQuote,
    notice: &ibapi::Notice,
    option: bool,
    label: &str,
) -> Result<(), GatewayError> {
    if option && apply_partial_option_notice(quote, notice) {
        return Ok(());
    }
    match notice.category() {
        NoticeCategory::DataAdvisory => {
            quote.delayed |= !option || NO_LIVE_DATA_ADVISORY_CODES.contains(&notice.code);
            Ok(())
        }
        NoticeCategory::Error => Err(GatewayError::Provider(format!(
            "IBKR {label} failed: {}",
            notice.message
        ))),
        _ => Ok(()),
    }
}

/// Records whether an option notice permits only a non-tradable partial quote.
fn apply_partial_option_notice(quote: &mut MarketQuote, notice: &ibapi::Notice) -> bool {
    if !PARTIAL_OPTION_MARKET_DATA_CODES.contains(&notice.code) {
        return false;
    }
    quote.partial_entitlement = true;
    true
}

/// Returns whether an option stream has every field required for its data mode.
///
/// A delayed stream waits for the top of book and a delta (its greeks tick),
/// which is what a delayed-quote market buy ranks by; its volume and open
/// interest arrive with the first ticks, and an absent one is not waited for.
fn option_quote_collection_complete(quote: &MarketQuote) -> bool {
    let top_of_book_complete = quote.bid.is_some()
        && quote.ask.is_some()
        && quote.bid_size.is_some()
        && quote.ask_size.is_some()
        && quote.quote_timestamp_ms > 0;
    top_of_book_complete
        && quote.delta.is_some()
        && (quote.delayed || (quote.volume.is_some() && quote.open_interest.is_some()))
}

fn positive(value: f64) -> Option<f64> {
    (value.is_finite() && value >= 0.0).then_some(value)
}

/// Normalizes every supported IB market-data event into one quote accumulator.
fn apply_tick(quote: &mut MarketQuote, tick: TickTypes) {
    match tick {
        TickTypes::Price(value) => apply_price(quote, value.tick_type, value.price),
        TickTypes::Size(value) => apply_size(quote, value.tick_type, value.size),
        TickTypes::PriceSize(value) => {
            apply_price(quote, value.price_tick_type, value.price);
            apply_size(quote, value.size_tick_type, value.size);
        }
        TickTypes::Generic(value) => {
            if is_other_option_side_tick(quote, &value.tick_type) {
                return;
            }
            match value.tick_type {
                TickType::OptionCallVolume | TickType::OptionPutVolume | TickType::Volume => {
                    quote.volume = positive(value.value);
                }
                TickType::OptionCallOpenInterest
                | TickType::OptionPutOpenInterest
                | TickType::OpenInterest => {
                    quote.open_interest = positive(value.value);
                }
                _ => {}
            }
        }
        TickTypes::OptionComputation(value) => {
            // Delayed greeks are IBKR's model on the delayed quote: an
            // account without live option data still gets a delta to rank by.
            let delayed = matches!(
                value.field,
                TickType::DelayedModelOption
                    | TickType::DelayedBidOption
                    | TickType::DelayedAskOption
            );
            let model = matches!(
                value.field,
                TickType::ModelOption | TickType::DelayedModelOption
            );
            if delayed
                || matches!(
                    value.field,
                    TickType::ModelOption | TickType::BidOption | TickType::AskOption
                )
            {
                // IB Gateway often sends a bid or ask computation without a
                // delta right after the model's, so a tick without one never
                // clears it, and the model's delta wins over the bid's or ask's.
                if let Some(delta) = value.delta.filter(|delta| (-1.0..=1.0).contains(delta))
                    && (model || quote.delta.is_none())
                {
                    quote.delta = Some(delta);
                }
                if model && let Some(mark) = value.option_price.and_then(positive) {
                    quote.mark = Some(mark);
                }
            }
            quote.delayed |= delayed;
        }
        TickTypes::MarketDataType(data_type) => {
            quote.delayed = matches!(
                data_type,
                MarketDataType::Delayed | MarketDataType::DelayedFrozen
            );
        }
        TickTypes::String(value)
            if matches!(
                value.tick_type,
                TickType::LastTimestamp | TickType::DelayedLastTimestamp
            ) =>
        {
            quote.delayed |= value.tick_type == TickType::DelayedLastTimestamp;
            quote.quote_timestamp_ms = value
                .value
                .trim()
                .parse::<i64>()
                .ok()
                .map(|seconds| seconds.saturating_mul(1_000))
                .unwrap_or(0);
        }
        _ => {}
    }
}

/// Applies one standalone or combined price tick to a quote accumulator.
fn apply_price(quote: &mut MarketQuote, tick_type: TickType, price: f64) {
    match tick_type {
        TickType::Bid => {
            quote.bid = positive(price);
            quote.live_book |= quote.bid.is_some_and(|bid| bid > 0.0);
        }
        TickType::Ask => {
            quote.ask = positive(price);
            quote.live_book |= quote.ask.is_some_and(|ask| ask > 0.0);
        }
        TickType::Last => quote.last = positive(price),
        TickType::MarkPrice => quote.mark = positive(price),
        TickType::Close => quote.close = positive(price),
        TickType::DelayedBid => {
            quote.delayed = true;
            quote.bid = positive(price);
        }
        TickType::DelayedAsk => {
            quote.delayed = true;
            quote.ask = positive(price);
        }
        TickType::DelayedLast => {
            quote.delayed = true;
            quote.last = positive(price);
        }
        TickType::DelayedClose => {
            quote.delayed = true;
            quote.close = positive(price);
        }
        _ => {}
    }
}

/// Returns whether a tick is the open interest or volume of the opposite
/// right to the quoted option; see [`MarketQuote::right`].
fn is_other_option_side_tick(quote: &MarketQuote, tick_type: &TickType) -> bool {
    matches!(
        (quote.right, tick_type),
        (
            Some(OptionRight::Call),
            TickType::OptionPutOpenInterest | TickType::OptionPutVolume
        ) | (
            Some(OptionRight::Put),
            TickType::OptionCallOpenInterest | TickType::OptionCallVolume
        )
    )
}

/// Applies one standalone or combined size tick to a quote accumulator.
fn apply_size(quote: &mut MarketQuote, tick_type: TickType, size: f64) {
    if is_other_option_side_tick(quote, &tick_type) {
        return;
    }
    match tick_type {
        TickType::BidSize => quote.bid_size = positive(size),
        TickType::AskSize => quote.ask_size = positive(size),
        TickType::Volume | TickType::OptionCallVolume | TickType::OptionPutVolume => {
            quote.volume = positive(size);
        }
        TickType::OptionCallOpenInterest
        | TickType::OptionPutOpenInterest
        | TickType::OpenInterest => {
            quote.open_interest = positive(size);
        }
        TickType::DelayedBidSize => {
            quote.delayed = true;
            quote.bid_size = positive(size);
        }
        TickType::DelayedAskSize => {
            quote.delayed = true;
            quote.ask_size = positive(size);
        }
        TickType::DelayedVolume => {
            quote.delayed = true;
            quote.volume = positive(size);
        }
        _ => {}
    }
}

async fn normalize_option_contract(
    client: &Arc<Client>,
    market_data_mode: &Mutex<()>,
    market_rules: &MarketRuleCache,
    details: ContractDetails,
) -> Result<OptionContract, GatewayError> {
    let quote = snapshot_quote(client, market_data_mode, &details.contract, true).await?;
    let price_increment_rules = price_rules(client, market_rules, &details).await?;
    let expiry = NaiveDate::parse_from_str(
        details
            .contract
            .last_trade_date_or_contract_month
            .get(..8)
            .unwrap_or(""),
        "%Y%m%d",
    )
    .map_err(|error| GatewayError::Contract(format!("invalid IBKR option expiry: {error}")))?;
    let right = normalize_option_right(details.contract.right)?;
    let multiplier = details
        .contract
        .multiplier
        .parse::<f64>()
        .map_err(|error| {
            GatewayError::Contract(format!("invalid IBKR option multiplier: {error}"))
        })?;
    let can_trade = option_quote_can_trade(&quote, &price_increment_rules);
    Ok(OptionContract {
        conid: i64::from(details.contract.contract_id),
        local_symbol: details.contract.local_symbol,
        right,
        strike: details.contract.strike,
        expiry: expiry.format("%Y-%m-%d").to_string(),
        multiplier,
        bid: quote.bid,
        ask: quote.ask,
        bid_size: quote.bid_size,
        ask_size: quote.ask_size,
        volume: quote.volume,
        open_interest: quote.open_interest,
        delta: quote.delta,
        mark: quote.mark,
        price_increment_rules: if can_trade {
            price_increment_rules
        } else {
            Vec::new()
        },
        quote_timestamp_ms: quote.quote_timestamp_ms,
        delayed: option_quote_delayed(&quote),
        can_trade,
    })
}

fn normalize_option_right(right: Option<OptionRight>) -> Result<OptionContractRight, GatewayError> {
    match right {
        Some(OptionRight::Call) => Ok(OptionContractRight::Call),
        Some(OptionRight::Put) => Ok(OptionContractRight::Put),
        None | Some(_) => Err(GatewayError::Contract(
            "IBKR option contract returned an unsupported right".to_string(),
        )),
    }
}

/// Whether an option quote is reported delayed: IBKR marked it delayed and
/// its bid and ask are not live. A live book that arrived with delayed greeks
/// or volume (an account entitled to only part of the data) is reported live
/// and, being delayed in part, not tradable, so the web app never buys it as
/// a delayed quote at market.
fn option_quote_delayed(quote: &MarketQuote) -> bool {
    quote.delayed && !quote.live_book
}

fn option_quote_can_trade(
    quote: &MarketQuote,
    price_increment_rules: &[PriceIncrementRule],
) -> bool {
    !quote.delayed
        && !quote.partial_entitlement
        && quote.quote_timestamp_ms > 0
        && quote.bid.is_some_and(|value| value > 0.0)
        && quote.ask.is_some_and(|value| value > 0.0)
        && !price_increment_rules.is_empty()
}

/// IBKR market rules, looked up one at a time and kept for the gateway's life.
///
/// `ibapi` routes market-rule answers by message type, not request id,
/// and `Client::market_rule` returns the first one to arrive. Two lookups in
/// flight on one client (two quote streams, an option chain's contracts, an
/// order's validation) could each read the other's rule and price a contract
/// on the wrong grid. Every lookup therefore goes through this cache: one
/// request at a time, the answer's rule id checked against the request (a
/// late answer to an abandoned request is refused, not used), and each rule
/// kept. Rule ids are IBKR-wide, and IBKR rarely changes a rule.
#[derive(Default)]
struct MarketRuleCache {
    /// Known rules by id. Held across a lookup, so only one is in flight.
    rules: Mutex<HashMap<i32, Vec<PriceIncrementRule>>>,
}

impl MarketRuleCache {
    /// Returns one market rule's increments, from the cache or one lookup.
    ///
    /// # Arguments
    ///
    /// * `rule_id` - IBKR market rule id.
    /// * `fetch` - One request; returns the rule id IBKR answered with and
    ///   its increments.
    ///
    /// # Errors
    ///
    /// Returns the lookup's error, a provider error when IBKR answers for a
    /// different rule, or a contract error for malformed increments. Nothing
    /// is cached on any error.
    async fn get<F, Fut>(
        &self,
        rule_id: i32,
        fetch: F,
    ) -> Result<Vec<PriceIncrementRule>, GatewayError>
    where
        F: FnOnce(i32) -> Fut,
        Fut: Future<Output = Result<(i32, Vec<PriceIncrementRule>), GatewayError>>,
    {
        let mut rules = self.rules.lock().await;
        if let Some(known) = rules.get(&rule_id) {
            return Ok(known.clone());
        }
        let (answered, increments) = fetch(rule_id).await?;
        if answered != rule_id {
            return Err(GatewayError::Provider(format!(
                "IBKR answered market rule {answered} to a request for {rule_id}"
            )));
        }
        validate_price_rules(&increments)?;
        rules.insert(rule_id, increments.clone());
        Ok(increments)
    }
}

async fn price_rules(
    client: &Arc<Client>,
    market_rules: &MarketRuleCache,
    details: &ContractDetails,
) -> Result<Vec<PriceIncrementRule>, GatewayError> {
    let smart_index = details
        .valid_exchanges
        .iter()
        .position(|exchange| exchange == "SMART")
        .unwrap_or(0);
    if let Some(rule_id) = details
        .market_rule_ids
        .get(smart_index)
        .or_else(|| details.market_rule_ids.first())
        .and_then(|value| value.trim().parse::<i32>().ok())
    {
        return market_rules
            .get(rule_id, |rule_id| async move {
                let rule = client
                    .market_rule(rule_id)
                    .await
                    .map_err(|error| provider_error("market rule", error))?;
                let increments = rule
                    .price_increments
                    .into_iter()
                    .map(|rule| PriceIncrementRule {
                        lower_edge: rule.low_edge,
                        increment: rule.increment,
                    })
                    .collect::<Vec<_>>();
                Ok((rule.market_rule_id, increments))
            })
            .await;
    }
    let rules = (details.min_tick.is_finite() && details.min_tick > 0.0)
        .then_some(vec![PriceIncrementRule {
            lower_edge: 0.0,
            increment: details.min_tick,
        }])
        .unwrap_or_default();
    validate_price_rules(&rules)?;
    Ok(rules)
}

fn validate_price_rules(rules: &[PriceIncrementRule]) -> Result<(), GatewayError> {
    if rules.iter().any(|rule| {
        !rule.lower_edge.is_finite()
            || rule.lower_edge < 0.0
            || !rule.increment.is_finite()
            || rule.increment <= 0.0
    }) {
        return Err(GatewayError::Contract(
            "IBKR returned malformed price increment rules".to_string(),
        ));
    }
    Ok(())
}

fn validate_price_increment(
    field: &str,
    price: f64,
    rules: &[PriceIncrementRule],
) -> Result<(), GatewayError> {
    if !price.is_finite() || price <= 0.0 {
        return Err(GatewayError::Input(format!("{field} must be positive")));
    }
    let increment = rules
        .iter()
        .filter(|rule| rule.lower_edge <= price)
        .max_by(|left, right| left.lower_edge.total_cmp(&right.lower_edge))
        .map(|rule| rule.increment)
        .ok_or_else(|| {
            GatewayError::Contract("IBKR rules omitted a price increment".to_string())
        })?;
    if ((price / increment).round() * increment - price).abs() > 1e-8 {
        return Err(GatewayError::Input(format!(
            "{field} violates the IBKR tick increment"
        )));
    }
    Ok(())
}

fn validate_order_request(request: &OrderRequest) -> Result<(), GatewayError> {
    if request.provider != "ibkr" {
        return Err(GatewayError::Input("provider must be ibkr".to_string()));
    }
    validate_customer_order_id(&request.customer_order_id)?;
    if request
        .connection_id
        .as_deref()
        .is_some_and(|value| value.trim().is_empty() || value.len() > 128)
    {
        return Err(GatewayError::Input(
            "connectionId must contain 1 to 128 bytes when provided".to_string(),
        ));
    }
    if request
        .market_slippage_bps
        .is_some_and(|value| value > 10_000)
    {
        return Err(GatewayError::Input(
            "marketSlippageBps cannot exceed 10000".to_string(),
        ));
    }
    if request.post_only {
        return Err(GatewayError::Input(
            "IBKR does not support post-only orders".to_string(),
        ));
    }
    if request.reduce_only && request.protection.is_some() {
        return Err(GatewayError::Input(
            "unsupported IBKR protection: a reduce-only exit cannot carry TP/SL".to_string(),
        ));
    }
    if request.reduce_only && request.quantity.is_none() {
        return Err(GatewayError::Input(
            "an IBKR reduce-only exit needs an explicit quantity".to_string(),
        ));
    }
    if !request.size_usd.is_finite() || request.size_usd <= 0.0 {
        return Err(GatewayError::Input("sizeUsd must be positive".to_string()));
    }
    if request
        .quantity
        .is_some_and(|quantity| !quantity.is_finite() || quantity <= 0.0)
    {
        return Err(GatewayError::Input("quantity must be positive".to_string()));
    }
    if request.instrument_kind == InstrumentKind::Option && request.quantity.is_none() {
        return Err(GatewayError::Input(
            "option quantity is required".to_string(),
        ));
    }
    if request.instrument_kind == InstrumentKind::Option
        && request
            .quantity
            .is_some_and(|quantity| quantity.fract() != 0.0)
    {
        return Err(GatewayError::Input(
            "option quantity must be a whole number".to_string(),
        ));
    }
    if !matches!(request.side.as_str(), "buy" | "sell") {
        return Err(GatewayError::Input("side must be buy or sell".to_string()));
    }
    let order_type = request_order_type(request)?;
    validate_order_type_fields(request, order_type)?;
    if let Some(protection) = &request.protection {
        validate_order_protection(request, protection)?;
    }
    Ok(())
}

/// Parse the request's order type.
///
/// # Errors
///
/// Returns an input error listing every supported wire name.
fn request_order_type(request: &OrderRequest) -> Result<OrderType, GatewayError> {
    OrderType::parse(&request.order_type).ok_or_else(|| {
        let names = OrderType::ALL
            .iter()
            .map(|order_type| order_type.wire_name())
            .collect::<Vec<_>>()
            .join(", ");
        GatewayError::Input(format!("orderType must be one of {names}"))
    })
}

/// Require exactly the prices and attributes the order type uses.
///
/// Every price the type does not use is refused rather than ignored, so a
/// caller can never believe IBKR received a trigger it did not.
///
/// # Errors
///
/// Returns an input error naming the first missing, unused or invalid field.
fn validate_order_type_fields(
    request: &OrderRequest,
    order_type: OrderType,
) -> Result<(), GatewayError> {
    let input = |message: String| Err(GatewayError::Input(message));
    let name = order_type.wire_name();
    if request.reduce_only && !order_type.links_as_exit() {
        // Older web builds read "IBKR does not support reduce-only" as an
        // outdated bridge, so this refusal must not use that phrase.
        return input(format!(
            "an IBKR linked exit must be a market, limit, stop or stop_limit order, not {name}; place this exit in IBKR"
        ));
    }
    if order_type.fills_at_market()
        && let Some(cap) = request.market_slippage_bps
    {
        // IBKR bounds none of these by price; a cap here would be ignored.
        return input(format!(
            "marketSlippageBps cannot bound a {name} order, which IBKR fills at market; send it without the {cap} bps cap, or as a limit-priced order"
        ));
    }
    let positive = |value: Option<f64>| value.is_some_and(|value| value.is_finite() && value > 0.0);
    if order_type.needs_limit_price() && !positive(request.limit_price) {
        return input(format!("limitPrice must be positive for a {name} order"));
    }
    if !order_type.needs_limit_price() && request.limit_price.is_some() {
        return input(format!("a {name} order takes no limitPrice"));
    }
    if order_type.needs_stop_price() && !positive(request.stop_price) {
        return input(format!("stopPrice must be positive for a {name} order"));
    }
    if !order_type.needs_stop_price() && request.stop_price.is_some() {
        return input(format!("a {name} order takes no stopPrice"));
    }
    if order_type.is_trailing() {
        if !request
            .trailing_percent
            .is_some_and(|percent| percent.is_finite() && percent > 0.0 && percent < 100.0)
        {
            return input(format!(
                "trailingPercent must be above 0 and below 100 for a {name} order"
            ));
        }
    } else if request.trailing_percent.is_some() {
        return input(format!("a {name} order takes no trailingPercent"));
    }
    if order_type == OrderType::TrailingStopLimit {
        if !positive(request.limit_offset) {
            return input("limitOffset must be positive for a trailing_stop_limit order".into());
        }
    } else if request.limit_offset.is_some() {
        return input(format!("a {name} order takes no limitOffset"));
    }
    if !order_type.accepts_cash_quantity() && request.quantity.is_none() {
        return input(format!(
            "a {name} order needs an explicit quantity; IBKR sizes only market and limit orders by cash"
        ));
    }
    if !matches!(
        request.time_in_force.as_str(),
        "day" | "gtc" | "ioc" | "fok"
    ) {
        return input("timeInForce must be day, gtc, ioc, or fok".into());
    }
    if order_type.is_auction() {
        if request.instrument_kind != InstrumentKind::Stock {
            return input(format!("a {name} order is available for stocks only"));
        }
        if request.time_in_force != "day" {
            return input(format!(
                "a {name} order needs timeInForce day; it lives only until its auction"
            ));
        }
        if request.outside_rth {
            return input(format!(
                "a {name} order executes only in its auction and cannot work outside regular trading hours"
            ));
        }
    }
    if request.algo.is_some() {
        if !matches!(order_type, OrderType::Market | OrderType::Limit) {
            return input("the Adaptive algo takes only market and limit orders".into());
        }
        if request.time_in_force != "day" {
            return input("the Adaptive algo needs timeInForce day; IBKR algos do not support GTC, IOC or FOK".into());
        }
    }
    Ok(())
}

/// Reject any attached protection this bridge cannot place as an IBKR bracket.
///
/// Only market and limit parents with an explicit whole quantity are
/// supported, because each child must close exactly the parent quantity. IOC
/// parents are refused: a partial IOC fill would leave full-size children.
fn validate_order_protection(
    request: &OrderRequest,
    protection: &OrderProtection,
) -> Result<(), GatewayError> {
    let unsupported = |detail: &str| {
        Err(GatewayError::Input(format!(
            "unsupported IBKR protection: {detail}"
        )))
    };
    if protection.take_profit.is_none() && protection.stop_loss.is_none() {
        return unsupported("protection needs a take profit or a stop loss");
    }
    if !matches!(request.order_type.as_str(), "market" | "limit") {
        return unsupported("TP/SL attaches only to market or limit orders");
    }
    if request.time_in_force == "ioc" {
        return unsupported(
            "IOC orders cannot carry TP/SL because a partial fill would leave full-size children",
        );
    }
    match request.quantity {
        Some(quantity) if quantity.fract() == 0.0 && quantity >= 1.0 => {}
        _ => {
            return unsupported(
                "TP/SL requires an explicit whole-share or whole-contract quantity",
            );
        }
    }
    let mut references = vec![request.customer_order_id.as_str()];
    for leg in [&protection.take_profit, &protection.stop_loss]
        .into_iter()
        .flatten()
    {
        if !leg.price.is_finite() || leg.price <= 0.0 {
            return unsupported("TP/SL prices must be positive");
        }
        validate_customer_order_id(&leg.customer_order_id)?;
        if references.contains(&leg.customer_order_id.as_str()) {
            return unsupported("every bracket order needs its own customerOrderId");
        }
        references.push(&leg.customer_order_id);
    }
    validate_protection_prices(
        &request.side,
        request.limit_price,
        protection.take_profit.as_ref().map(|leg| leg.price),
        protection.stop_loss.as_ref().map(|leg| leg.price),
    )
}

/// Require the take profit above and the stop loss below a long entry, or the
/// reverse for a short, so neither child can execute against the entry.
fn validate_protection_prices(
    side: &str,
    limit_price: Option<f64>,
    take_profit: Option<f64>,
    stop_loss: Option<f64>,
) -> Result<(), GatewayError> {
    let long = side == "buy";
    let invalid = |detail: &str| {
        Err(GatewayError::Input(format!(
            "unsupported IBKR protection: {detail}"
        )))
    };
    if let (Some(take_profit), Some(stop_loss)) = (take_profit, stop_loss)
        && (if long {
            take_profit <= stop_loss
        } else {
            take_profit >= stop_loss
        })
    {
        return invalid(if long {
            "take profit must be above stop loss for a buy"
        } else {
            "take profit must be below stop loss for a sell"
        });
    }
    if let Some(limit) = limit_price {
        if take_profit.is_some_and(|price| if long { price <= limit } else { price >= limit }) {
            return invalid("take profit must be beyond the limit price");
        }
        if stop_loss.is_some_and(|price| if long { price >= limit } else { price <= limit }) {
            return invalid("stop loss must be behind the limit price");
        }
    }
    Ok(())
}

/// Move each requested child price onto the contract's price increment.
///
/// Both children move toward the entry: a long's take profit rounds down and
/// its stop loss rounds up; a short's the reverse. Rounding therefore never
/// widens the requested risk. The aligned prices are validated again.
fn align_protection(
    request: &OrderRequest,
    protection: &OrderProtection,
    rules: &[PriceIncrementRule],
) -> Result<Vec<AlignedProtectionLeg>, GatewayError> {
    let long = request.side == "buy";
    let mut aligned = Vec::new();
    for (kind, leg) in [
        (ProtectionLegKind::TakeProfit, &protection.take_profit),
        (ProtectionLegKind::StopLoss, &protection.stop_loss),
    ] {
        let Some(ProtectionLegRequest {
            price,
            customer_order_id,
        }) = leg
        else {
            continue;
        };
        let round_up = match kind {
            ProtectionLegKind::TakeProfit => !long,
            ProtectionLegKind::StopLoss => long,
        };
        let field = match kind {
            ProtectionLegKind::TakeProfit => "takeProfit",
            ProtectionLegKind::StopLoss => "stopLoss",
        };
        let price = align_price(*price, rules, round_up)?;
        validate_price_increment(field, price, rules)?;
        aligned.push(AlignedProtectionLeg {
            kind,
            price,
            customer_order_id: customer_order_id.clone(),
        });
    }
    let aligned_price = |kind| {
        aligned
            .iter()
            .find(|leg: &&AlignedProtectionLeg| leg.kind == kind)
            .map(|leg| leg.price)
    };
    validate_protection_prices(
        &request.side,
        request.limit_price,
        aligned_price(ProtectionLegKind::TakeProfit),
        aligned_price(ProtectionLegKind::StopLoss),
    )?;
    Ok(aligned)
}

/// Round a positive price onto the increment that applies at that price.
fn align_price(
    price: f64,
    rules: &[PriceIncrementRule],
    round_up: bool,
) -> Result<f64, GatewayError> {
    let increment = rules
        .iter()
        .filter(|rule| rule.lower_edge <= price)
        .max_by(|left, right| left.lower_edge.total_cmp(&right.lower_edge))
        .map(|rule| rule.increment)
        .ok_or_else(|| {
            GatewayError::Contract("IBKR rules omitted a price increment".to_string())
        })?;
    let steps = price / increment;
    let nearest = steps.round();
    let steps = if (steps - nearest).abs() <= 1e-9 {
        nearest
    } else if round_up {
        steps.ceil()
    } else {
        steps.floor()
    };
    // Strip binary noise so the price matches the increment exactly on the wire.
    let aligned = (steps * increment * 1e8).round() / 1e8;
    if !aligned.is_finite() || aligned <= 0.0 {
        return Err(GatewayError::Input(
            "unsupported IBKR protection: TP/SL price rounds to zero".to_string(),
        ));
    }
    Ok(aligned)
}

/// Require the exact `sunk-<lowercase hyphenated uuid>` order-reference shape.
fn validate_customer_order_id(value: &str) -> Result<(), GatewayError> {
    let valid = value
        .strip_prefix(CUSTOMER_ORDER_ID_PREFIX)
        .and_then(|suffix| {
            Uuid::parse_str(suffix)
                .ok()
                .map(|uuid| uuid.hyphenated().to_string() == suffix)
        })
        .unwrap_or(false);
    if !valid {
        return Err(GatewayError::Input(
            "customerOrderId must be sunk- followed by a lowercase hyphenated UUID".to_string(),
        ));
    }
    Ok(())
}

fn validate_reconcile_order_request(request: &ReconcileOrderRequest) -> Result<(), GatewayError> {
    if request.version != PROTOCOL_VERSION {
        return Err(GatewayError::Input(format!(
            "reconciliation protocol version must be {PROTOCOL_VERSION}"
        )));
    }
    if request.provider != "ibkr" {
        return Err(GatewayError::Input("provider must be ibkr".to_string()));
    }
    if request
        .connection_id
        .as_deref()
        .is_some_and(|value| value.trim().is_empty() || value.len() > 128)
    {
        return Err(GatewayError::Input(
            "connectionId must contain 1 to 128 bytes when provided".to_string(),
        ));
    }
    let account_ref = request.account_ref.trim();
    if account_ref.is_empty() || account_ref.len() > 128 {
        return Err(GatewayError::Input(
            "accountRef is required for reconciliation".to_string(),
        ));
    }
    validate_customer_order_id(&request.customer_order_id)
}

/// Provider evidence that an order reference reached IBKR.
#[derive(Debug, PartialEq)]
struct FoundOrderReference {
    state: ReconcileOrderState,
    status: &'static str,
    order_id: Option<i32>,
}

/// Whether a provider account field is compatible with the searched account.
///
/// IBKR may leave the account empty on some completed-order payloads; the
/// unique order reference remains the identity in that case.
fn provider_account_matches(provider_account: &str, account_ref: &str) -> bool {
    provider_account.is_empty() || provider_account == account_ref
}

/// Normalize a provider order snapshot into a stable reconciliation status.
fn reconciled_order_status(order: &OrderData) -> &'static str {
    match &order.order_state.status {
        OrderStatusKind::Filled => "filled",
        OrderStatusKind::Submitted
        | OrderStatusKind::PreSubmitted
        | OrderStatusKind::PendingCancel => "resting",
        // IBKR holds the order, but a status this crate does not model says
        // nothing about whether it rests or ended.
        OrderStatusKind::PendingSubmit
        | OrderStatusKind::ApiPending
        | OrderStatusKind::Unknown(_) => "accepted",
        OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled | OrderStatusKind::Inactive
            if order.order.filled_quantity > 0.0 =>
        {
            "accepted"
        }
        OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled | OrderStatusKind::Inactive => {
            "rejected"
        }
    }
}

/// Whether a provider order carries this exact reference for this account.
fn order_matches_reference(order: &OrderData, account_ref: &str, customer_order_id: &str) -> bool {
    order.order.order_ref == customer_order_id
        && provider_account_matches(&order.order.account, account_ref)
}

/// Find an exact order-reference match in one open or completed order snapshot.
fn match_order_reference(
    orders: &[OrderData],
    account_ref: &str,
    customer_order_id: &str,
    state: ReconcileOrderState,
) -> Option<FoundOrderReference> {
    orders
        .iter()
        .find(|order| order_matches_reference(order, account_ref, customer_order_id))
        .map(|order| FoundOrderReference {
            state,
            status: reconciled_order_status(order),
            order_id: Some(order.order_id).filter(|order_id| *order_id > 0),
        })
}

/// Find an exact order-reference match in one execution snapshot.
fn match_execution_reference(
    executions: &[ExecutionData],
    account_ref: &str,
    customer_order_id: &str,
) -> Option<FoundOrderReference> {
    executions
        .iter()
        .find(|execution| {
            execution.execution.order_reference == customer_order_id
                && provider_account_matches(&execution.execution.account_number, account_ref)
        })
        .map(|execution| FoundOrderReference {
            state: ReconcileOrderState::Executed,
            status: "accepted",
            order_id: Some(execution.execution.order_id).filter(|order_id| *order_id > 0),
        })
}

/// Search open, completed, and executed provider state for one order reference.
async fn find_order_reference(
    client: &Arc<Client>,
    account_ref: &str,
    customer_order_id: &str,
) -> Result<Option<FoundOrderReference>, GatewayError> {
    let open = collect_order_snapshot(client, OrderSnapshot::AllOpen).await?;
    if let Some(found) = match_order_reference(
        &open,
        account_ref,
        customer_order_id,
        ReconcileOrderState::Open,
    ) {
        return Ok(Some(found));
    }
    let completed = collect_order_snapshot(client, OrderSnapshot::Completed).await?;
    if let Some(found) = match_order_reference(
        &completed,
        account_ref,
        customer_order_id,
        ReconcileOrderState::Completed,
    ) {
        return Ok(Some(found));
    }
    let executions = collect_executions(client, account_ref).await?;
    Ok(match_execution_reference(
        &executions,
        account_ref,
        customer_order_id,
    ))
}

#[derive(Clone, Copy)]
enum OrderSnapshot {
    /// Current open orders from every API client and TWS itself.
    AllOpen,
    /// Today's completed orders, including those not placed through the API.
    Completed,
}

async fn collect_order_snapshot(
    client: &Arc<Client>,
    snapshot: OrderSnapshot,
) -> Result<Vec<OrderData>, GatewayError> {
    let label = match snapshot {
        OrderSnapshot::AllOpen => "all open orders",
        OrderSnapshot::Completed => "completed orders",
    };
    let subscription = match snapshot {
        OrderSnapshot::AllOpen => client.all_open_orders().await,
        OrderSnapshot::Completed => client.completed_orders(false).await,
    }
    .map_err(|error| provider_error(label, error))?;
    let mut updates = subscription.filter_data();
    tokio::time::timeout(READ_TIMEOUT, async {
        let mut orders = Vec::new();
        while let Some(update) = updates.next().await {
            match update.map_err(|error| provider_error(label, error))? {
                // A what-if check ibapi copies to every open-orders reader
                // was never placed.
                Orders::OrderData(order) if !order.order.what_if => orders.push(order),
                Orders::OrderData(_) | Orders::OrderStatus(_) => {}
            }
        }
        Ok::<_, GatewayError>(orders)
    })
    .await
    .map_err(|_| GatewayError::Unavailable(format!("IBKR {label} snapshot timed out")))?
}

async fn collect_executions(
    client: &Arc<Client>,
    account_ref: &str,
) -> Result<Vec<ExecutionData>, GatewayError> {
    let subscription = client
        .executions(ExecutionFilter {
            account_code: account_ref.to_string(),
            ..ExecutionFilter::default()
        })
        .await
        .map_err(|error| provider_error("executions", error))?;
    let mut updates = subscription.filter_data();
    tokio::time::timeout(READ_TIMEOUT, async {
        let mut executions = Vec::new();
        while let Some(update) = updates.next().await {
            if let Executions::ExecutionData(execution) =
                update.map_err(|error| provider_error("executions", error))?
            {
                executions.push(execution);
            }
        }
        Ok::<_, GatewayError>(executions)
    })
    .await
    .map_err(|_| GatewayError::Unavailable("IBKR executions snapshot timed out".to_string()))?
}

async fn collect_account_positions(
    client: &Arc<Client>,
    account_ref: &str,
) -> Result<Vec<AccountPosition>, GatewayError> {
    let subscription = client
        .positions()
        .await
        .map_err(|error| provider_error("positions", error))?;
    let mut updates = subscription.clone().filter_data();
    let result = tokio::time::timeout(READ_TIMEOUT, async {
        let mut positions = Vec::new();
        while let Some(update) = updates.next().await {
            match update.map_err(|error| provider_error("positions", error))? {
                PositionUpdate::Position(position) => {
                    if position.account == account_ref && position.position != 0.0 {
                        positions.push(normalize_account_position(position)?);
                    }
                }
                PositionUpdate::PositionEnd => break,
            }
        }
        positions.sort_by(|left, right| {
            left.symbol
                .cmp(&right.symbol)
                .then(left.contract_id.cmp(&right.contract_id))
        });
        Ok::<_, GatewayError>(positions)
    })
    .await
    .map_err(|_| GatewayError::Unavailable("IBKR positions snapshot timed out".to_string()))?;
    subscription.cancel().await;
    result
}

fn normalize_account_position(
    position: ibapi::accounts::Position,
) -> Result<AccountPosition, GatewayError> {
    if position.contract.contract_id <= 0 {
        return Err(GatewayError::Contract(
            "IBKR position omitted its contract id".to_string(),
        ));
    }
    if !position.position.is_finite() || !position.average_cost.is_finite() {
        return Err(GatewayError::Contract(
            "IBKR position contained a non-finite value".to_string(),
        ));
    }
    let symbol = position.contract.symbol.to_string();
    if symbol.trim().is_empty() {
        return Err(GatewayError::Contract(
            "IBKR position omitted its symbol".to_string(),
        ));
    }
    let multiplier = contract_multiplier(&position.contract)?;
    Ok(AccountPosition {
        account_ref: position.account,
        contract_id: position.contract.contract_id,
        symbol,
        local_symbol: position.contract.local_symbol,
        instrument_kind: account_instrument_kind(&position.contract.security_type),
        size: position.position,
        average_price: position.average_cost / multiplier,
        multiplier,
    })
}

async fn collect_account_orders(
    client: &Arc<Client>,
    account_ref: &str,
) -> Result<Vec<AccountOpenOrder>, GatewayError> {
    let subscription = client
        .open_orders()
        .await
        .map_err(|error| provider_error("open orders", error))?;
    let mut updates = subscription.filter_data();
    tokio::time::timeout(READ_TIMEOUT, async {
        let mut orders = Vec::new();
        while let Some(update) = updates.next().await {
            match update.map_err(|error| provider_error("open orders", error))? {
                // A what-if check was never placed, whatever its status says.
                Orders::OrderData(order)
                    if order.order.account == account_ref && !order.order.what_if =>
                {
                    // A snapshot can repeat an order; its latest report wins.
                    orders.retain(|listed: &AccountOpenOrder| listed.order_id != order.order_id);
                    if may_be_working(&order.order_state.status) {
                        orders.push(normalize_account_order(order)?);
                    }
                }
                Orders::OrderData(_) | Orders::OrderStatus(_) => {}
            }
        }
        orders.sort_by_key(|order| order.order_id);
        Ok::<_, GatewayError>(orders)
    })
    .await
    .map_err(|_| GatewayError::Unavailable("IBKR open-orders snapshot timed out".to_string()))?
}

fn normalize_account_order(order: OrderData) -> Result<AccountOpenOrder, GatewayError> {
    if order.order_id <= 0 || order.contract.contract_id <= 0 {
        return Err(GatewayError::Contract(
            "IBKR open order omitted its native identity".to_string(),
        ));
    }
    if !order.order.total_quantity.is_finite() || order.order.total_quantity <= 0.0 {
        return Err(GatewayError::Contract(
            "IBKR open order contained an invalid quantity".to_string(),
        ));
    }
    let symbol = order.contract.symbol.to_string();
    if symbol.trim().is_empty() {
        return Err(GatewayError::Contract(
            "IBKR open order omitted its symbol".to_string(),
        ));
    }
    let tws_type = reported_order_type(&order.order);
    let algo = reported_algo(&order.order);
    // An order with an algo the bridge does not place cannot be re-placed
    // as reported, so it is reported like an unknown type.
    let order_type = tws_type.filter(|_| algo.is_ok());
    // A trailing stop's `auxPrice` is its trailing amount, not a price; its
    // current stop is the trail stop price IBKR maintains.
    let trigger_price = if tws_type.is_some_and(OrderType::is_trailing) {
        positive_finite(order.order.trail_stop_price)
    } else {
        positive_finite(order.order.aux_price)
    };
    Ok(AccountOpenOrder {
        account_ref: order.order.account,
        order_id: order.order_id,
        contract_id: order.contract.contract_id,
        symbol,
        instrument_kind: account_instrument_kind(&order.contract.security_type),
        side: match order.order.action {
            Action::Buy | Action::SellLong => "buy".to_string(),
            Action::Sell | Action::SellShort => "sell".to_string(),
        },
        quantity: order.order.total_quantity,
        price: positive_finite(order.order.limit_price),
        trigger_price,
        status: order.order_state.status.as_str().to_string(),
        order_type,
        time_in_force: reported_time_in_force(&order.order.tif).map(str::to_string),
        outside_rth: order.order.outside_rth,
        algo: algo.unwrap_or(None),
        // Only groups with block bound what their orders close together; a
        // blank or over-long name is omitted, and the order shows as unlinked.
        oca_group: Some(order.order.oca_group).filter(|group| {
            !group.trim().is_empty()
                && group.len() <= MAX_OCA_GROUP_LENGTH
                && matches!(
                    order.order.oca_type,
                    OcaType::CancelWithBlock | OcaType::ReduceWithBlock
                )
        }),
        parent_id: Some(order.order.parent_id).filter(|parent| *parent > 0),
        filled_quantity: positive_finite(Some(order.order.filled_quantity)),
    })
}

/// The bridge order type a working TWS order is, the inverse of
/// [`build_order`]: `MKT` and `LMT` with time in force `OPG` are the opening
/// auction's types. Any other TWS type (`REL`, pegged, ...) is none.
fn reported_order_type(order: &Order) -> Option<OrderType> {
    let on_open = order.tif == TimeInForce::OnOpen;
    let order_type = match order.order_type.trim().to_ascii_uppercase().as_str() {
        "MKT" if on_open => OrderType::MarketOnOpen,
        "MKT" => OrderType::Market,
        "LMT" if on_open => OrderType::LimitOnOpen,
        "LMT" => OrderType::Limit,
        "STP" => OrderType::StopMarket,
        "STP LMT" => OrderType::StopLimit,
        "TRAIL" => OrderType::TrailingStop,
        "TRAIL LIMIT" => OrderType::TrailingStopLimit,
        "MIT" => OrderType::MarketIfTouched,
        "LIT" => OrderType::LimitIfTouched,
        "MOC" => OrderType::MarketOnClose,
        "LOC" => OrderType::LimitOnClose,
        _ => return None,
    };
    Some(order_type)
}

/// The request time in force that re-places a working order, the inverse of
/// [`build_order`]: on-open auction orders are requested as `day`. `GTD`,
/// `DTC`, `GTX`, auction-only and unrecognized time in force are none.
fn reported_time_in_force(tif: &TimeInForce) -> Option<&'static str> {
    match tif {
        TimeInForce::Day | TimeInForce::OnOpen => Some("day"),
        TimeInForce::GoodTillCanceled => Some("gtc"),
        TimeInForce::ImmediateOrCancel => Some("ioc"),
        TimeInForce::FillOrKill => Some("fok"),
        TimeInForce::GoodTillDate
        | TimeInForce::DayTillCanceled
        | TimeInForce::GoodTillCrossing
        | TimeInForce::Auction
        | TimeInForce::Unknown(_) => None,
    }
}

/// The algo routing of a working order, the inverse of [`build_order`].
///
/// # Returns
///
/// None without an algo, Adaptive with its `adaptivePriority` (IBKR's
/// `Normal` when the parameter is absent), and an error for any other algo
/// or priority, which the bridge cannot re-place.
fn reported_algo(order: &Order) -> Result<Option<OrderAlgo>, ()> {
    let strategy = order.algo_strategy.trim();
    if strategy.is_empty() {
        return Ok(None);
    }
    if !strategy.eq_ignore_ascii_case("Adaptive") {
        return Err(());
    }
    let priority = order
        .algo_params
        .iter()
        .find(|param| param.tag == "adaptivePriority")
        .map(|param| param.value.trim());
    let priority = match priority {
        None => AdaptivePriority::Normal,
        Some(value) if value.eq_ignore_ascii_case("Urgent") => AdaptivePriority::Urgent,
        Some(value) if value.eq_ignore_ascii_case("Normal") => AdaptivePriority::Normal,
        Some(value) if value.eq_ignore_ascii_case("Patient") => AdaptivePriority::Patient,
        Some(_) => return Err(()),
    };
    Ok(Some(OrderAlgo {
        strategy: AlgoStrategy::Adaptive,
        priority,
    }))
}

fn account_instrument_kind(security_type: &SecurityType) -> Option<InstrumentKind> {
    match security_type {
        SecurityType::Stock => Some(InstrumentKind::Stock),
        SecurityType::Option => Some(InstrumentKind::Option),
        _ => None,
    }
}

fn contract_multiplier(contract: &Contract) -> Result<f64, GatewayError> {
    if contract.multiplier.trim().is_empty() {
        return Ok(1.0);
    }
    let multiplier = contract.multiplier.parse::<f64>().map_err(|error| {
        GatewayError::Contract(format!("invalid IBKR contract multiplier: {error}"))
    })?;
    if !multiplier.is_finite() || multiplier <= 0.0 {
        return Err(GatewayError::Contract(
            "IBKR contract multiplier must be positive".to_string(),
        ));
    }
    Ok(multiplier)
}

fn positive_finite(value: Option<f64>) -> Option<f64> {
    value.filter(|number| number.is_finite() && *number > 0.0)
}

fn validate_cancel_order_request(request: &CancelOrderRequest) -> Result<(), GatewayError> {
    if request.version != PROTOCOL_VERSION {
        return Err(GatewayError::Input(format!(
            "cancellation protocol version must be {PROTOCOL_VERSION}"
        )));
    }
    if request.provider != "ibkr" {
        return Err(GatewayError::Input("provider must be ibkr".to_string()));
    }
    if request.order_id <= 0 {
        return Err(GatewayError::Input("orderId must be positive".to_string()));
    }
    if request
        .connection_id
        .as_deref()
        .is_some_and(|value| value.trim().is_empty() || value.len() > 128)
    {
        return Err(GatewayError::Input(
            "connectionId must contain 1 to 128 bytes when provided".to_string(),
        ));
    }
    Ok(())
}

fn cancel_response(
    account_ref: &str,
    order_id: i32,
    ok: bool,
    status: OrderOutcomeStatus,
    message: &str,
) -> OrderResponse {
    OrderResponse {
        version: PROTOCOL_VERSION,
        provider: "ibkr",
        ok,
        status,
        message: message.to_string(),
        account_ref: Some(account_ref.to_string()),
        order_id: Some(order_id.to_string()),
        customer_order_id: None,
        protection: None,
        exit: None,
    }
}

/// IBKR's answer to one cancellation request.
#[derive(Clone, Debug, PartialEq)]
enum CancelOutcome {
    /// IBKR confirmed the cancellation.
    Cancelled,
    /// The order filled before it could be cancelled.
    Filled,
    /// The order is not working, or IBKR refused the cancellation; the text says which.
    Rejected(String),
    /// The outcome is unknown; the text says why.
    Unknown(String),
}

/// Send one cancellation; IBKR's answer arrives on the returned stream.
///
/// # Errors
///
/// Returns the unknown outcome when the request could not be handed over.
async fn send_cancel(
    client: &Client,
    order_id: i32,
    deadline: tokio::time::Instant,
) -> Result<Subscription<CancelOrder>, CancelOutcome> {
    let send_deadline = deadline.min(tokio::time::Instant::now() + ORDER_SUBMISSION_TIMEOUT);
    match tokio::time::timeout_at(send_deadline, client.cancel_order(order_id, "")).await {
        Ok(Ok(events)) => Ok(events),
        Ok(Err(error)) => Err(CancelOutcome::Unknown(format!(
            "the cancellation transport failed: {error}"
        ))),
        Err(_) => Err(CancelOutcome::Unknown(
            "the cancellation send timed out".to_string(),
        )),
    }
}

/// Wait on a sent cancellation's stream for IBKR's definitive answer.
///
/// IBKR answers a cancellation with `202` ("Order Canceled") and usually an
/// order status. `ibapi` delivers the `202` as a notice that leaves the
/// stream open, so after one the stream only gets [`CANCEL_STATUS_GRACE`]
/// for a status that could still say otherwise (filled, inactive); without
/// one the `202` is the answer. Callers that verify by snapshot keep the
/// rest of their deadline.
async fn confirm_cancel<S>(mut events: S, deadline: tokio::time::Instant) -> CancelOutcome
where
    S: Stream<Item = Result<SubscriptionItem<CancelOrder>, ibapi::Error>> + Unpin,
{
    let mut stream_deadline = deadline;
    let mut cancelled_notice = false;
    loop {
        let event = match tokio::time::timeout_at(stream_deadline, events.next()).await {
            Ok(Some(event)) => event,
            Ok(None) | Err(_) if cancelled_notice => return CancelOutcome::Cancelled,
            Ok(None) => {
                return CancelOutcome::Unknown(
                    "the cancellation stream ended without a definitive state".to_string(),
                );
            }
            Err(_) => {
                return CancelOutcome::Unknown(
                    "the cancellation acknowledgement timed out".to_string(),
                );
            }
        };
        match event {
            Ok(SubscriptionItem::Data(CancelOrder::OrderStatus(status))) => match status.status {
                OrderStatusKind::Cancelled | OrderStatusKind::ApiCancelled => {
                    return CancelOutcome::Cancelled;
                }
                OrderStatusKind::Filled => return CancelOutcome::Filled,
                OrderStatusKind::Inactive => {
                    return CancelOutcome::Rejected(
                        "IBKR reports the order is inactive".to_string(),
                    );
                }
                _ => {}
            },
            Ok(SubscriptionItem::Notice(notice)) => match notice.category() {
                NoticeCategory::OrderRejection => {
                    return CancelOutcome::Rejected(format!(
                        "IBKR rejected the cancellation: {}",
                        notice.message
                    ));
                }
                NoticeCategory::Cancellation => {
                    cancelled_notice = true;
                    stream_deadline =
                        stream_deadline.min(tokio::time::Instant::now() + CANCEL_STATUS_GRACE);
                }
                _ => {}
            },
            Err(error) => {
                return CancelOutcome::Unknown(format!(
                    "the cancellation event stream failed: {error}"
                ));
            }
        }
    }
}

/// Send one cancellation and wait for IBKR's definitive answer.
///
/// The cancellation is never retried after it is sent.
///
/// # Arguments
///
/// * `client` - Connected TWS client that placed the order.
/// * `order_id` - Order id in this client's id space.
/// * `deadline` - When to stop waiting for the acknowledgement.
///
/// # Returns
///
/// The cancellation outcome.
async fn cancel_and_confirm(
    client: &Client,
    order_id: i32,
    deadline: tokio::time::Instant,
) -> CancelOutcome {
    match send_cancel(client, order_id, deadline).await {
        Ok(events) => confirm_cancel(events, deadline).await,
        Err(outcome) => outcome,
    }
}

/// Map a cancellation outcome to the order-response contract.
fn cancel_outcome_response(account: &str, order_id: i32, outcome: CancelOutcome) -> OrderResponse {
    match outcome {
        CancelOutcome::Cancelled => cancel_response(
            account,
            order_id,
            true,
            OrderOutcomeStatus::Cancelled,
            "IBKR confirmed the order cancellation",
        ),
        CancelOutcome::Filled => cancel_response(
            account,
            order_id,
            false,
            OrderOutcomeStatus::Filled,
            "IBKR reports the order filled before cancellation",
        ),
        CancelOutcome::Rejected(message) => cancel_response(
            account,
            order_id,
            false,
            OrderOutcomeStatus::Rejected,
            &message,
        ),
        CancelOutcome::Unknown(detail) => {
            cancel_indeterminate_response(account.to_string(), order_id, &detail)
        }
    }
}

/// Read the account's signed position in one contract, zero when flat.
///
/// # Errors
///
/// Returns a provider or availability error when IBKR does not complete the
/// positions snapshot.
async fn read_position(
    client: &Arc<Client>,
    account: &str,
    contract_id: i32,
) -> Result<f64, GatewayError> {
    let subscription = client
        .positions()
        .await
        .map_err(|error| provider_error("positions", error))?;
    let mut updates = subscription.clone().filter_data();
    let read = tokio::time::timeout(READ_TIMEOUT, async {
        let mut size = 0.0;
        while let Some(update) = updates.next().await {
            match update.map_err(|error| provider_error("positions", error))? {
                PositionUpdate::Position(position)
                    if position.account == account
                        && position.contract.contract_id == contract_id =>
                {
                    if !position.position.is_finite() {
                        return Err(GatewayError::Contract(
                            "IBKR position contained a non-finite value".to_string(),
                        ));
                    }
                    size = position.position;
                }
                PositionUpdate::Position(_) => {}
                PositionUpdate::PositionEnd => break,
            }
        }
        Ok::<_, GatewayError>(size)
    })
    .await;
    // Cancel the subscription on every path, a timeout included.
    subscription.cancel().await;
    read.map_err(|_| GatewayError::Unavailable("IBKR positions snapshot timed out".to_string()))?
}

/// Unused OCA group name for exits that are re-placed without a new order.
fn fresh_oca_group() -> String {
    format!(
        "oca-{CUSTOMER_ORDER_ID_PREFIX}{}",
        Uuid::new_v4().hyphenated()
    )
}

fn cancel_indeterminate_response(
    account_ref: String,
    order_id: i32,
    detail: &str,
) -> OrderResponse {
    cancel_response(
        &account_ref,
        order_id,
        false,
        OrderOutcomeStatus::Indeterminate,
        &format!(
            "IBKR cancellation outcome is unknown because {detail}. Reconcile open orders before retrying"
        ),
    )
}

/// Build the TWS order for a validated request.
///
/// The request's [`OrderType`] picks the TWS order type and the prices it
/// carries: `lmtPrice` for limit-priced types, `auxPrice` for triggers,
/// `trailingPercent` and `lmtPriceOffset` for trailing types. On-open
/// auction orders use time in force `OPG`. An Adaptive algo request becomes
/// `algoStrategy = "Adaptive"` with its `adaptivePriority`.
fn build_order(request: &OrderRequest, account: &str, order_ref: &str) -> Order {
    // Validation already refused an unknown type; fall back to the
    // least-powerful reading rather than panic if it ever slips through.
    let order_type = OrderType::parse(&request.order_type).unwrap_or(OrderType::Limit);
    let (total_quantity, cash_qty) = match request.quantity {
        Some(quantity) => (quantity, None),
        None => (0.0, Some(request.size_usd)),
    };
    let (algo_strategy, algo_params) = match request.algo {
        Some(OrderAlgo {
            strategy: AlgoStrategy::Adaptive,
            priority,
        }) => (
            "Adaptive".to_string(),
            vec![TagValue {
                tag: "adaptivePriority".to_string(),
                value: priority.tws_value().to_string(),
            }],
        ),
        None => (String::new(), Vec::new()),
    };
    Order {
        action: if request.side == "buy" {
            Action::Buy
        } else {
            Action::Sell
        },
        total_quantity,
        cash_qty,
        order_type: order_type.tws_order_type().to_string(),
        limit_price: request.limit_price,
        aux_price: request.stop_price,
        trailing_percent: request.trailing_percent,
        limit_price_offset: request.limit_offset,
        tif: if order_type.is_on_open() {
            TimeInForce::OnOpen
        } else {
            match request.time_in_force.as_str() {
                "day" => TimeInForce::Day,
                "ioc" => TimeInForce::ImmediateOrCancel,
                "fok" => TimeInForce::FillOrKill,
                _ => TimeInForce::GoodTillCanceled,
            }
        },
        outside_rth: request.outside_rth,
        algo_strategy,
        algo_params,
        account: account.to_string(),
        order_ref: order_ref.to_string(),
        transmit: true,
        override_percentage_constraints: false,
        advanced_error_override: String::new(),
        ..Default::default()
    }
}

/// Build the order [`build_order`] sends, flagged as an IBKR what-if check.
fn build_what_if_order(request: &OrderRequest, account: &str) -> Order {
    Order {
        what_if: true,
        ..build_order(request, account, &request.customer_order_id)
    }
}

/// One order of an IBKR bracket, in submission order.
#[derive(Clone, Debug)]
struct BracketOrder {
    order_id: i32,
    order: Order,
}

/// A bracket child tracked alongside its submitted order.
#[derive(Clone, Debug, PartialEq)]
struct BracketChild {
    kind: ProtectionLegKind,
    order_id: i32,
    customer_order_id: String,
    price: f64,
}

/// Parent and children of one IBKR bracket, ready to submit.
#[derive(Clone, Debug)]
struct BracketPlan {
    parent_customer_order_id: String,
    orders: Vec<BracketOrder>,
    children: Vec<BracketChild>,
}

/// Build the TWS bracket: the parent, then a take-profit `LMT` and a
/// stop-loss `STP` child.
///
/// Follows the TWS API bracket-order sample: children use the parent's order
/// id plus one and two, carry `parentId`, and take the opposite action for the
/// parent's exact quantity. Every order but the last is sent with
/// `transmit = false`; the last child's `transmit = true` makes TWS transmit
/// the whole bracket together, so the parent can never work alone.
///
/// The children also share one OCA group of type 2 (reduce with block): a fill
/// of one child cancels the other, and a partial fill reduces the other by the
/// filled quantity, so the pair never closes more than the parent opened.
/// Children are GTC so the protection outlives the trading day, and inherit
/// the parent's `outsideRth`, so a parent filled in extended hours is
/// protected in extended hours.
fn build_bracket(
    request: &OrderRequest,
    account: &str,
    parent_order_id: i32,
    legs: &[AlignedProtectionLeg],
) -> BracketPlan {
    let mut parent = build_order(request, account, &request.customer_order_id);
    parent.transmit = false;
    let oca_group = format!("oca-{}", request.customer_order_id);
    let mut orders = vec![BracketOrder {
        order_id: parent_order_id,
        order: parent.clone(),
    }];
    let mut children = Vec::new();
    for (index, leg) in legs.iter().enumerate() {
        let order_id = parent_order_id + 1 + index as i32;
        let (order_type, limit_price, aux_price) = match leg.kind {
            ProtectionLegKind::TakeProfit => ("LMT", Some(leg.price), None),
            ProtectionLegKind::StopLoss => ("STP", None, Some(leg.price)),
        };
        orders.push(BracketOrder {
            order_id,
            order: Order {
                action: parent.action.reverse(),
                total_quantity: parent.total_quantity,
                order_type: order_type.to_string(),
                limit_price,
                aux_price,
                tif: TimeInForce::GoodTillCanceled,
                // A parent that fills in extended hours needs children that
                // can fill (take profit) and trigger (stop loss) there too,
                // or the position is unprotected until the session opens.
                // IBKR's default trigger method suits a plain stop; where it
                // cannot honour the flag it answers 2109, a follow-up code.
                outside_rth: parent.outside_rth,
                account: account.to_string(),
                order_ref: leg.customer_order_id.clone(),
                parent_id: parent_order_id,
                oca_group: oca_group.clone(),
                oca_type: OcaType::ReduceWithBlock,
                transmit: index + 1 == legs.len(),
                override_percentage_constraints: false,
                advanced_error_override: String::new(),
                ..Default::default()
            },
        });
        children.push(BracketChild {
            kind: leg.kind,
            order_id,
            customer_order_id: leg.customer_order_id.clone(),
            price: leg.price,
        });
    }
    BracketPlan {
        parent_customer_order_id: request.customer_order_id.clone(),
        orders,
        children,
    }
}

/// Send every bracket order in plan order, keeping each order's event stream.
///
/// All sends share one submission deadline, so a bracket spends no longer
/// before its acknowledgement phase than a single order does.
///
/// # Errors
///
/// Returns the failure detail when a submission call fails or times out. Any
/// earlier order was already handed to TWS, so the caller must treat the
/// bracket as indeterminate.
async fn place_bracket_orders(
    client: &Client,
    contract: &Contract,
    plan: &BracketPlan,
) -> Result<Vec<Subscription<PlaceOrder>>, String> {
    let mut subscriptions = Vec::with_capacity(plan.orders.len());
    let deadline = tokio::time::Instant::now() + ORDER_SUBMISSION_TIMEOUT;
    for BracketOrder { order_id, order } in &plan.orders {
        match tokio::time::timeout_at(deadline, client.place_order(*order_id, contract, order))
            .await
        {
            Ok(Ok(events)) => subscriptions.push(events),
            Ok(Err(error)) => {
                return Err(format!(
                    "the bracket submission transport failed at order {order_id}: {error}"
                ));
            }
            Err(_) => {
                return Err(format!(
                    "the bracket submission call timed out at order {order_id}"
                ));
            }
        }
    }
    Ok(subscriptions)
}

/// Read IBKR's open and completed orders while no other snapshot is in flight.
///
/// # Errors
///
/// Returns the provider read failure.
async fn read_provider_orders_serialized(
    client: &Arc<Client>,
    snapshots: &Mutex<()>,
) -> Result<ProviderOrders, GatewayError> {
    let _snapshots = snapshots.lock().await;
    read_provider_orders(client).await
}

/// Submit one bracket and wait for the parent and every child to settle.
///
/// A leg that received a documented informational IBKR message (for example
/// 399, held until the session opens), or that IBKR is ending, and has no
/// definitive state is read back from IBKR's open and completed orders: once
/// every undecided leg's stream has ended, or at the acknowledgement deadline
/// when IBKR kept the stream open without a status. A bracket that a queued
/// message can still change (see [`BracketTracker::settling`]) is answered
/// only after [`ORDER_SETTLE_GRACE`] more of the streams, so a 201, a fill or
/// a child's cancellation queued behind it still counts.
async fn submit_bracket(
    client: &Arc<Client>,
    contract: &Contract,
    plan: BracketPlan,
    account: &str,
    snapshots: &Mutex<()>,
) -> OrderResponse {
    let subscriptions = match place_bracket_orders(client, contract, &plan).await {
        Ok(subscriptions) => subscriptions,
        Err(detail) => {
            return indeterminate_response(
                account.to_string(),
                Some(plan.parent_customer_order_id.clone()),
                &detail,
            );
        }
    };
    let mut tracker = BracketTracker::new(account, &plan);
    let mut events = stream::select_all(
        subscriptions
            .into_iter()
            .enumerate()
            .map(|(leg, events)| events.map(move |item| (leg, bracket_event(item))).boxed()),
    );
    let finished = read_bracket_streams(
        &mut events,
        &mut tracker,
        ORDER_ACKNOWLEDGEMENT_TIMEOUT,
        ORDER_SETTLE_GRACE,
    )
    .await;
    // Release every leg's order channel so snapshot replies reach the reader.
    drop(events);
    match finished {
        Some(outcome) => outcome,
        None if tracker.needs_follow_up() => {
            let settled = follow_up(
                ORDER_FOLLOW_UP_TIMEOUT,
                || read_provider_orders_serialized(client, snapshots),
                |orders| tracker.apply_provider_orders(orders),
            )
            .await;
            settled.unwrap_or_else(|| tracker.finish())
        }
        None => tracker.finish(),
    }
}

/// Read a bracket's merged order streams until the tracker can answer.
///
/// Once every leg is decided but a queued message can still change one (see
/// [`BracketTracker::settling`]), reading continues for `settle`. The window
/// starts again whenever a leg's state changes and never runs past the
/// acknowledgement deadline; each leg's state only moves up a finite join,
/// so the restarts are bounded too.
///
/// # Arguments
///
/// * `events` - Every leg's events, tagged with the leg (0 is the parent).
/// * `tracker` - The bracket's tracker.
/// * `acknowledgement` - Longest the streams are read.
/// * `settle` - Grace window for a settling bracket.
///
/// # Returns
///
/// The answer once the events decide it, or none when the streams, the
/// grace window or the acknowledgement deadline ran out first.
async fn read_bracket_streams<S>(
    events: &mut S,
    tracker: &mut BracketTracker,
    acknowledgement: Duration,
    settle: Duration,
) -> Option<OrderResponse>
where
    S: Stream<Item = (usize, BracketEvent)> + Unpin,
{
    let acknowledgement = tokio::time::Instant::now() + acknowledgement;
    let mut settle_by = None;
    loop {
        let deadline = settle_by.map_or(acknowledgement, |at| acknowledgement.min(at));
        let Ok(Some((leg, event))) = tokio::time::timeout_at(deadline, events.next()).await else {
            return None;
        };
        let revision = tracker.revision;
        if let Some(outcome) = tracker.apply(leg, event) {
            return Some(outcome);
        }
        settle_by = match settle_by {
            _ if !tracker.settling() => None,
            Some(at) if tracker.revision == revision => Some(at),
            _ => Some(tokio::time::Instant::now() + settle),
        };
        if tracker.streams_exhausted() {
            return None;
        }
    }
}

/// Map one provider item on a bracket order's stream to a tracker event.
fn bracket_event(item: Result<SubscriptionItem<PlaceOrder>, ibapi::Error>) -> BracketEvent {
    let (notice, ended_stream) = match item {
        Ok(SubscriptionItem::Data(event)) => return BracketEvent::Data(Box::new(event)),
        Ok(SubscriptionItem::Notice(notice)) => (notice, false),
        Err(ibapi::Error::Notice(notice)) => (notice, true),
        Err(error) => return BracketEvent::StreamFailed(error.to_string()),
    };
    match classify_order_message(notice.code, &notice.message) {
        OrderMessage::FollowUp(note) if ended_stream => BracketEvent::FollowUp(note),
        OrderMessage::FollowUp(note) => BracketEvent::Note(note),
        OrderMessage::Rejected(text) => BracketEvent::Rejected(format!("[{}] {text}", notice.code)),
        OrderMessage::Unknown if ended_stream => BracketEvent::StreamFailed(format!(
            "[{}] {}",
            notice.code,
            order_messages::single_line(&notice.message)
        )),
        OrderMessage::Unknown => BracketEvent::Unexpected(format!(
            "[{}] {}",
            notice.code,
            order_messages::single_line(&notice.message)
        )),
    }
}

/// Provider event on one bracket order's stream.
#[derive(Debug)]
enum BracketEvent {
    /// Order status, open order, or execution data.
    Data(Box<PlaceOrder>),
    /// IBKR rejected this order.
    Rejected(String),
    /// IBKR attached a documented informational message, or cancelled the
    /// order (202); the stream continues, but the leg is read back if no
    /// status settles it.
    Note(ProviderNote),
    /// IBKR attached a documented informational message that ended this
    /// order's stream, so its state must be read back from IBKR.
    FollowUp(ProviderNote),
    /// IBKR attached a message this runtime does not classify.
    Unexpected(String),
    /// The order's event stream failed.
    StreamFailed(String),
}

/// One bracket order's lifecycle and what its event stream has shown.
#[derive(Debug, Default)]
struct BracketLeg {
    state: LegState,
    /// The leg's size and executed quantity; an OCA group reduces a child
    /// by its sibling's fill.
    fill: LegFill,
    /// IBKR attached an informational message, so the leg is read back from
    /// IBKR if no status settles it.
    read_back: bool,
    /// The leg's event stream ended.
    ended: bool,
    /// IBKR was ending the leg when a read-back still listed it working, so
    /// only a final snapshot entry settles it.
    awaiting_final: bool,
    /// Why a child is not protecting the position, kept once it fails.
    detail: Option<String>,
}

/// Collects parent and child events into one normalized bracket outcome.
#[derive(Debug)]
struct BracketTracker {
    account: String,
    customer_order_id: String,
    parent_order_id: i32,
    /// IBKR can fill or cancel the parent as soon as it arrives (a market or
    /// FOK parent, see [`changes_on_arrival`]), so its acknowledgement is
    /// not its answer.
    parent_changes_on_arrival: bool,
    children: Vec<BracketChild>,
    /// Per leg, 0 is the parent and `n` is `children[n - 1]`.
    legs: Vec<BracketLeg>,
    /// Documented IBKR messages attached to the parent, kept as details.
    parent_notes: Vec<ProviderNote>,
    /// IBKR's rejection message for the parent, kept for a rejected answer.
    parent_rejection: Option<String>,
    /// Counts leg state changes, so the caller restarts its grace window.
    revision: u64,
}

impl BracketTracker {
    fn new(account: &str, plan: &BracketPlan) -> Self {
        Self {
            account: account.to_string(),
            customer_order_id: plan.parent_customer_order_id.clone(),
            parent_order_id: plan.orders[0].order_id,
            parent_changes_on_arrival: changes_on_arrival(&plan.orders[0].order),
            children: plan.children.clone(),
            legs: plan
                .orders
                .iter()
                .map(|order| BracketLeg {
                    fill: LegFill::new(order.order.total_quantity),
                    ..BracketLeg::default()
                })
                .collect(),
            parent_notes: Vec::new(),
            parent_rejection: None,
            revision: 0,
        }
    }

    /// Fold one provider event into leg `leg`, after taking the size and
    /// execution it reports (see [`LegFill`]), and count a change.
    fn fold(&mut self, leg: usize, event: &PlaceOrder) -> Option<LegState> {
        let order_id = self.order_id(leg);
        let completes = self.legs[leg].fill.observe(order_id, event);
        let fact = LegEvent::from_provider(order_id, self.legs[leg].fill.size(), event);
        let state = fact.map(|fact| self.advance(leg, fact));
        if completes {
            return Some(self.advance(leg, LegEvent::Filled));
        }
        state
    }

    /// Fold one fact into leg `leg`'s state and count a change.
    fn advance(&mut self, leg: usize, fact: LegEvent) -> LegState {
        let state = self.legs[leg].state.after(fact);
        if state != self.legs[leg].state {
            self.legs[leg].state = state;
            self.revision += 1;
        }
        state
    }

    fn order_id(&self, leg: usize) -> i32 {
        match leg {
            0 => self.parent_order_id,
            child => self.children[child - 1].order_id,
        }
    }

    fn reference(&self, leg: usize) -> &str {
        match leg {
            0 => &self.customer_order_id,
            child => &self.children[child - 1].customer_order_id,
        }
    }

    /// Whether leg `leg` is decided. A parent IBKR is ending without its
    /// final quantities is not, even with an answer (an execution with a
    /// pending cancellation): it is read back until a final status shows
    /// whether it can still fill.
    fn settled(&self, leg: usize) -> bool {
        let state = self.legs[leg].state;
        let decided = match leg {
            0 => state.order_outcome().is_some() && !state.is_ending(),
            _ => state.settles_child(),
        };
        decided && !self.legs[leg].awaiting_final
    }

    /// The parent's response once IBKR has settled it.
    fn parent_response(&self) -> Option<OrderResponse> {
        order_state_response(
            &self.account,
            &self.customer_order_id,
            self.parent_order_id,
            self.legs[0].state,
            self.parent_rejection.as_deref(),
        )
    }

    /// Whether leg `leg`'s decided state can still be changed by a queued
    /// message: the state [`LegState::awaits_settlement`], the leg is a
    /// parent that [`changes_on_arrival`] and has only been acknowledged
    /// (its fill or cancellation usually follows at once), or the leg is a
    /// child working behind a parent that stopped after a fill, where a
    /// queued cancellation of the child would leave the position
    /// unprotected.
    ///
    /// A resting bracket (a limit parent accepted and unfilled) is answered
    /// on its children's first working status: they are only `pending`
    /// until the parent fills, so no grace window holds the answer. This is
    /// an accepted boundary: a child IBKR cancels right after its
    /// `PreSubmitted` can be reported `pending`.
    fn may_still_change(&self, leg: usize) -> bool {
        let state = self.legs[leg].state;
        let acknowledged = matches!(state, LegState::Submitting | LegState::Working);
        state.awaits_settlement()
            || (leg == 0 && self.parent_changes_on_arrival && acknowledged)
            || (leg > 0 && state == LegState::Working && self.legs[0].state.done_after_fill())
    }

    /// Whether the bracket's answer is known except for a leg that a queued
    /// message can still change, so the caller reads for a short grace
    /// window before answering. A parent IBKR did not accept is answered
    /// without its children, so only its own state counts then.
    fn settling(&self) -> bool {
        if self.parent_failure().is_some() {
            return self.may_still_change(0);
        }
        (0..self.legs.len()).all(|leg| self.settled(leg))
            && (0..self.legs.len()).any(|leg| self.may_still_change(leg))
    }

    /// The final response once nothing more is needed from the streams.
    fn decided(&self) -> Option<OrderResponse> {
        if self.settling() {
            return None;
        }
        if let Some(response) = self.parent_failure() {
            return Some(with_provider_notes(response, &self.parent_notes));
        }
        (0..self.legs.len())
            .all(|leg| self.settled(leg))
            .then(|| self.finish())
    }

    /// The parent's response when IBKR ended it without accepting it.
    fn parent_failure(&self) -> Option<OrderResponse> {
        self.parent_response().filter(|response| !response.ok)
    }

    /// Apply one event from stream `leg` (0 is the parent).
    ///
    /// Each leg's lifecycle advances only through [`LegState::after`], so a
    /// stale working report never revives a leg IBKR ended and a fill is
    /// never downgraded. Returns the final response as soon as it is known:
    /// at once when the parent is rejected or its outcome becomes
    /// unknowable, otherwise when the parent and every child are settled. A
    /// bracket that is [`Self::settling`] is never answered here; the caller
    /// answers it with [`Self::finish`] after its grace window or once the
    /// streams end.
    fn apply(&mut self, leg: usize, event: BracketEvent) -> Option<OrderResponse> {
        if leg >= self.legs.len() {
            return None;
        }
        let undecided_parent = leg == 0 && self.legs[0].state.order_outcome().is_none();
        match event {
            BracketEvent::Data(event) => {
                self.fold(leg, &event);
            }
            BracketEvent::Rejected(message) => {
                let state = self.advance(leg, LegEvent::Rejected);
                self.legs[leg].ended = true;
                if leg == 0 {
                    self.parent_rejection = Some(message);
                } else if state.fails_child() {
                    self.legs[leg].detail = Some(message);
                }
            }
            BracketEvent::Note(note) => self.note(leg, note),
            BracketEvent::FollowUp(note) => {
                self.legs[leg].ended = true;
                self.note(leg, note);
            }
            BracketEvent::Unexpected(message) if undecided_parent => {
                return Some(indeterminate_response(
                    self.account.clone(),
                    Some(self.customer_order_id.clone()),
                    &format!("IBKR returned a post-submission warning: {message}"),
                ));
            }
            BracketEvent::StreamFailed(message) if undecided_parent => {
                return Some(indeterminate_response(
                    self.account.clone(),
                    Some(self.customer_order_id.clone()),
                    &format!("the order event stream failed: {message}"),
                ));
            }
            BracketEvent::Unexpected(message) => {
                let leg_state = &mut self.legs[leg];
                if leg > 0 && !leg_state.state.fails_child() {
                    leg_state.detail = Some(message);
                }
            }
            BracketEvent::StreamFailed(message) => {
                let leg_state = &mut self.legs[leg];
                leg_state.ended = true;
                if leg > 0 && !leg_state.state.fails_child() {
                    leg_state.detail = Some(message);
                }
            }
        }
        self.decided()
    }

    /// Keep a documented IBKR message for leg `leg` and read the leg back if
    /// no status settles it; a cancellation (202) means the leg is ending.
    fn note(&mut self, leg: usize, note: ProviderNote) {
        if note.is_cancellation() {
            self.advance(leg, LegEvent::Ending { executed: false });
        }
        self.legs[leg].read_back = true;
        if leg == 0 {
            self.parent_notes.push(note);
        }
    }

    /// Legs (0 is the parent) without a definitive state.
    fn undecided_legs(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.legs.len()).filter(|leg| !self.settled(*leg))
    }

    /// Whether leg `leg` is read back from IBKR while undecided: IBKR
    /// attached an informational message, is ending it without its final
    /// quantities, or a read-back still listed it working after it ended.
    fn reads_back(&self, leg: usize) -> bool {
        let leg = &self.legs[leg];
        leg.read_back || leg.awaiting_final || leg.state.is_ending()
    }

    /// Whether some undecided leg must be read back from IBKR. Nothing is
    /// read back once the parent failed: its answer carries no protection.
    fn needs_follow_up(&self) -> bool {
        self.parent_failure().is_none() && self.undecided_legs().any(|leg| self.reads_back(leg))
    }

    /// Legs (0 is the parent) whose streams can still change the answer:
    /// the undecided ones, and while the bracket is [`Self::settling`] the
    /// decided ones a queued message can still change. A decided leg does
    /// not hold the streams open while another leg is waiting to be read
    /// back.
    fn open_legs(&self) -> impl Iterator<Item = usize> + '_ {
        let parent_failed = self.parent_failure().is_some();
        let settling = self.settling();
        (0..self.legs.len()).filter(move |leg| {
            (*leg == 0 || !parent_failed)
                && (!self.settled(*leg) || (settling && self.may_still_change(*leg)))
        })
    }

    /// Whether every stream that can still change the answer has ended, so
    /// waiting on the remaining streams cannot change it.
    fn streams_exhausted(&self) -> bool {
        let mut open = self.open_legs().peekable();
        open.peek().is_some() && open.all(|leg| self.legs[leg].ended)
    }

    /// Fold IBKR's open and completed orders into every leg.
    ///
    /// A snapshot is one more event for [`LegState::after`], folded into
    /// every leg it lists, decided or not: a leg the stream left working can
    /// show up cancelled, inactive or filled, and that report is kept like
    /// any other (a child that fails takes IBKR's completed reason as its
    /// detail). A decided leg holds the follow-up only if the snapshot moves
    /// it back to undecided, for example a pending cancellation. A leg IBKR
    /// is ending, or reported ended after a fill (live or in an earlier
    /// read-back), only settles on a final snapshot entry (see
    /// [`LegState::awaits_final_entry`]): a working entry can predate the
    /// end and say nothing about how the order ended. Its fill still counts
    /// at once, so an execution is kept even when the final entry reports no
    /// quantity.
    ///
    /// # Returns
    ///
    /// The final response once no follow-up leg is undecided, or at once
    /// when the parent turns out not accepted.
    fn apply_provider_orders(&mut self, orders: &ProviderOrders) -> Option<OrderResponse> {
        for leg in 0..self.legs.len() {
            let order_id = self.order_id(leg);
            let Some(found) = orders.find(&self.account, self.reference(leg)) else {
                continue;
            };
            let ending = self.legs[leg].state.awaits_final_entry() || self.legs[leg].awaiting_final;
            if ending && !found.order_state.status.is_terminal() {
                self.legs[leg].awaiting_final = true;
                if found.order.filled_quantity > 0.0 {
                    self.advance(leg, LegEvent::Executed);
                }
                continue;
            }
            let Some(state) = self.fold(leg, &snapshot_status_event(order_id, &found)) else {
                continue;
            };
            self.legs[leg].awaiting_final = false;
            if leg == 0 {
                if let Some(response) = self.parent_failure() {
                    self.parent_notes.extend(completed_reason(&found));
                    return Some(with_provider_notes(response, &self.parent_notes));
                }
            } else if state.fails_child() && self.legs[leg].detail.is_none() {
                self.legs[leg].detail = completed_reason(&found).map(|reason| reason.text);
            }
        }
        (!self.needs_follow_up()).then(|| self.finish())
    }

    /// Build the response from everything seen so far.
    ///
    /// An undecided parent makes the whole bracket indeterminate. An undecided
    /// child makes only its protection `unknown`. A leg the last read-back
    /// still listed working after IBKR reported it ending may still be
    /// working at IBKR, so the answer says so instead of calling it stopped;
    /// for the parent that also means it can still fill, so its working
    /// children are `pending`, not `attached`.
    fn finish(&self) -> OrderResponse {
        let Some(mut parent) = self.parent_response() else {
            let detail = if self.legs[0].awaiting_final {
                STILL_LISTED_WORKING.to_string()
            } else if !self.parent_notes.is_empty() {
                format!(
                    "IBKR sent {} but did not confirm the parent order state",
                    describe_notes(&self.parent_notes)
                )
            } else if self.legs[0].state.is_ending() {
                "IBKR reported the parent order ending but did not confirm its final state"
                    .to_string()
            } else {
                "the bracket acknowledgement timed out before IBKR confirmed the parent order"
                    .to_string()
            };
            return indeterminate_response(
                self.account.clone(),
                Some(self.customer_order_id.clone()),
                &detail,
            );
        };
        if !parent.ok {
            return with_provider_notes(parent, &self.parent_notes);
        }
        if self.legs[0].awaiting_final {
            parent.message = format!("{EXECUTED_STILL_LISTED_WORKING} ({})", self.parent_order_id);
        }
        let parent_state = if self.legs[0].awaiting_final {
            LegState::Executing
        } else {
            self.legs[0].state
        };
        let children = self.children.iter().zip(&self.legs[1..]);
        let legs = children
            .clone()
            .map(|(child, leg)| ProtectionLegOutcome {
                kind: child.kind,
                customer_order_id: child.customer_order_id.clone(),
                order_id: Some(child.order_id.to_string()),
                price: child.price,
                status: if leg.awaiting_final {
                    ProtectionStatus::Unknown
                } else {
                    leg.state.protection(parent_state)
                },
            })
            .collect::<Vec<_>>();
        let status = [
            ProtectionStatus::Rejected,
            ProtectionStatus::Unknown,
            ProtectionStatus::Pending,
        ]
        .into_iter()
        .find(|status| legs.iter().any(|leg| leg.status == *status))
        .unwrap_or(ProtectionStatus::Attached);
        let describe = |filter: &dyn Fn(ProtectionStatus, LegState) -> bool| {
            children
                .clone()
                .zip(&legs)
                .filter(|((_, leg), outcome)| filter(outcome.status, leg.state))
                .map(|((child, leg), outcome)| {
                    let name = match outcome.kind {
                        ProtectionLegKind::TakeProfit => "take profit",
                        ProtectionLegKind::StopLoss => "stop loss",
                    };
                    match &leg.detail {
                        Some(detail) if outcome.status == ProtectionStatus::Rejected => {
                            format!("the {name} at {} ({detail})", child.price)
                        }
                        _ => format!("the {name} at {}", child.price),
                    }
                })
                .collect::<Vec<_>>()
                .join(" and ")
        };
        let exited = self.legs[1..]
            .iter()
            .any(|leg| leg.state == LegState::Filled);
        let message = match status {
            _ if exited => format!(
                "IBKR executed {} while the order was submitted, so it no longer protects the position. Check IBKR positions and open orders",
                describe(&|_, state| state == LegState::Filled)
            ),
            ProtectionStatus::Rejected => format!(
                "IBKR accepted the order but rejected {}. The position may be unprotected; check IBKR open orders",
                describe(&|status, _| status == ProtectionStatus::Rejected)
            ),
            ProtectionStatus::Unknown => format!(
                "IBKR accepted the order but did not confirm {}. The position may be unprotected; check IBKR open orders",
                describe(&|status, _| status == ProtectionStatus::Unknown)
            ),
            ProtectionStatus::Pending => {
                format!(
                    "IBKR holds {} until the order fills",
                    describe(&|_, _| true)
                )
            }
            ProtectionStatus::Attached => {
                format!("IBKR is working {}", describe(&|_, _| true))
            }
        };
        OrderResponse {
            protection: Some(ProtectionOutcome {
                status,
                message,
                legs,
            }),
            version: parent.version,
            provider: parent.provider,
            ok: parent.ok,
            status: parent.status,
            message: order_messages::annotated_message(
                &parent.message,
                parent.ok,
                &self.parent_notes,
            ),
            account_ref: parent.account_ref.clone(),
            order_id: parent.order_id.clone(),
            customer_order_id: parent.customer_order_id.clone(),
            exit: None,
        }
    }
}

/// The response for a plain order or bracket parent in `state`, once IBKR
/// has decided it.
///
/// `rejection` is IBKR's rejection message, used when the state is a
/// rejection.
fn order_state_response(
    account: &str,
    customer_order_id: &str,
    order_id: i32,
    state: LegState,
    rejection: Option<&str>,
) -> Option<OrderResponse> {
    if state == LegState::Rejected
        && let Some(rejection) = rejection
    {
        return Some(definitive_order_response(
            account,
            customer_order_id,
            order_id,
            false,
            OrderOutcomeStatus::Rejected,
            &format!("IBKR rejected the order: {rejection}"),
        ));
    }
    let (ok, status, message) = state.order_outcome()?;
    Some(match status {
        OrderOutcomeStatus::Indeterminate => indeterminate_response(
            account.to_string(),
            Some(customer_order_id.to_string()),
            &format!("{message} ({order_id})"),
        ),
        _ => definitive_order_response(account, customer_order_id, order_id, ok, status, message),
    })
}

#[cfg(feature = "sim")]
fn order_event_outcome(
    order_id: i32,
    account: &str,
    customer_order_id: &str,
    event: PlaceOrder,
) -> Option<OrderResponse> {
    let fact = LegEvent::from_provider(order_id, 0.0, &event)?;
    order_state_response(
        account,
        customer_order_id,
        order_id,
        LegState::default().after(fact),
        None,
    )
}

fn definitive_order_response(
    account: &str,
    customer_order_id: &str,
    order_id: i32,
    ok: bool,
    status: OrderOutcomeStatus,
    message: &str,
) -> OrderResponse {
    OrderResponse {
        version: PROTOCOL_VERSION,
        provider: "ibkr",
        ok,
        status,
        message: format!("{message} ({order_id})"),
        account_ref: Some(account.to_string()),
        order_id: Some(order_id.to_string()),
        customer_order_id: Some(customer_order_id.to_string()),
        protection: None,
        exit: None,
    }
}

fn indeterminate_response(
    account: String,
    customer_order_id: Option<String>,
    detail: &str,
) -> OrderResponse {
    // Provider text can span lines and end with its own period; keep the
    // reason one readable sentence for the reconciliation lock.
    let detail = order_messages::single_line(detail);
    OrderResponse {
        version: PROTOCOL_VERSION,
        provider: "ibkr",
        ok: false,
        status: OrderOutcomeStatus::Indeterminate,
        message: format!(
            "IBKR order outcome is unknown: {detail}. Verify provider state before submitting again"
        ),
        account_ref: Some(account),
        order_id: None,
        customer_order_id,
        protection: None,
        exit: None,
    }
}

fn provider_error(label: &str, error: ibapi::Error) -> GatewayError {
    let message = format!("IBKR {label} failed: {error}");
    match error {
        ibapi::Error::Io(_)
        | ibapi::Error::ConnectionFailed
        | ibapi::Error::ConnectionRejected(_)
        | ibapi::Error::ConnectionReset
        | ibapi::Error::Shutdown
        | ibapi::Error::EndOfStream
        | ibapi::Error::UnexpectedEndOfStream => GatewayError::Unavailable(message),
        _ => GatewayError::Provider(message),
    }
}

/// Classifies a provider failure where IBKR may report an unknown contract.
///
/// IBKR code 200 means no security definition matches the request. That is
/// a contract failure retrying cannot fix, unlike other provider rejections.
fn contract_lookup_error(label: &str, error: ibapi::Error) -> GatewayError {
    if let ibapi::Error::Notice(notice) = &error
        && notice.code == NO_SECURITY_DEFINITION_CODE
    {
        return GatewayError::Contract(format!("IBKR {label} failed: {error}"));
    }
    provider_error(label, error)
}

/// Whether a stock quote stream should resubscribe after `error`.
///
/// Invalid requests are permanent, and so is a contract IBKR cannot resolve
/// for a bare ticker. A request with a conid names a contract IBKR itself
/// reported (a held position), so a failed lookup of it is IBKR's contract
/// service being unavailable, as right after a Gateway restart or during
/// IBKR's maintenance window: ending the stream there left the position
/// without a price until something resubscribed. Every other failure,
/// including provider rejections such as a competing live session or a
/// missing Gateway configuration, can clear on its own too, so the stream
/// retries with bounded backoff.
///
/// # Arguments
///
/// * `error` - Failure that ended the subscription or its setup.
/// * `known_conid` - Whether the request named a conid.
///
/// # Returns
///
/// False for input errors, and for contract errors without a conid.
pub fn should_retry_stock_quote(error: &GatewayError, known_conid: bool) -> bool {
    match error {
        GatewayError::Input(_) => false,
        GatewayError::Contract(_) => known_conid,
        _ => true,
    }
}

/// Whether a candle stream should request its series again after `error`.
///
/// IBKR ends a keep-up-to-date request on any request error, such as a
/// pacing violation (162) or a failed live-update request (10182), while the
/// Gateway socket stays connected, so nothing else would restart it and the
/// chart stops getting new candles. The policy is the stock quote's
/// ([`should_retry_stock_quote`]): only an invalid request, or a contract
/// IBKR cannot resolve for a bare ticker, needs the user. A conid names a
/// contract IBKR reported, so its failed lookup (right after a Gateway
/// restart) retries; everything else, a configuration error included,
/// retries with the caller's bounded backoff.
///
/// # Arguments
///
/// * `error` - Failure that ended the stream or its setup.
/// * `known_conid` - Whether the request named a conid.
///
/// # Returns
///
/// False for input errors, and for contract errors without a conid.
pub fn should_retry_candle_stream(error: &GatewayError, known_conid: bool) -> bool {
    should_retry_stock_quote(error, known_conid)
}

/// Shortest wait before a candle stream is requested again after IBKR
/// rejected it. IBKR refuses an identical historical request within 15
/// seconds and paces history at about 60 requests per ten minutes per
/// connection, which every chart's history reads share.
pub const CANDLE_STREAM_REJECTED_RETRY_DELAY: Duration = Duration::from_secs(60);

/// The wait before a candle stream is requested again after `error`.
///
/// # Arguments
///
/// * `error` - Failure that ended the stream or its setup.
/// * `backoff` - The caller's current exponential backoff.
///
/// # Returns
///
/// `backoff`, raised to [`CANDLE_STREAM_REJECTED_RETRY_DELAY`] after a
/// provider or contract rejection, so a series IBKR keeps refusing cannot
/// use up the account's history pacing.
pub fn candle_stream_retry_delay(error: &GatewayError, backoff: Duration) -> Duration {
    if matches!(error, GatewayError::Provider(_) | GatewayError::Contract(_)) {
        backoff.max(CANDLE_STREAM_REJECTED_RETRY_DELAY)
    } else {
        backoff
    }
}

/// Whether an account balance stream should resubscribe after `error`.
///
/// Only setup failures (an account IBKR does not return, an invalid Gateway
/// configuration) need the user. A provider rejection of the summary request,
/// such as error 322 while both account-summary slots are taken or a
/// rejection during IBKR's server maintenance, clears on its own, as does a
/// malformed net liquidation that the next snapshot corrects. The Gateway
/// socket stays connected throughout, so nothing else would restart the
/// stream. Those failures retry with bounded backoff.
///
/// # Arguments
///
/// * `error` - Failure that ended the subscription or its setup.
///
/// # Returns
///
/// False only for input and configuration errors.
pub fn should_retry_account_balance(error: &GatewayError) -> bool {
    !matches!(
        error,
        GatewayError::Input(_) | GatewayError::Configuration(_)
    )
}

/// Identifies IBKR's overloaded historical-data error that means success with no bars.
fn is_empty_historical_data_error(error: &ibapi::Error) -> bool {
    match error {
        ibapi::Error::Notice(notice) => {
            notice.code == HISTORICAL_DATA_ERROR_CODE
                && notice.message.contains(HISTORICAL_NO_DATA_MESSAGE)
        }
        _ => false,
    }
}

/// IB Gateway configuration, input, availability, provider, or response-contract error.
#[derive(Debug)]
pub enum GatewayError {
    /// Gateway startup configuration is unsafe.
    Configuration(String),
    /// Browser or renderer input is invalid for the narrow local contract.
    Input(String),
    /// IB Gateway is unavailable because its local connection failed.
    Unavailable(String),
    /// An IBKR request failed without losing the local Gateway connection.
    Provider(String),
    /// Provider data did not match the expected normalized contract.
    Contract(String),
}

impl Display for GatewayError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration(message)
            | Self::Input(message)
            | Self::Unavailable(message)
            | Self::Provider(message)
            | Self::Contract(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for GatewayError {}
