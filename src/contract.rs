//! Versioned JSON contract exposed to the browser.

use serde::{Deserialize, Serialize};

/// Current browser bridge JSON protocol version.
pub const PROTOCOL_VERSION: u8 = 3;

/// Request to discover the managed accounts exposed by the local Gateway.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DetectionRequest {
    /// Browser bridge protocol version.
    pub version: u8,
}

/// Normalized browser response for one usable local Gateway session.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DetectionResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Stable connected status.
    pub status: String,
    /// Human-readable status detail.
    pub message: String,
    /// Managed accounts in the order IBKR returned them.
    pub accounts: Vec<String>,
}

/// Request to inspect the authenticated IBKR session and select an account.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProbeRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Requested IBKR account, or none when exactly one account must be selected.
    pub account_ref: Option<String>,
}

/// Normalized IBKR session probe result.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Provider identifier, always `ibkr`.
    pub provider: &'static str,
    /// Whether the brokerage session is usable.
    pub ok: bool,
    /// Stable normalized session status.
    pub status: String,
    /// Human-readable status detail.
    pub message: String,
    /// Selected IBKR account when available.
    pub account_ref: Option<String>,
}

/// Connected state reported after the TWS API returns managed accounts.
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum GatewayDetection {
    /// IB Gateway is reachable and its TWS API session is usable.
    Connected {
        /// Human-readable status detail.
        message: String,
        /// Managed accounts the session exposes, in the order IBKR returned them.
        ///
        /// Detection already loads these to prove the session is usable. Passing
        /// them on lets a caller resolve account selection up front: one account
        /// needs no input, several must be chosen between before a probe can
        /// succeed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        accounts: Vec<String>,
    },
}

/// Request for bounded IBKR historical candles.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CandleRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Equity, ETF, or listed-option symbol.
    pub symbol: String,
    /// Known IBKR contract identifier, when available.
    pub conid: Option<i64>,
    /// Supported normalized chart timeframe.
    pub timeframe: String,
    /// Optional inclusive lower timestamp in milliseconds.
    pub from: Option<i64>,
    /// Optional exclusive upper timestamp in milliseconds.
    pub to: Option<i64>,
    /// Optional maximum number of returned candles.
    pub limit: Option<usize>,
}

/// Canonical historical candle returned by the local IBKR client.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Candle {
    /// Candle opening timestamp in milliseconds since Unix epoch.
    pub timestamp: i64,
    /// Opening price.
    pub open: f64,
    /// Highest price.
    pub high: f64,
    /// Lowest price.
    pub low: f64,
    /// Closing price.
    pub close: f64,
    /// Traded volume.
    pub volume: f64,
    /// Whether the provider reports the candle as closed.
    pub confirmed: bool,
    /// Whether a stream candle comes from subscription history instead of a live update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_snapshot: Option<bool>,
}

/// Versioned collection of canonical IBKR candles.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CandleResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Canonical candles ordered by timestamp.
    pub candles: Vec<Candle>,
}

/// Request for a bounded near-the-money IBKR option chain.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OptionChainRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Underlying equity or ETF ticker.
    pub symbol: String,
    /// Maximum nearby strikes to fetch for each option side.
    pub max_strikes_per_side: usize,
    /// Expiry to load, as `YYYY-MM-DD`, from a chain's `expirations`; the
    /// nearest listed expiry when absent. Bridges before 0.7.0 refuse it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry: Option<String>,
}

/// One price tier from IBKR contract increment rules.
#[derive(Debug, Clone, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceIncrementRule {
    /// Inclusive lower premium for this tier.
    pub lower_edge: f64,
    /// Valid price increment in this tier.
    pub increment: f64,
}

/// Canonical listed-option side exposed by the local IBKR runtime.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionContractRight {
    /// Call option.
    Call,
    /// Put option.
    Put,
}

/// Normalized listed-option definition and quote.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionContract {
    /// IBKR contract identifier.
    pub conid: i64,
    /// Provider-local contract symbol.
    pub local_symbol: String,
    /// Normalized option side, `call` or `put`.
    pub right: OptionContractRight,
    /// Strike price.
    pub strike: f64,
    /// ISO expiration date.
    pub expiry: String,
    /// Underlying units represented by one contract.
    pub multiplier: f64,
    /// Best bid premium.
    pub bid: Option<f64>,
    /// Best ask premium.
    pub ask: Option<f64>,
    /// Best bid size in contracts.
    pub bid_size: Option<f64>,
    /// Best ask size in contracts.
    pub ask_size: Option<f64>,
    /// Current session volume.
    pub volume: Option<f64>,
    /// Current open interest.
    pub open_interest: Option<f64>,
    /// Signed option delta.
    pub delta: Option<f64>,
    /// Current mark premium.
    pub mark: Option<f64>,
    /// Provider-defined valid price increments.
    pub price_increment_rules: Vec<PriceIncrementRule>,
    /// Quote update time in milliseconds, or zero when unavailable.
    pub quote_timestamp_ms: i64,
    /// Whether market data is delayed.
    pub delayed: bool,
    /// Whether the account can trade the contract.
    pub can_trade: bool,
}

/// Normalized bounded IBKR option chain.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionChainResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Canonical underlying symbol.
    pub underlying_symbol: String,
    /// Underlying price used to select nearby strikes.
    pub underlying_price: f64,
    /// Every listed, unexpired expiry of the chain, as `YYYY-MM-DD`, nearest
    /// first; any of them can be requested as `expiry`.
    ///
    /// Empty when IBKR reports no SMART-routable option chain for the equity.
    pub expirations: Vec<String>,
    /// Normalized option definitions and quotes, all of one expiry.
    ///
    /// Empty when IBKR reports no SMART-routable option chain for the equity.
    pub contracts: Vec<OptionContract>,
}

/// Request for a fresh quote of one listed option the account can trade.
///
/// The web app prices a capped option order (a position close carrying a
/// slippage cap) from this quote, and reads an option stop's tick rules from
/// it. A held option is often far from the money or on a later expiry, so it
/// is looked up by contract id rather than through the near-the-money chain.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OptionQuoteRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// IBKR contract identifier of the option.
    pub conid: i64,
}

/// One listed option's definition and a quote taken for this request.
///
/// The quote is a new market-data read, not a cached one, and has the same
/// fields and tradability rules as an option-chain contract: `canTrade` is
/// false, and `priceIncrementRules` empty, unless IBKR returned a live,
/// fully entitled quote with a positive bid and ask and the contract's tick
/// rules.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OptionQuoteResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// IBKR symbol of the option's underlying, whose option session applies.
    pub underlying_symbol: String,
    /// The option and its quote.
    pub contract: OptionContract,
}

/// Gateway input for one streaming IBKR stock quote subscription.
///
/// Built from the `stock_quote` WebSocket stream request or the desktop
/// runtime's subscription parameters; it is not a wire type itself.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StockQuoteRequest {
    /// Equity or ETF ticker.
    pub symbol: String,
    /// Known IBKR contract identifier, when available.
    pub conid: Option<i64>,
}

/// IBKR market-data mode that produced a stock quote.
///
/// The bridge requests IBKR's delayed-frozen mode, so an account without a
/// live subscription still receives delayed data and a closed market still
/// reports its last frozen values. Every quote carries the mode IBKR reports
/// so pricing and risk consumers can refuse anything that is not `live`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteDataType {
    /// Real-time streaming data from a live market-data subscription.
    Live,
    /// Last real-time values retained after the market closed.
    Frozen,
    /// Data delayed by the exchange's delay (usually 15 to 20 minutes).
    Delayed,
    /// Last delayed values retained after the market closed.
    DelayedFrozen,
}

/// Normalized top-of-book quote for one IBKR stock contract.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StockQuote {
    /// Canonical IBKR symbol.
    pub symbol: String,
    /// IBKR contract identifier the quote belongs to.
    pub conid: i64,
    /// Currency the prices are quoted in.
    pub currency: String,
    /// Best bid, or none while the book has no bid.
    pub bid: Option<f64>,
    /// Best ask, or none while the book has no ask.
    pub ask: Option<f64>,
    /// Last traded price, when IBKR has reported one.
    pub last: Option<f64>,
    /// Previous session's closing price, when IBKR has reported one.
    pub previous_close: Option<f64>,
    /// Market-data mode IBKR reported for this subscription.
    pub data_type: QuoteDataType,
    /// Local wall-clock time in milliseconds of the latest price change.
    ///
    /// A market-data mode change alone does not refresh it, and frozen
    /// quotes are capped at the last trade time when IBKR reports one.
    ///
    /// The bridge and its browser run on the same machine, so a consumer's
    /// `Date.now() - updatedAtMs` is the quote's age.
    pub updated_at_ms: i64,
    /// Exchange time of the last trade in milliseconds, when IBKR reported it.
    pub last_trade_at_ms: Option<i64>,
    /// The contract's price increment tiers (IBKR market rules), the grid
    /// order validation checks limit prices against.
    ///
    /// Always serialized by a bridge that reports them, as an empty list
    /// until a lookup succeeds or when IBKR reports none for the contract.
    /// A runtime that never reports them omits the key, which is how clients
    /// tell the two apart; deserializing such a quote yields an empty list.
    #[serde(default)]
    pub price_increment_rules: Vec<PriceIncrementRule>,
}

/// Request for one live IBKR regulatory snapshot of a stock's top of book.
///
/// The web app prices a protected market order from it when the stock's
/// streaming quote is delayed, which is what an account without a streaming
/// subscription for the listing receives. IBKR bills USD 0.01 per snapshot.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StockQuoteSnapshotRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Equity or ETF ticker.
    pub symbol: String,
    /// Known IBKR contract identifier, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conid: Option<i64>,
}

/// One live stock quote taken for a [`StockQuoteSnapshotRequest`].
///
/// The quote is always `live` and carries the contract's tick rules; a
/// snapshot IBKR refuses or answers with delayed data is an error instead.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StockQuoteSnapshotResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// The snapshot's quote.
    pub quote: StockQuote,
}

impl StockQuote {
    /// Returns the quote's age in milliseconds at `now_ms`, never negative.
    ///
    /// # Arguments
    ///
    /// * `now_ms` - Current wall-clock time in milliseconds since the Unix epoch.
    ///
    /// # Returns
    ///
    /// Milliseconds since the latest price change.
    pub fn age_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.updated_at_ms).max(0)
    }
}

/// Supported IBKR instrument families for order submission.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InstrumentKind {
    /// Equity or ETF identified by a symbol or conid.
    Stock,
    /// Listed option identified by an explicit conid.
    Option,
}

/// Validated IBKR order request shared by HTTP and native adapters.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrderRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Optional application connection identifier.
    pub connection_id: Option<String>,
    /// Provider identifier, which must be `ibkr`.
    pub provider: String,
    /// Stock symbol/conid or listed-option conid.
    pub instrument: String,
    /// Instrument family controlling symbol resolution and sizing.
    pub instrument_kind: InstrumentKind,
    /// Normalized order side, `buy` or `sell`.
    pub side: String,
    /// Requested USD budget for cash-sized stock orders.
    pub size_usd: f64,
    /// Explicit provider quantity; fractional for stocks and whole for options.
    pub quantity: Option<f64>,
    /// Normalized order type, one of the wire names of [`OrderType`].
    ///
    /// Bridge releases before `0.5.0` accept only `market`, `limit` and
    /// `stop_market`, and refuse the rest before Gateway access with
    /// `orderType must be market, limit, or stop_market`.
    pub order_type: String,
    /// Limit price, required by every limit-priced [`OrderType`] and refused
    /// by the others.
    pub limit_price: Option<f64>,
    /// Trigger price, required by stop, stop-limit, market-if-touched and
    /// limit-if-touched orders and refused by the others.
    pub stop_price: Option<f64>,
    /// Normalized time in force: `day`, `gtc`, `ioc` or `fok`.
    ///
    /// Opening and closing auction orders require `day`; the Gateway sends
    /// on-open orders with IBKR's `OPG`. `day` needs bridge `0.5.0`.
    pub time_in_force: String,
    /// Slippage bound the caller already applied, in basis points.
    ///
    /// The Gateway never prices an order from it: a caller that wants a
    /// protected market order converts it to a marketable limit itself (the
    /// web app does so from its live IBKR quote) and sends the limit; the
    /// web app sends stops without a cap. A type IBKR fills at market
    /// ([`OrderType::fills_at_market`]) is refused with a cap, because
    /// nothing would bound it.
    pub market_slippage_bps: Option<u32>,
    /// Trailing distance in percent of the price, required by
    /// `trailing_stop` and `trailing_stop_limit` and refused by the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_percent: Option<f64>,
    /// Distance of a `trailing_stop_limit`'s limit from its trailing stop,
    /// in price units (IBKR `lmtPriceOffset`). Required by that type only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_offset: Option<f64>,
    /// Let the order work, and a stop trigger, outside regular trading hours
    /// (IBKR `outsideRth`). Refused for auction orders, which execute only
    /// in their auction. Absent means `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub outside_rth: bool,
    /// IBKR algo to route the order through, or none for a direct order.
    ///
    /// Only market and limit orders with `day` time in force accept one,
    /// because IBKR algos do not support GTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algo: Option<OrderAlgo>,
    /// Place the order as a linked exit of the account's position in this contract.
    ///
    /// IBKR has no reduce-only attribute for stocks or options, so the
    /// Gateway enforces it: the order must close the held position, its
    /// quantity is clamped to the position, and it joins one IBKR OCA group
    /// (type 2, reduce with block) with the position's other exits, so a fill
    /// of any one reduces the rest and together they never close more than
    /// the position. Requires an explicit `quantity` and no `protection`,
    /// and a market, limit, stop or stop-limit order
    /// ([`OrderType::links_as_exit`]).
    /// Bridge releases before `0.4.0` reject `true` before Gateway access.
    pub reduce_only: bool,
    /// Unsupported post-only flag, retained for strict rejection.
    pub post_only: bool,
    /// Required IBKR account identifier.
    pub account_ref: Option<String>,
    /// Caller-generated `sunk-<uuid>` order reference.
    ///
    /// The caller persists this identifier before submission so a lost
    /// acknowledgement can later be reconciled by exact IBKR `order_ref` match.
    pub customer_order_id: String,
    /// Take-profit and stop-loss children to attach as an IBKR bracket.
    ///
    /// Absent for a plain order. Present, the parent is sent with
    /// `transmit = false` and each child closes the parent's exact quantity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protection: Option<OrderProtection>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// IBKR order types the Gateway can place, by their wire names.
///
/// Each maps to one TWS order type. Every type other than `market` and
/// `limit` needs an explicit quantity, because IBKR sizes only market and
/// limit stock orders by cash. Auction types are stocks only.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    /// `MKT`.
    Market,
    /// `LMT` at `limitPrice`.
    Limit,
    /// `STP`: a market order once `stopPrice` trades.
    StopMarket,
    /// `STP LMT`: a limit order at `limitPrice` once `stopPrice` trades.
    StopLimit,
    /// `TRAIL`: a stop `trailingPercent` behind the best price since entry.
    TrailingStop,
    /// `TRAIL LIMIT`: a trailing stop that submits a limit `limitOffset`
    /// beyond the stop when it triggers.
    TrailingStopLimit,
    /// `MIT`: a market order once `stopPrice` trades, on the profit side.
    MarketIfTouched,
    /// `LIT`: a limit order at `limitPrice` once `stopPrice` trades.
    LimitIfTouched,
    /// `MKT` with time in force `OPG`: executes in the opening auction.
    MarketOnOpen,
    /// `LMT` at `limitPrice` with time in force `OPG`: opening auction.
    LimitOnOpen,
    /// `MOC`: executes in the closing auction.
    MarketOnClose,
    /// `LOC` at `limitPrice`: closing auction.
    LimitOnClose,
}

impl OrderType {
    /// Every order type, in the order the error message lists them.
    pub const ALL: [OrderType; 12] = [
        OrderType::Market,
        OrderType::Limit,
        OrderType::StopMarket,
        OrderType::StopLimit,
        OrderType::TrailingStop,
        OrderType::TrailingStopLimit,
        OrderType::MarketIfTouched,
        OrderType::LimitIfTouched,
        OrderType::MarketOnOpen,
        OrderType::LimitOnOpen,
        OrderType::MarketOnClose,
        OrderType::LimitOnClose,
    ];

    /// Parses a wire name.
    ///
    /// # Arguments
    ///
    /// * `value` - Wire name such as `stop_limit`.
    ///
    /// # Returns
    ///
    /// The order type, or none for an unknown name.
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|order_type| order_type.wire_name() == value)
    }

    /// Wire name used in [`OrderRequest::order_type`].
    pub fn wire_name(self) -> &'static str {
        match self {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
            OrderType::StopMarket => "stop_market",
            OrderType::StopLimit => "stop_limit",
            OrderType::TrailingStop => "trailing_stop",
            OrderType::TrailingStopLimit => "trailing_stop_limit",
            OrderType::MarketIfTouched => "market_if_touched",
            OrderType::LimitIfTouched => "limit_if_touched",
            OrderType::MarketOnOpen => "market_on_open",
            OrderType::LimitOnOpen => "limit_on_open",
            OrderType::MarketOnClose => "market_on_close",
            OrderType::LimitOnClose => "limit_on_close",
        }
    }

    /// TWS API order type sent to IBKR.
    pub fn tws_order_type(self) -> &'static str {
        match self {
            OrderType::Market | OrderType::MarketOnOpen => "MKT",
            OrderType::Limit | OrderType::LimitOnOpen => "LMT",
            OrderType::StopMarket => "STP",
            OrderType::StopLimit => "STP LMT",
            OrderType::TrailingStop => "TRAIL",
            OrderType::TrailingStopLimit => "TRAIL LIMIT",
            OrderType::MarketIfTouched => "MIT",
            OrderType::LimitIfTouched => "LIT",
            OrderType::MarketOnClose => "MOC",
            OrderType::LimitOnClose => "LOC",
        }
    }

    /// Whether the type carries a limit price.
    pub fn needs_limit_price(self) -> bool {
        matches!(
            self,
            OrderType::Limit
                | OrderType::StopLimit
                | OrderType::LimitIfTouched
                | OrderType::LimitOnOpen
                | OrderType::LimitOnClose
        )
    }

    /// Whether the type carries a trigger price.
    pub fn needs_stop_price(self) -> bool {
        matches!(
            self,
            OrderType::StopMarket
                | OrderType::StopLimit
                | OrderType::MarketIfTouched
                | OrderType::LimitIfTouched
        )
    }

    /// Whether the type trails the market by a percentage.
    pub fn is_trailing(self) -> bool {
        matches!(self, OrderType::TrailingStop | OrderType::TrailingStopLimit)
    }

    /// Whether the type executes only in the opening or closing auction.
    pub fn is_auction(self) -> bool {
        matches!(
            self,
            OrderType::MarketOnOpen
                | OrderType::LimitOnOpen
                | OrderType::MarketOnClose
                | OrderType::LimitOnClose
        )
    }

    /// Whether the type executes in the opening auction (IBKR `OPG`).
    pub fn is_on_open(self) -> bool {
        matches!(self, OrderType::MarketOnOpen | OrderType::LimitOnOpen)
    }

    /// Whether IBKR fills the type at market once it works: a market order,
    /// a stop, a market-if-touched, a trailing stop or an auction market
    /// order. Nothing in such an order bounds its fill price, so it cannot
    /// carry a slippage cap (`marketSlippageBps`).
    pub fn fills_at_market(self) -> bool {
        matches!(
            self,
            OrderType::Market
                | OrderType::StopMarket
                | OrderType::TrailingStop
                | OrderType::MarketIfTouched
                | OrderType::MarketOnOpen
                | OrderType::MarketOnClose
        )
    }

    /// Whether IBKR can size the type by cash instead of a quantity.
    pub fn accepts_cash_quantity(self) -> bool {
        matches!(self, OrderType::Market | OrderType::Limit)
    }

    /// Whether the type can be a linked exit (`reduceOnly`).
    ///
    /// A linked exit may later be re-placed into a new OCA group, and the
    /// Gateway can reproduce only `LMT`, `STP` and `STP LMT` exactly from
    /// IBKR's open-order report. A market exit fills at once. Trailing,
    /// touched and auction exits would leave a group Sunk cannot relink, so
    /// they are refused as linked exits.
    pub fn links_as_exit(self) -> bool {
        matches!(
            self,
            OrderType::Market | OrderType::Limit | OrderType::StopMarket | OrderType::StopLimit
        )
    }
}

/// IBKR algo strategy for an order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AlgoStrategy {
    /// IBKR's Adaptive algo: starts inside the spread and walks toward the
    /// far side at the chosen priority, through SMART routing.
    Adaptive,
}

/// How quickly the Adaptive algo works toward the far side of the spread.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdaptivePriority {
    /// Scans only briefly before crossing.
    Urgent,
    /// IBKR's default balance of speed and price.
    Normal,
    /// Works slowly for a better average price.
    Patient,
}

impl AdaptivePriority {
    /// Value of IBKR's `adaptivePriority` algo parameter.
    pub fn tws_value(self) -> &'static str {
        match self {
            AdaptivePriority::Urgent => "Urgent",
            AdaptivePriority::Normal => "Normal",
            AdaptivePriority::Patient => "Patient",
        }
    }
}

/// IBKR algo routing requested for an order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrderAlgo {
    /// Algo strategy; only Adaptive is supported.
    pub strategy: AlgoStrategy,
    /// Adaptive priority.
    pub priority: AdaptivePriority,
}

/// One take-profit or stop-loss child requested for a bracket.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProtectionLegRequest {
    /// Absolute take-profit limit or stop-loss trigger price.
    ///
    /// The Gateway moves it onto the contract's price increment, toward the
    /// entry, before submission; the response reports the submitted price.
    pub price: f64,
    /// Caller-generated `sunk-<uuid>` reference for this child's IBKR `order_ref`.
    ///
    /// Persisted by the caller before submission, like the parent's
    /// reference, so the child can be reconciled on its own.
    pub customer_order_id: String,
}

/// Take-profit and stop-loss children attached to one opening order.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrderProtection {
    /// Opposite-side limit child, or none.
    #[serde(default)]
    pub take_profit: Option<ProtectionLegRequest>,
    /// Opposite-side stop child, or none.
    #[serde(default)]
    pub stop_loss: Option<ProtectionLegRequest>,
}

/// Bracket child role.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtectionLegKind {
    /// Opposite-side `LMT` child at the take-profit price.
    TakeProfit,
    /// Opposite-side `STP` child triggered at the stop-loss price.
    StopLoss,
}

/// How IBKR answered attached protection, overall or for one child.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtectionStatus {
    /// The child is working against a filled parent.
    Attached,
    /// The child is accepted and activates as the parent fills.
    Pending,
    /// IBKR rejected or cancelled the child, so the position may be unprotected.
    Rejected,
    /// IBKR did not report a definitive child state before the deadline, or
    /// the child already executed and no longer protects the position.
    Unknown,
}

/// IBKR outcome for one bracket child.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtectionLegOutcome {
    /// Child role.
    pub kind: ProtectionLegKind,
    /// Caller-generated reference sent as the child's `order_ref`.
    pub customer_order_id: String,
    /// TWS API order identifier of the child.
    pub order_id: Option<String>,
    /// Price submitted to IBKR after tick alignment.
    pub price: f64,
    /// Child outcome.
    pub status: ProtectionStatus,
}

/// IBKR outcome for the protection attached to an accepted parent order.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtectionOutcome {
    /// Worst child outcome: `rejected` over `unknown` over `pending` over `attached`.
    pub status: ProtectionStatus,
    /// User-facing explanation, naming the children that failed.
    pub message: String,
    /// Per-child outcomes in submission order.
    pub legs: Vec<ProtectionLegOutcome>,
}

/// One existing exit that was re-placed into a shared OCA group.
///
/// IBKR cannot move a transmitted order into an OCA group, so the Gateway
/// places a copy in the group first and then cancels the original.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RelinkedOrder {
    /// TWS order identifier of the cancelled original.
    pub from_order_id: String,
    /// TWS order identifier of the copy now working in the group.
    pub to_order_id: String,
}

/// How a linked exit (`reduceOnly`) was placed beside the position's other exits.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkedExitOutcome {
    /// IBKR OCA group the exit belongs to (type 2, reduce with block).
    pub oca_group: String,
    /// Quantity sent to IBKR, at most the position.
    pub quantity: f64,
    /// Absolute position quantity when the exit was placed.
    pub position_quantity: f64,
    /// TWS identifiers of the position's other working exits in the group.
    pub linked_order_ids: Vec<String>,
    /// Earlier exits re-placed into the group, original to copy.
    pub relinked: Vec<RelinkedOrder>,
    /// Problems the caller must show, such as an original that filled or
    /// could not be confirmed cancelled while it was being relinked.
    pub warnings: Vec<String>,
}

/// Normalized status of an [`OrderResponse`], serialized in lowercase.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderOutcomeStatus {
    /// IBKR filled the order completely.
    Filled,
    /// IBKR acknowledged the order, or executed part of it, without
    /// confirming that it rests or filled completely.
    Accepted,
    /// IBKR is working the order.
    Resting,
    /// IBKR rejected the order, or it ended without an execution.
    Rejected,
    /// IBKR confirmed a requested cancellation.
    Cancelled,
    /// The provider outcome is unknown; the account stays blocked until the
    /// order is reconciled.
    Indeterminate,
}

impl OrderOutcomeStatus {
    /// The status as it is serialized on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Filled => "filled",
            Self::Accepted => "accepted",
            Self::Resting => "resting",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
            Self::Indeterminate => "indeterminate",
        }
    }
}

/// Normalized IBKR order outcome.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Provider identifier, always `ibkr`.
    pub provider: &'static str,
    /// Whether IBKR returned a complete success acknowledgement.
    pub ok: bool,
    /// Normalized provider or reconciliation status.
    pub status: OrderOutcomeStatus,
    /// Human-readable outcome detail.
    pub message: String,
    /// Selected IBKR account.
    pub account_ref: Option<String>,
    /// Provider order identifier for complete acknowledgements.
    pub order_id: Option<String>,
    /// Caller-generated order reference.
    ///
    /// An `indeterminate` response for a blocked account carries the earlier
    /// unresolved reference instead of the new request's reference; the new
    /// request was not submitted.
    pub customer_order_id: Option<String>,
    /// Outcome of bracket children when the parent was accepted.
    ///
    /// Omitted for plain orders and whenever the parent itself was rejected
    /// or has an unknown outcome.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protection: Option<ProtectionOutcome>,
    /// How a linked exit joined the position's other exits.
    ///
    /// Present only for `reduceOnly` orders IBKR accepted. Older terminals
    /// never send `reduceOnly`, so they never receive this field.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<LinkedExitOutcome>,
}

/// IBKR's what-if estimate for one order, which is never placed.
///
/// IB Gateway checks the order as if it were sent and returns its
/// commission and its effect on the account's margin. Each amount is absent
/// when IBKR left it unset, which it does for a figure it cannot compute
/// (for example the commission of an order it would reject). Margin values
/// are for regular trading hours.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderPreviewResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// IBKR account the order was checked against.
    pub account_ref: String,
    /// Estimated commission, when IBKR knows it exactly.
    pub commission: Option<f64>,
    /// Low end of the commission estimate.
    pub min_commission: Option<f64>,
    /// High end of the commission estimate.
    pub max_commission: Option<f64>,
    /// Currency of the commission figures.
    pub commission_currency: Option<String>,
    /// Change in the account's initial margin if the order filled.
    pub initial_margin_change: Option<f64>,
    /// Account initial margin after the order.
    pub initial_margin_after: Option<f64>,
    /// Change in the account's maintenance margin if the order filled.
    pub maintenance_margin_change: Option<f64>,
    /// Account maintenance margin after the order.
    pub maintenance_margin_after: Option<f64>,
    /// Account equity with loan value after the order.
    pub equity_with_loan_after: Option<f64>,
    /// Currency of the margin and equity figures.
    pub margin_currency: Option<String>,
    /// Warning IBKR attached to the check, such as a margin shortfall.
    pub warning: Option<String>,
}

/// Request to reconcile one earlier order submission by its exact order reference.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReconcileOrderRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Optional application connection identifier.
    pub connection_id: Option<String>,
    /// Provider identifier, which must be `ibkr`.
    pub provider: String,
    /// IBKR account that received the earlier submission.
    pub account_ref: String,
    /// Exact `sunk-<uuid>` order reference sent with the earlier submission.
    pub customer_order_id: String,
    /// Operator attestation that the order was checked manually.
    ///
    /// When true, the provider is not queried; the local runtime only drops
    /// its in-process block if that block is for this exact order reference.
    #[serde(default)]
    pub release: bool,
}

/// Where a reconciled order reference was found.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileOrderState {
    /// IBKR lists the order among the account's current open orders.
    Open,
    /// IBKR lists the order among today's completed orders.
    Completed,
    /// IBKR lists at least one execution carrying the order reference.
    Executed,
    /// No provider snapshot contained the order reference; nothing is cleared.
    NotFound,
    /// The operator released the local block without a provider match.
    Released,
}

impl ReconcileOrderState {
    /// Whether the provider proved the order reference exists.
    pub fn is_found(self) -> bool {
        matches!(self, Self::Open | Self::Completed | Self::Executed)
    }
}

/// Result of reconciling one earlier order reference against IBKR state.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconcileOrderResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Provider identifier, always `ibkr`.
    pub provider: String,
    /// IBKR account that was searched.
    pub account_ref: String,
    /// Exact order reference that was searched.
    pub customer_order_id: String,
    /// Where the order reference was found, if anywhere.
    pub state: ReconcileOrderState,
    /// Normalized order outcome when the provider returned the order.
    pub status: Option<String>,
    /// TWS order identifier when the provider returned one.
    pub order_id: Option<String>,
    /// Human-readable reconciliation detail.
    pub message: String,
}

/// Request for one authoritative IBKR account snapshot.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountStateRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Requested IBKR account, or none when exactly one account must be selected.
    pub account_ref: Option<String>,
}

/// One normalized IBKR position with its native contract identity.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPosition {
    /// Account holding the position.
    pub account_ref: String,
    /// Stable IBKR contract identifier used for exact close orders.
    pub contract_id: i32,
    /// Provider symbol used for display and chart selection.
    pub symbol: String,
    /// Provider-local symbol, including option identity when available.
    pub local_symbol: String,
    /// Executable product family, or none when this UI cannot safely close it.
    pub instrument_kind: Option<InstrumentKind>,
    /// Signed provider-native position quantity.
    pub size: f64,
    /// Average per-unit entry price after applying the contract multiplier.
    pub average_price: f64,
    /// Units represented by one provider quantity.
    pub multiplier: f64,
}

/// One normalized working IBKR order from the selected local API session.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountOpenOrder {
    /// Account that owns the order.
    pub account_ref: String,
    /// TWS API order identifier used for cancellation.
    pub order_id: i32,
    /// Stable IBKR contract identifier.
    pub contract_id: i32,
    /// Provider symbol used for display and position matching.
    pub symbol: String,
    /// Executable product family, or none when unsupported by this UI.
    pub instrument_kind: Option<InstrumentKind>,
    /// Normalized order side.
    pub side: String,
    /// Requested provider-native quantity.
    pub quantity: f64,
    /// Limit price when present.
    pub price: Option<f64>,
    /// Stop trigger when present.
    pub trigger_price: Option<f64>,
    /// Canonical TWS order status.
    pub status: String,
    /// Bridge order type the working order is, or null for an order this
    /// bridge cannot place as reported: a TWS type it does not place (such
    /// as `REL` or a pegged order), or an algo other than Adaptive.
    ///
    /// This and the three fields after it are always present from bridge
    /// 0.5.0, so their absence identifies an older runtime. With them a
    /// client can tell an exit it can cancel and re-place exactly, with the
    /// same type, time in force, extended-hours flag and algo, from one a
    /// re-placement would silently downgrade.
    pub order_type: Option<OrderType>,
    /// Request time in force that re-places the order: `day`, `gtc`, `ioc`
    /// or `fok` (an on-open auction order, requested as `day`, reports
    /// `day`), or null for one the bridge does not place (`GTD`, `DTC`).
    pub time_in_force: Option<String>,
    /// Whether the order may trigger and fill outside regular trading hours
    /// (TWS `outsideRth`).
    pub outside_rth: bool,
    /// Adaptive algo routing of the order, or null when it has no algo. An
    /// order with any other algo has a null [`Self::order_type`].
    pub algo: Option<OrderAlgo>,
    /// IBKR OCA group linking this order with others, omitted when none.
    ///
    /// Reported only for groups with overfill protection (OCA types 1 and
    /// 2), whose orders together close at most the group's largest order.
    /// Orders sharing a group are linked: a fill of one reduces the others,
    /// and cancelling one cancels the whole group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oca_group: Option<String>,
    /// Bracket parent's TWS order id, omitted for an order without one.
    ///
    /// A child whose parent is still working protects a fill that has not
    /// happened yet, so it is not an exit of the current position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<i32>,
    /// Quantity already filled, omitted when nothing filled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filled_quantity: Option<f64>,
}

/// Whether IB Gateway reports a working connection to IBKR's servers.
///
/// IB Gateway keeps answering from its cache after it loses that connection,
/// so callers must not treat a read as live while the link is `lost`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerLink {
    /// No outage reported.
    Connected,
    /// TWS reported the link lost (`1100`) or broken (`2110`).
    Lost,
}

/// Authoritative position and working-order snapshot for one IBKR account.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountStateResponse {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Provider identifier, always `ibkr`.
    pub provider: &'static str,
    /// Selected IBKR account.
    pub account_ref: String,
    /// Current non-flat supported and unsupported positions.
    pub positions: Vec<AccountPosition>,
    /// Current working orders visible to this local API client.
    pub orders: Vec<AccountOpenOrder>,
    /// IB Gateway's link to IBKR's servers when the snapshot was read.
    ///
    /// Added in bridge `0.4.0`; earlier releases omit it.
    pub server_link: ServerLink,
}

/// Request to cancel one order owned by the selected IBKR account.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CancelOrderRequest {
    /// Browser bridge protocol version.
    pub version: u8,
    /// Optional application connection identifier.
    pub connection_id: Option<String>,
    /// Provider identifier, which must be `ibkr`.
    pub provider: String,
    /// Positive TWS API order identifier.
    pub order_id: i32,
    /// Required IBKR account identifier.
    pub account_ref: Option<String>,
}

/// Direction of an IBKR order or execution.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderEventSide {
    /// The order buys, or the execution bought (`BOT`).
    Buy,
    /// The order sells, or the execution sold (`SLD`).
    Sell,
}

/// Status change of one IBKR order, as TWS reported it to this API client.
///
/// Sent when the status, filled or remaining quantity, or average fill price
/// changes; the repeated statuses TWS sends for every open-orders read are
/// not forwarded. Order details (account, reference, contract, side and type)
/// come from the order's `openOrder` message, so a status arrives only once
/// the bridge has seen that message.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IbkrOrderStatusEvent {
    /// Account that owns the order.
    pub account_ref: String,
    /// TWS API order identifier, unique per API client.
    pub order_id: i32,
    /// IBKR permanent order identifier, unique per account; zero when IBKR
    /// has not assigned one yet.
    pub perm_id: i64,
    /// Parent order identifier for a bracket child, or none for an order
    /// without a parent.
    pub parent_id: Option<i32>,
    /// IBKR OCA group the order belongs to, or none for an order outside a
    /// group, one whose group has no overfill protection (OCA types 1 and 2
    /// only, as on account-state orders), or one whose group name is longer
    /// than 512 characters.
    ///
    /// Sent (as `null` when none) from crate 0.6.0; older bridges omit the
    /// key. Sunk's bracket children and linked exits share a group named
    /// `oca-sunk-<uuid>`, which is how the web app names the stop of an exit
    /// that has no bracket parent (a stop loss set on a position, or a
    /// bracket child re-placed into a linked group).
    pub oca_group: Option<String>,
    /// API client that placed the order.
    pub client_id: i32,
    /// Order reference (`order_ref`), such as a Sunk `sunk-<uuid>` reference.
    pub order_ref: Option<String>,
    /// IBKR contract identifier.
    pub conid: i64,
    /// Contract symbol (the underlying for options).
    pub symbol: String,
    /// Provider-local contract symbol, such as an OCC option symbol.
    pub local_symbol: Option<String>,
    /// IBKR security type, such as `STK` or `OPT`.
    pub security_type: String,
    /// Contract currency.
    pub currency: String,
    /// Order direction.
    pub side: OrderEventSide,
    /// IBKR order type, such as `LMT`, `STP` or `MKT`.
    pub order_type: String,
    /// Canonical TWS order status, such as `Submitted`, `Filled` or `Cancelled`.
    pub status: String,
    /// Quantity filled so far.
    pub filled: f64,
    /// Quantity still working.
    pub remaining: f64,
    /// Average price of the filled quantity, once anything filled.
    pub avg_fill_price: Option<f64>,
    /// Price of the most recent fill, once anything filled.
    pub last_fill_price: Option<f64>,
}

/// One IBKR execution (a full or partial fill).
///
/// Sent once when TWS reports the execution and once more when its
/// commission report arrives with the commission and realized PnL, so
/// consumers treat it as an upsert keyed by `execId`.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IbkrExecutionEvent {
    /// Account the execution was allocated to.
    pub account_ref: String,
    /// TWS API order identifier of the executed order.
    pub order_id: i32,
    /// IBKR permanent order identifier; zero for trades from outside IBKR.
    pub perm_id: i64,
    /// Parent order identifier when the order is a bracket child; none when
    /// it has no parent or the bridge has not seen the order's details.
    pub parent_id: Option<i32>,
    /// IBKR OCA group the order belongs to, or none for an order outside a
    /// group, one whose group has no overfill protection (OCA types 1 and 2
    /// only, as on account-state orders), one whose group name is longer
    /// than 512 characters, or when the bridge has not seen the order's
    /// details.
    ///
    /// Sent (as `null` when none) from crate 0.6.0; older bridges omit the
    /// key. Sunk's bracket children and linked exits share a group named
    /// `oca-sunk-<uuid>`, which is how the web app names the stop of an exit
    /// that has no bracket parent (a stop loss set on a position, or a
    /// bracket child re-placed into a linked group).
    pub oca_group: Option<String>,
    /// API client that placed the order.
    pub client_id: i32,
    /// Order reference (`order_ref`) carried by the execution.
    pub order_ref: Option<String>,
    /// IBKR order type, when the bridge has seen the order's details.
    pub order_type: Option<String>,
    /// IBKR contract identifier.
    pub conid: i64,
    /// Contract symbol (the underlying for options).
    pub symbol: String,
    /// Provider-local contract symbol, such as an OCC option symbol.
    pub local_symbol: Option<String>,
    /// IBKR security type, such as `STK` or `OPT`.
    pub security_type: String,
    /// Contract currency.
    pub currency: String,
    /// Execution direction.
    pub side: OrderEventSide,
    /// IBKR execution identifier; each partial fill has its own.
    pub exec_id: String,
    /// IBKR execution time in Unix milliseconds, or none when the provider
    /// time names a time zone the bridge cannot resolve.
    pub executed_at_ms: Option<i64>,
    /// Quantity of this execution.
    pub quantity: f64,
    /// Price of this execution, excluding commissions.
    pub price: f64,
    /// Quantity the order has filled including this execution.
    pub cumulative_quantity: f64,
    /// Average price of the order's fills including this execution.
    pub avg_price: f64,
    /// Whether IBKR executed it as a liquidation.
    pub liquidation: bool,
    /// Commission charged, once the commission report arrived.
    pub commission: Option<f64>,
    /// Currency of the commission and realized PnL.
    pub commission_currency: Option<String>,
    /// Realized PnL of a closing execution, once the commission report
    /// arrived; none for an opening execution.
    pub realized_pnl: Option<f64>,
}

/// One typed event from the `order_events` stream.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IbkrOrderEvent {
    /// An order's status, fill quantities or average price changed.
    Status(IbkrOrderStatusEvent),
    /// An order executed (fully or partly), or its commission arrived.
    Execution(IbkrExecutionEvent),
}

impl IbkrOrderEvent {
    /// Account the event belongs to.
    pub fn account_ref(&self) -> &str {
        match self {
            Self::Status(status) => &status.account_ref,
            Self::Execution(execution) => &execution.account_ref,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum StreamRequest {
    AccountBalance {
        version: u8,
        account_ref: Option<String>,
    },
    Candles {
        version: u8,
        symbol: String,
        conid: Option<i64>,
        timeframe: String,
    },
    StockQuote {
        version: u8,
        symbol: String,
        conid: Option<i64>,
    },
    OrderEvents {
        version: u8,
        account_ref: Option<String>,
    },
}

impl StreamRequest {
    pub(crate) fn version(&self) -> u8 {
        match self {
            Self::AccountBalance { version, .. }
            | Self::Candles { version, .. }
            | Self::StockQuote { version, .. }
            | Self::OrderEvents { version, .. } => *version,
        }
    }
}

/// USD-normalized IBKR account summary for one selected managed account.
///
/// IBKR reports these values in the account's base currency. The bridge
/// converts them with the exchange rate IBKR itself publishes in the account's
/// USD ledger, so every `*_usd` field is either a converted dollar amount or
/// `None` when IBKR did not report that value. The native net-liquidation value
/// and the rate used stay alongside so a non-USD account can be shown in its
/// own currency as well.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountValueSummary {
    /// Net liquidation value (`NetLiquidation`) in USD.
    pub net_liquidation_usd: Option<f64>,
    /// Total cash across currencies (`TotalCashValue`) in USD.
    pub total_cash_usd: Option<f64>,
    /// Funds available for new positions (`AvailableFunds`) in USD.
    pub available_funds_usd: Option<f64>,
    /// Gross market value of all positions (`GrossPositionValue`) in USD.
    pub gross_position_value_usd: Option<f64>,
    /// Currency IBKR reported net liquidation in, normally the base currency.
    pub native_currency: Option<String>,
    /// Net liquidation value in [`Self::native_currency`].
    pub native_net_liquidation: Option<f64>,
    /// US dollars per one unit of [`Self::native_currency`], `1` for USD.
    pub fx_rate_to_usd: Option<f64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AccountBalanceUpdate {
    pub(crate) provider: &'static str,
    pub(crate) ok: bool,
    pub(crate) status: &'static str,
    pub(crate) message: String,
    pub(crate) account_ref: Option<String>,
    pub(crate) balance_usd: Option<f64>,
    pub(crate) unit: &'static str,
    /// Full account summary; present only on available updates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) summary: Option<AccountValueSummary>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(crate) enum StreamEvent {
    Ready {
        version: u8,
        operation: &'static str,
    },
    AccountBalance {
        version: u8,
        update: AccountBalanceUpdate,
    },
    Candle {
        version: u8,
        candle: Candle,
    },
    StockQuote {
        version: u8,
        quote: StockQuote,
    },
    OrderEvent {
        version: u8,
        order: IbkrOrderEvent,
    },
    Error {
        version: u8,
        error: ErrorBody,
    },
}

#[derive(Debug, Serialize)]
pub(crate) struct ErrorEnvelope {
    pub(crate) version: u8,
    pub(crate) error: ErrorBody,
}

#[derive(Debug, Serialize)]
pub(crate) struct ErrorBody {
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

#[cfg(feature = "sim")]
pub(crate) mod sim;
