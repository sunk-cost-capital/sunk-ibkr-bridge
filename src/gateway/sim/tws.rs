//! A scripted fake IB Gateway that speaks the TWS API to the real `ibapi` client.
//!
//! `ibapi::Client::connect` dials its own TCP socket and offers no way to hand it an
//! in-memory stream, so the fake listens on an ephemeral `127.0.0.1` port. Everything
//! else stays deterministic: the server runs inside the simulation's current-thread
//! runtime, its choices come from a `Prng` forked from the seed, and the clock is paused
//! with auto-advance inhibited. [`run`] moves time itself, in small steps, only after the
//! runtime has polled the socket driver many times, so a loopback round trip always
//! completes before any timer can fire. Without that, Tokio's auto-advance would fire a
//! client timeout while its answer was still in the kernel's loopback buffer.
//!
//! The server keeps a broker book (orders by client and order id, positions, executions,
//! completed orders) and answers every request the bridge sends: handshakes, managed
//! accounts, next order ids, contract details, market rules, market data, option
//! parameters, account summaries, positions, open, completed and executed orders, order
//! placement and cancellation. The seed decides each placed order's fate (working, held
//! with 399, filled, partly filled, rejected with 201, deactivated, pending, or never
//! answered), each cancellation's (confirmed with 202, filled first, refused, or never
//! answered), and per batch whether replies are delayed (which reorders them against
//! other batches) and whether order reports are duplicated. One-cancels-all groups
//! behave as IBKR documents: cancelling a member cancels the group, a fill reduces
//! (type 2) or cancels (type 1) the other members.

use crate::sim_harness::Prng;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio::time::Instant;

/// Simulated time moved per step once the runtime has settled.
const STEP: Duration = Duration::from_millis(25);
/// Scheduler rounds (each one polls the socket driver) before time moves.
const SETTLE_ROUNDS: usize = 24;
/// Longest simulated time one driven future may take.
const MAX_DRIVEN: Duration = Duration::from_secs(3_600);

/// Runs `make()` on a fresh paused current-thread runtime, moving time only between
/// settled rounds.
pub(crate) fn run<F, Fut>(make: F) -> Fut::Output
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("simulation runtime");
    runtime.block_on(async {
        let (release, hold) = std::sync::mpsc::channel::<()>();
        // A live blocking task inhibits Tokio's auto-advance for the whole run.
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = hold.recv();
        });
        let output = drive(make()).await;
        drop(release);
        let _ = blocker.await;
        output
    })
}

/// Runs `make()` on a fresh paused current-thread runtime that advances time on its
/// own whenever every task waits, for simulations without sockets.
pub(crate) fn run_local<F, Fut>(make: F) -> Fut::Output
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("simulation runtime")
        .block_on(make())
}

/// Polls `future` to completion, settling the runtime before each time step.
pub(crate) async fn drive<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let started = Instant::now();
    loop {
        for _ in 0..SETTLE_ROUNDS {
            if let Poll::Ready(output) = futures::poll!(future.as_mut()) {
                return output;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            started.elapsed() < MAX_DRIVEN,
            "a driven operation did not finish within {MAX_DRIVEN:?} of simulated time"
        );
        tokio::time::advance(STEP).await;
    }
}

/// Lets the runtime settle and simulated time pass.
pub(crate) async fn pass(duration: Duration) {
    drive(tokio::time::sleep(duration)).await;
}

/// Minimal protobuf encoding and decoding.
pub(crate) mod pb {
    use std::collections::BTreeMap;

    /// A protobuf message under construction.
    #[derive(Clone, Debug, Default)]
    pub(crate) struct Pb(pub(crate) Vec<u8>);

    fn varint(out: &mut Vec<u8>, mut value: u64) {
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    impl Pb {
        fn key(&mut self, field: u32, wire: u8) {
            varint(&mut self.0, (u64::from(field) << 3) | u64::from(wire));
        }

        /// A varint field (int32/int64/bool); negative values sign-extend.
        pub(crate) fn int(mut self, field: u32, value: i64) -> Self {
            self.key(field, 0);
            varint(&mut self.0, value as u64);
            self
        }

        /// A double field.
        pub(crate) fn double(mut self, field: u32, value: f64) -> Self {
            self.key(field, 1);
            self.0.extend_from_slice(&value.to_le_bytes());
            self
        }

        /// A double field when present.
        pub(crate) fn opt_double(self, field: u32, value: Option<f64>) -> Self {
            match value {
                Some(value) => self.double(field, value),
                None => self,
            }
        }

        /// A string field.
        pub(crate) fn str(self, field: u32, value: &str) -> Self {
            self.bytes(field, value.as_bytes())
        }

        /// A string field unless empty.
        pub(crate) fn opt_str(self, field: u32, value: &str) -> Self {
            if value.is_empty() {
                self
            } else {
                self.str(field, value)
            }
        }

        /// A true bool field; false is omitted.
        pub(crate) fn flag(self, field: u32, value: bool) -> Self {
            if value { self.int(field, 1) } else { self }
        }

        /// A nested message field.
        pub(crate) fn msg(self, field: u32, value: Pb) -> Self {
            self.bytes(field, &value.0)
        }

        fn bytes(mut self, field: u32, value: &[u8]) -> Self {
            self.key(field, 2);
            varint(&mut self.0, value.len() as u64);
            self.0.extend_from_slice(value);
            self
        }
    }

    /// One decoded field value.
    #[derive(Clone, Debug)]
    pub(crate) enum Value {
        Varint(u64),
        Fixed64(u64),
        Bytes(Vec<u8>),
    }

    /// Decoded fields, every occurrence kept in order.
    #[derive(Clone, Debug, Default)]
    pub(crate) struct Fields(pub(crate) BTreeMap<u32, Vec<Value>>);

    fn read_varint(bytes: &[u8], cursor: &mut usize) -> u64 {
        let mut value = 0_u64;
        let mut shift = 0;
        loop {
            let byte = bytes[*cursor];
            *cursor += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return value;
            }
            shift += 7;
        }
    }

    /// Decode one message.
    pub(crate) fn decode(bytes: &[u8]) -> Fields {
        let mut fields = Fields::default();
        let mut cursor = 0;
        while cursor < bytes.len() {
            let key = read_varint(bytes, &mut cursor);
            let value = match key & 7 {
                0 => Value::Varint(read_varint(bytes, &mut cursor)),
                1 => {
                    let raw = u64::from_le_bytes(bytes[cursor..cursor + 8].try_into().unwrap());
                    cursor += 8;
                    Value::Fixed64(raw)
                }
                2 => {
                    let len = read_varint(bytes, &mut cursor) as usize;
                    let raw = bytes[cursor..cursor + len].to_vec();
                    cursor += len;
                    Value::Bytes(raw)
                }
                5 => {
                    cursor += 4;
                    continue;
                }
                wire => panic!("unexpected protobuf wire type {wire}"),
            };
            fields.0.entry((key >> 3) as u32).or_default().push(value);
        }
        fields
    }

    impl Fields {
        fn last(&self, field: u32) -> Option<&Value> {
            self.0.get(&field).and_then(|values| values.last())
        }

        /// A varint field.
        pub(crate) fn int(&self, field: u32) -> Option<i64> {
            match self.last(field)? {
                Value::Varint(value) => Some(*value as i64),
                other => panic!("field {field} is not a varint: {other:?}"),
            }
        }

        /// A bool field, false when absent.
        pub(crate) fn flag(&self, field: u32) -> bool {
            self.int(field).is_some_and(|value| value != 0)
        }

        /// A double field.
        pub(crate) fn double(&self, field: u32) -> Option<f64> {
            match self.last(field)? {
                Value::Fixed64(raw) => Some(f64::from_bits(*raw)),
                other => panic!("field {field} is not a double: {other:?}"),
            }
        }

        /// A string field.
        pub(crate) fn string(&self, field: u32) -> Option<String> {
            match self.last(field)? {
                Value::Bytes(raw) => Some(String::from_utf8(raw.clone()).expect("utf-8 field")),
                other => panic!("field {field} is not a string: {other:?}"),
            }
        }

        /// A string field, empty when absent.
        pub(crate) fn text(&self, field: u32) -> String {
            self.string(field).unwrap_or_default()
        }

        /// A nested message, empty when absent.
        pub(crate) fn message(&self, field: u32) -> Fields {
            match self.last(field) {
                Some(Value::Bytes(raw)) => decode(raw),
                None => Fields::default(),
                Some(other) => panic!("field {field} is not a message: {other:?}"),
            }
        }

        /// Every occurrence of a repeated message field.
        pub(crate) fn messages(&self, field: u32) -> Vec<Fields> {
            self.0
                .get(&field)
                .map(|values| {
                    values
                        .iter()
                        .map(|value| match value {
                            Value::Bytes(raw) => decode(raw),
                            other => panic!("field {field} is not a message: {other:?}"),
                        })
                        .collect()
                })
                .unwrap_or_default()
        }

        /// A `map<string, string>` field as ordered pairs.
        pub(crate) fn string_map(&self, field: u32) -> Vec<(String, String)> {
            self.messages(field)
                .iter()
                .map(|entry| (entry.text(1), entry.text(2)))
                .collect()
        }
    }
}

use pb::{Fields, Pb};

/// One listed contract the fake resolves.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Instrument {
    pub(crate) conid: i32,
    pub(crate) symbol: String,
    /// `STK` or `OPT`.
    pub(crate) sec_type: &'static str,
    pub(crate) exchange: String,
    pub(crate) primary_exchange: String,
    pub(crate) currency: String,
    pub(crate) local_symbol: String,
    /// Option fields (empty or zero for a stock).
    pub(crate) expiry: String,
    pub(crate) strike: f64,
    pub(crate) right: &'static str,
    pub(crate) multiplier: f64,
    pub(crate) trading_class: String,
    /// Contract-details fields.
    pub(crate) min_tick: f64,
    pub(crate) valid_exchanges: String,
    pub(crate) market_rule_ids: String,
}

impl Instrument {
    /// A US stock routed through SMART with one market rule.
    pub(crate) fn stock(conid: i32, symbol: &str, rule: i32) -> Self {
        Self {
            conid,
            symbol: symbol.to_string(),
            sec_type: "STK",
            exchange: "SMART".to_string(),
            primary_exchange: "NASDAQ".to_string(),
            currency: "USD".to_string(),
            local_symbol: symbol.to_string(),
            expiry: String::new(),
            strike: 0.0,
            right: "",
            multiplier: 0.0,
            trading_class: symbol.to_string(),
            min_tick: 0.01,
            valid_exchanges: "SMART,NASDAQ,ARCA".to_string(),
            market_rule_ids: format!("{rule},{rule},{rule}"),
        }
    }

    /// The contract as IB Gateway sends it: an option's last trade date carries the
    /// time and zone (`20261127 13:15:00 US/Eastern`), which IBKR refuses back.
    fn contract(&self) -> Pb {
        let expiry = if self.sec_type == "OPT" && !self.expiry.is_empty() {
            format!("{} 13:15:00 US/Eastern", self.expiry)
        } else {
            self.expiry.clone()
        };
        let mut contract = Pb::default()
            .int(1, i64::from(self.conid))
            .str(2, &self.symbol)
            .str(3, self.sec_type)
            .opt_str(4, &expiry)
            .opt_str(8, &self.exchange)
            .opt_str(9, &self.primary_exchange)
            .opt_str(10, &self.currency)
            .opt_str(11, &self.local_symbol)
            .opt_str(12, &self.trading_class)
            .opt_str(6, self.right);
        if self.strike > 0.0 {
            contract = contract.double(5, self.strike);
        }
        if self.multiplier > 0.0 {
            contract = contract.double(7, self.multiplier);
        }
        contract
    }

    fn details(&self) -> Pb {
        Pb::default()
            .str(1, &self.exchange)
            .str(2, &self.min_tick.to_string())
            .opt_str(4, &self.valid_exchanges)
            .str(7, &self.symbol)
            .opt_str(21, &self.market_rule_ids)
    }
}

/// What the fake does with one placed order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Fate {
    /// Working: `PreSubmitted` or `Submitted`.
    Rest,
    /// IBKR warns 399 (held until the session opens) and keeps it `PreSubmitted`;
    /// whether a status follows on the stream is up to the seed.
    Hold,
    /// Filled at once.
    Fill,
    /// Half filled, the rest working.
    Partial,
    /// Rejected with code 201.
    Reject,
    /// Accepted (working) without a word on its stream.
    Silent,
    /// Deactivated: `Inactive`.
    Inactive,
    /// `PendingSubmit` reported; it later works.
    Pending,
}

/// Every order fate, in the order of [`Script::fates`].
pub(crate) const FATES: [Fate; 8] = [
    Fate::Rest,
    Fate::Hold,
    Fate::Fill,
    Fate::Partial,
    Fate::Reject,
    Fate::Silent,
    Fate::Inactive,
    Fate::Pending,
];

/// What the fake does with one cancellation of a working order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CancelFate {
    /// `Cancelled` status and a 202 notice (in a random order, one may be missing).
    Confirm,
    /// The order fills before the cancellation arrives.
    FilledFirst,
    /// IBKR refuses the cancellation (10147 style), the order keeps working.
    Refuse,
    /// The order is cancelled, but nothing is reported on the stream.
    Silent,
}

/// Every cancellation fate, in the order of [`Script::cancel_fates`].
pub(crate) const CANCEL_FATES: [CancelFate; 4] = [
    CancelFate::Confirm,
    CancelFate::FilledFirst,
    CancelFate::Refuse,
    CancelFate::Silent,
];

/// The seed's choices for one simulated Gateway.
#[derive(Clone, Debug)]
pub(crate) struct Script {
    /// Managed accounts reported at login and to `reqManagedAccts`.
    pub(crate) accounts: Vec<String>,
    /// `reqManagedAccts` answers left across all connections.
    pub(crate) account_answers: usize,
    /// Weights of [`FATES`] for transmitted orders.
    pub(crate) fates: [u32; 8],
    /// Fates by order id, overriding the weights.
    pub(crate) forced: HashMap<i32, Fate>,
    /// Weights of [`CANCEL_FATES`].
    pub(crate) cancel_fates: [u32; 4],
    /// Per-mille of reply batches that are delayed.
    pub(crate) delay_per_mille: u32,
    /// Longest delay of a delayed batch.
    pub(crate) max_delay: Duration,
    /// Per-mille of order reports sent twice.
    pub(crate) duplicate_per_mille: u32,
    /// Per-mille of snapshot reads (open, completed, positions, executions) never answered.
    pub(crate) snapshot_silence_per_mille: u32,
    /// Per-mille of contract-detail lookups never answered.
    pub(crate) contract_silence_per_mille: u32,
    /// Per-mille of what-if checks answered with a reject reason.
    pub(crate) what_if_reject_per_mille: u32,
    /// Whether every accounts answer follows IB Gateway 1045's request-less 2172
    /// upgrade warning.
    pub(crate) upgrade_notice: bool,
}

impl Script {
    /// A Gateway that answers everything at once and works every order.
    pub(crate) fn calm(accounts: &[&str]) -> Self {
        Self {
            accounts: accounts.iter().map(ToString::to_string).collect(),
            account_answers: usize::MAX,
            fates: [1, 0, 0, 0, 0, 0, 0, 0],
            forced: HashMap::new(),
            cancel_fates: [1, 0, 0, 0],
            delay_per_mille: 0,
            max_delay: Duration::ZERO,
            duplicate_per_mille: 0,
            snapshot_silence_per_mille: 0,
            contract_silence_per_mille: 0,
            what_if_reject_per_mille: 0,
            upgrade_notice: false,
        }
    }
}

/// One order in the broker's book.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BookOrder {
    pub(crate) client_id: i32,
    pub(crate) order_id: i32,
    pub(crate) perm_id: i64,
    pub(crate) conid: i32,
    /// `BUY` or `SELL`.
    pub(crate) action: String,
    pub(crate) quantity: f64,
    pub(crate) filled: f64,
    pub(crate) order_type: String,
    pub(crate) limit_price: Option<f64>,
    pub(crate) aux_price: Option<f64>,
    pub(crate) tif: String,
    pub(crate) account: String,
    pub(crate) order_ref: String,
    pub(crate) oca_group: String,
    pub(crate) oca_type: i64,
    pub(crate) parent_id: i32,
    pub(crate) outside_rth: bool,
    pub(crate) trailing_percent: Option<f64>,
    pub(crate) limit_offset: Option<f64>,
    pub(crate) cash_qty: Option<f64>,
    pub(crate) algo_strategy: String,
    pub(crate) algo_params: Vec<(String, String)>,
    pub(crate) transmit: bool,
    /// Transmitted to the exchange (a non-transmitted bracket member waits for its last child).
    pub(crate) transmitted: bool,
    /// TWS status: `PreSubmitted`, `Submitted`, `PendingSubmit`, `Filled`, `Cancelled`, `Inactive`.
    pub(crate) status: String,
}

impl BookOrder {
    /// Whether IBKR still works (or will work) the order.
    pub(crate) fn working(&self) -> bool {
        matches!(
            self.status.as_str(),
            "PreSubmitted" | "Submitted" | "PendingSubmit"
        )
    }

    /// Quantity still to fill.
    pub(crate) fn remaining(&self) -> f64 {
        (self.quantity - self.filled).max(0.0)
    }

    /// Signed position change per filled unit.
    pub(crate) fn sign(&self) -> f64 {
        if self.action == "BUY" { 1.0 } else { -1.0 }
    }

    fn decode(client_id: i32, request: &Fields) -> (Self, Fields) {
        let contract = request.message(2);
        let order = request.message(3);
        let book = Self {
            client_id,
            order_id: request.int(1).unwrap_or_default() as i32,
            perm_id: 0,
            conid: contract.int(1).unwrap_or_default() as i32,
            action: order.text(5),
            quantity: order
                .string(6)
                .map_or(0.0, |quantity| quantity.parse().expect("decimal quantity")),
            filled: 0.0,
            order_type: order.text(8),
            limit_price: order.double(9),
            aux_price: order.double(10),
            tif: order.text(11),
            account: order.text(12),
            order_ref: order.text(28),
            oca_group: order.text(27),
            oca_type: order.int(30).unwrap_or_default(),
            parent_id: order.int(4).unwrap_or_default() as i32,
            outside_rth: order.flag(19),
            trailing_percent: order.double(22),
            limit_offset: order.double(99),
            cash_qty: order.double(106),
            algo_strategy: order.text(61),
            algo_params: order.string_map(62),
            transmit: order.flag(66),
            transmitted: false,
            status: String::new(),
        };
        (book, order)
    }

    fn order_message(&self, with_order_id: bool) -> Pb {
        let mut order = Pb::default()
            .int(1, i64::from(self.client_id))
            .int(3, self.perm_id)
            .str(5, &self.action)
            .str(6, &format_decimal(self.quantity))
            .str(8, &self.order_type)
            .opt_double(9, self.limit_price)
            .opt_double(10, self.aux_price)
            .opt_str(11, &self.tif)
            .str(12, &self.account)
            .flag(19, self.outside_rth)
            .opt_double(22, self.trailing_percent)
            .opt_str(27, &self.oca_group)
            .opt_str(28, &self.order_ref)
            .opt_str(61, &self.algo_strategy)
            .flag(66, self.transmit)
            .opt_double(99, self.limit_offset)
            .str(115, &format_decimal(self.filled));
        if with_order_id {
            order = order.int(2, i64::from(self.order_id));
        }
        if self.parent_id > 0 {
            order = order.int(4, i64::from(self.parent_id));
        }
        if self.oca_type != 0 {
            order = order.int(30, self.oca_type);
        }
        for (tag, value) in &self.algo_params {
            order = order.msg(62, Pb::default().str(1, tag).str(2, value));
        }
        order
    }
}

/// A position in the broker's book.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BookPosition {
    pub(crate) account: String,
    pub(crate) conid: i32,
    pub(crate) size: f64,
    pub(crate) average_cost: f64,
}

/// One execution in the broker's book.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BookExecution {
    pub(crate) client_id: i32,
    pub(crate) order_id: i32,
    pub(crate) perm_id: i64,
    pub(crate) conid: i32,
    pub(crate) account: String,
    pub(crate) order_ref: String,
    pub(crate) shares: f64,
}

/// One request the fake received, in arrival order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Received {
    /// `placeOrder`; the order as the client sent it.
    Place(Box<BookOrder>, bool),
    /// `cancelOrder` by client and order id.
    Cancel(i32, i32),
    /// `reqMktData` by conid, with the market-data mode then in effect and the snapshot flags.
    MarketData {
        conid: i32,
        mode: i64,
        snapshot: bool,
        regulatory: bool,
        generic: String,
    },
    /// Any other request, by TWS message id.
    Other(i32),
}

/// One market-data reply the fake sends for a conid's line.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Tick {
    /// `tickPrice` of a TWS tick type.
    Price(i64, f64),
    /// `tickSize` of a TWS tick type.
    Size(i64, f64),
    /// `tickString` of a TWS tick type.
    Text(i64, String),
    /// `tickGeneric` of a TWS tick type.
    Generic(i64, f64),
    /// `tickOptionComputation`: tick type, delta, option price.
    Option(i64, Option<f64>, Option<f64>),
    /// `marketDataType`.
    Mode(i64),
    /// An error or notice for the request: code and text.
    Notice(i64, String),
    /// `tickSnapshotEnd`.
    SnapshotEnd,
}

/// One SMART or exchange option-parameter row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct OptionParams {
    pub(crate) exchange: String,
    pub(crate) trading_class: String,
    pub(crate) multiplier: String,
    pub(crate) expirations: Vec<String>,
    pub(crate) strikes: Vec<f64>,
}

/// A connection's queue of reply frames, each with its release time.
type Outbound = mpsc::UnboundedSender<(Instant, Vec<u8>)>;

/// The broker book and everything the fake was asked.
pub(crate) struct Book {
    prng: Prng,
    /// The seed's choices.
    pub(crate) script: Script,
    /// Connections accepted.
    pub(crate) connections: usize,
    /// `reqManagedAccts` requests received.
    pub(crate) account_requests: usize,
    next_perm_id: i64,
    /// Next id `reqIds` reports.
    pub(crate) next_order_id: i32,
    /// Every order ever placed (non-what-if), in placement order.
    pub(crate) orders: Vec<BookOrder>,
    /// Positions by account and conid.
    pub(crate) positions: Vec<BookPosition>,
    /// Executions, oldest first.
    pub(crate) executions: Vec<BookExecution>,
    /// Contracts the fake resolves.
    pub(crate) instruments: Vec<Instrument>,
    /// Market rules by id.
    pub(crate) market_rules: BTreeMap<i32, Vec<(f64, f64)>>,
    /// Market-data replies by conid; each request for the conid replays them.
    pub(crate) ticks: HashMap<i32, Vec<Tick>>,
    /// Option parameters by underlying conid.
    pub(crate) option_params: HashMap<i32, Vec<OptionParams>>,
    /// Account summary rows: account, tag, value, currency.
    pub(crate) summary: Vec<(String, String, String, String)>,
    /// Whether the summary snapshot ends with IBKR's end marker.
    pub(crate) summary_end: bool,
    /// Historical bars every history request returns: epoch seconds and close.
    pub(crate) history: Vec<(i64, f64)>,
    /// An error every history request is answered with instead: code and text.
    pub(crate) history_error: Option<(i64, String)>,
    /// Whether history requests go unanswered, as under IBKR's pacing.
    pub(crate) history_silent: bool,
    /// Bars a keep-up-to-date request streams after its history.
    pub(crate) history_updates: Vec<(i64, f64)>,
    /// Requests in arrival order.
    pub(crate) received: Vec<Received>,
    /// Market-data mode last requested, per client.
    modes: HashMap<i32, i64>,
    /// Outbound queues by client id (the latest connection of each).
    clients: HashMap<i32, (usize, Outbound)>,
}

impl Book {
    /// Orders of an account that IBKR still works.
    pub(crate) fn working(&self) -> impl Iterator<Item = &BookOrder> {
        self.orders
            .iter()
            .filter(|order| order.transmitted && order.working())
    }

    /// The account's position in a contract.
    pub(crate) fn position(&self, account: &str, conid: i32) -> f64 {
        self.positions
            .iter()
            .find(|position| position.account == account && position.conid == conid)
            .map_or(0.0, |position| position.size)
    }

    /// Sets the account's position in a contract.
    pub(crate) fn set_position(&mut self, account: &str, conid: i32, size: f64, average_cost: f64) {
        self.positions
            .retain(|position| !(position.account == account && position.conid == conid));
        self.positions.push(BookPosition {
            account: account.to_string(),
            conid,
            size,
            average_cost,
        });
    }

    /// Orders matching an order reference.
    pub(crate) fn by_ref<'a>(&'a self, order_ref: &'a str) -> impl Iterator<Item = &'a BookOrder> {
        self.orders
            .iter()
            .filter(move |order| order.order_ref == order_ref)
    }

    /// Adds a working order placed by another client (or TWS) or earlier by this one.
    pub(crate) fn seed_order(&mut self, mut order: BookOrder) {
        self.next_perm_id += 1;
        order.perm_id = self.next_perm_id;
        order.transmitted = true;
        if order.status.is_empty() {
            order.status = "Submitted".to_string();
        }
        self.next_order_id = self.next_order_id.max(order.order_id + 1);
        self.orders.push(order);
    }

    fn index(&self, client_id: i32, order_id: i32) -> Option<usize> {
        self.orders
            .iter()
            .rposition(|order| order.client_id == client_id && order.order_id == order_id)
    }

    fn send(&mut self, client_id: i32, frames: Vec<Vec<u8>>) {
        let delay = if self.prng.chance(self.script.delay_per_mille, 1000) {
            Duration::from_millis(
                self.prng
                    .below(self.script.max_delay.as_millis() as u64 + 1),
            )
        } else {
            Duration::ZERO
        };
        let release = Instant::now() + delay;
        if let Some((_, queue)) = self.clients.get(&client_id) {
            for frame in frames {
                let _ = queue.send((release, frame));
            }
        }
    }

    fn status_frame(order: &BookOrder) -> Vec<u8> {
        frame(
            3,
            Pb::default()
                .int(1, i64::from(order.order_id))
                .str(2, &order.status)
                .str(3, &format_decimal(order.filled))
                .str(4, &format_decimal(order.remaining()))
                .int(6, order.perm_id)
                .int(7, i64::from(order.parent_id))
                .int(9, i64::from(order.client_id)),
        )
    }

    fn open_order_frame(&self, order: &BookOrder) -> Vec<u8> {
        let instrument = self.instrument(order.conid);
        frame(
            5,
            Pb::default()
                .int(1, i64::from(order.order_id))
                .msg(2, instrument.contract())
                .msg(3, order.order_message(true))
                .msg(4, Pb::default().str(1, &order.status)),
        )
    }

    fn instrument(&self, conid: i32) -> Instrument {
        self.instruments
            .iter()
            .find(|instrument| instrument.conid == conid)
            .cloned()
            .unwrap_or_else(|| Instrument::stock(conid, "UNKNOWN", 0))
    }

    /// The open-order and status reports of one order, maybe duplicated or swapped.
    fn reports(&mut self, index: usize) -> Vec<Vec<u8>> {
        let order = self.orders[index].clone();
        let mut frames = vec![self.open_order_frame(&order), Self::status_frame(&order)];
        if self.prng.coin() {
            frames.swap(0, 1);
        }
        if self.prng.chance(self.script.duplicate_per_mille, 1000) {
            let again = frames[self.prng.index(frames.len())].clone();
            frames.push(again);
        }
        frames
    }

    fn report(&mut self, index: usize) {
        let client_id = self.orders[index].client_id;
        let frames = self.reports(index);
        self.send(client_id, frames);
    }

    /// Fills `quantity` of the order at `index` and applies its group's OCA rule.
    pub(crate) fn fill(&mut self, index: usize, quantity: f64) {
        let quantity = quantity.min(self.orders[index].remaining());
        if quantity <= 0.0 {
            return;
        }
        let order = &mut self.orders[index];
        order.filled += quantity;
        order.status = if order.remaining() <= 1e-9 {
            "Filled".to_string()
        } else {
            "Submitted".to_string()
        };
        let order = order.clone();
        let size = self.position(&order.account, order.conid) + order.sign() * quantity;
        self.set_position(&order.account, order.conid, size, 100.0);
        self.executions.push(BookExecution {
            client_id: order.client_id,
            order_id: order.order_id,
            perm_id: order.perm_id,
            conid: order.conid,
            account: order.account.clone(),
            order_ref: order.order_ref.clone(),
            shares: quantity,
        });
        self.report(index);
        if !order.oca_group.is_empty() {
            let members: Vec<usize> = (0..self.orders.len())
                .filter(|other| {
                    *other != index
                        && self.orders[*other].client_id == order.client_id
                        && self.orders[*other].oca_group == order.oca_group
                        && self.orders[*other].transmitted
                        && self.orders[*other].working()
                })
                .collect();
            for member in members {
                match order.oca_type {
                    1 => self.orders[member].status = "Cancelled".to_string(),
                    2 => {
                        let other = &mut self.orders[member];
                        other.quantity = (other.quantity - quantity).max(other.filled);
                        if other.remaining() <= 1e-9 {
                            other.status = "Cancelled".to_string();
                        }
                    }
                    _ => continue,
                }
                self.report(member);
            }
        }
        // A filled bracket parent releases its children.
        if order.status == "Filled" {
            for child in 0..self.orders.len() {
                let held = &self.orders[child];
                if held.client_id == order.client_id
                    && held.parent_id == order.order_id
                    && held.status == "PreSubmitted"
                {
                    self.orders[child].status = "Submitted".to_string();
                    self.report(child);
                }
            }
        }
    }

    /// Cancels the order at `index` and the rest of its OCA group, reporting each.
    fn cancel_group(&mut self, index: usize) {
        let order = self.orders[index].clone();
        self.orders[index].status = "Cancelled".to_string();
        if order.oca_group.is_empty() {
            return;
        }
        for member in 0..self.orders.len() {
            let other = &self.orders[member];
            if member != index
                && other.client_id == order.client_id
                && other.oca_group == order.oca_group
                && other.transmitted
                && other.working()
            {
                self.orders[member].status = "Cancelled".to_string();
                self.report(member);
            }
        }
    }

    fn choose_fate(&mut self, order_id: i32) -> Fate {
        if let Some(fate) = self.script.forced.get(&order_id) {
            return *fate;
        }
        FATES[self.prng.weighted(&self.script.fates)]
    }

    fn place(&mut self, client_id: i32, request: &Fields) {
        let (mut order, _) = BookOrder::decode(client_id, request);
        let what_if = request.message(3).flag(65);
        self.received
            .push(Received::Place(Box::new(order.clone()), what_if));
        if refused_last_trade_date(&request.message(2)) {
            let notice = error_frame(i64::from(order.order_id), 10372, REFUSED_LAST_TRADE_DATE);
            self.send(client_id, vec![notice]);
            return;
        }
        if what_if {
            let reject = self.prng.chance(self.script.what_if_reject_per_mille, 1000);
            let state = if reject {
                Pb::default()
                    .str(1, "PreSubmitted")
                    .str(26, "Order would exceed the account's buying power")
            } else {
                Pb::default()
                    .str(1, "PreSubmitted")
                    .double(11, 1.0 + self.prng.below(100) as f64 / 100.0)
                    .double(12, 1.0)
                    .double(13, if self.prng.coin() { f64::MAX } else { 2.5 })
                    .str(14, "USD")
                    .double(5, 1_000.0)
                    .double(8, 5_000.0)
                    .double(6, 500.0)
                    .double(9, 2_500.0)
                    .double(10, 25_000.0)
                    .str(15, "USD")
                    .opt_str(
                        28,
                        if self.prng.coin() {
                            "Note: price is far from market"
                        } else {
                            ""
                        },
                    )
            };
            let instrument = self.instrument(order.conid);
            let mut echo = order.order_message(true);
            echo = echo.flag(65, true);
            let reply = frame(
                5,
                Pb::default()
                    .int(1, i64::from(order.order_id))
                    .msg(2, instrument.contract())
                    .msg(3, echo)
                    .msg(4, state),
            );
            self.send(client_id, vec![reply]);
            return;
        }
        if let Some(existing) = self.index(client_id, order.order_id)
            && self.orders[existing].working()
        {
            // A modification keeps the identity and status.
            let status = self.orders[existing].status.clone();
            let perm_id = self.orders[existing].perm_id;
            order.status = status;
            order.perm_id = perm_id;
            order.transmitted = true;
            self.orders[existing] = order;
            self.report(existing);
            return;
        }
        self.next_perm_id += 1;
        order.perm_id = self.next_perm_id;
        self.next_order_id = self.next_order_id.max(order.order_id + 1);
        order.status = "PreSubmitted".to_string();
        let transmit = order.transmit;
        let parent_id = order.parent_id;
        self.orders.push(order);
        if !transmit {
            return;
        }
        // The last order of a bracket transmits its parent and siblings with it.
        let index = self.orders.len() - 1;
        let mut group = Vec::new();
        if parent_id > 0
            && let Some(parent) = self.index(client_id, parent_id)
            && !self.orders[parent].transmitted
        {
            group.push(parent);
            for sibling in 0..index {
                let other = &self.orders[sibling];
                if other.client_id == client_id
                    && other.parent_id == parent_id
                    && !other.transmitted
                {
                    group.push(sibling);
                }
            }
        }
        group.push(index);
        for member in &group {
            self.orders[*member].transmitted = true;
        }
        // Children settle first, so a filled parent releases children that already
        // have their own state.
        let parent = group[0];
        let parent_fate = self.choose_fate(self.orders[parent].order_id);
        for child in group.into_iter().skip(1) {
            let fate = self.choose_fate(self.orders[child].order_id);
            self.apply_fate(child, fate, Some(parent_fate));
        }
        self.apply_fate(parent, parent_fate, None);
    }

    /// Applies a fate to a newly transmitted order and sends what IBKR would say.
    fn apply_fate(&mut self, index: usize, mut fate: Fate, parent: Option<Fate>) -> Fate {
        let order_id = self.orders[index].order_id;
        let client_id = self.orders[index].client_id;
        if let Some(parent) = parent {
            match parent {
                // A rejected or dead parent takes its children with it.
                Fate::Reject | Fate::Inactive => {
                    self.orders[index].status = "Cancelled".to_string();
                    self.report(index);
                    return Fate::Reject;
                }
                Fate::Silent => return Fate::Silent,
                // A child does not fill on its own here.
                _ if matches!(fate, Fate::Fill | Fate::Partial) => fate = Fate::Rest,
                _ => {}
            }
        }
        let held_child = parent.is_some_and(|parent| parent != Fate::Fill);
        match fate {
            Fate::Rest => {
                self.orders[index].status = if held_child || self.prng.coin() {
                    "PreSubmitted".to_string()
                } else {
                    "Submitted".to_string()
                };
                self.report(index);
            }
            Fate::Hold => {
                self.orders[index].status = "PreSubmitted".to_string();
                let notice = error_frame(
                    i64::from(order_id),
                    399,
                    "Order Message:\nBUY 1 AAPL NASDAQ.NMS\nWarning: your order will not be placed at the exchange until 2026-11-30 09:30:00 US/Eastern",
                );
                let mut frames = vec![notice];
                if self.prng.coin() {
                    frames.extend(self.reports(index));
                }
                self.send(client_id, frames);
            }
            Fate::Fill => {
                let quantity = self.orders[index].remaining();
                if quantity <= 0.0 {
                    // A cash-sized order: IBKR picks the quantity.
                    self.orders[index].quantity = 1.0;
                }
                let quantity = self.orders[index].remaining();
                self.fill(index, quantity);
            }
            Fate::Partial => {
                if self.orders[index].quantity <= 0.0 {
                    self.orders[index].quantity = 2.0;
                }
                let half = (self.orders[index].quantity / 2.0).floor().max(1.0);
                if half >= self.orders[index].quantity {
                    self.orders[index].status = "Submitted".to_string();
                    self.report(index);
                } else {
                    self.fill(index, half);
                }
            }
            Fate::Reject => {
                self.orders[index].status = "Cancelled".to_string();
                let notice = error_frame(
                    i64::from(order_id),
                    201,
                    "Order rejected - reason:The order would exceed the simulated limit",
                );
                let mut frames = vec![notice];
                if self.prng.coin() {
                    frames.push(Self::status_frame(&self.orders[index]));
                }
                self.send(client_id, frames);
            }
            Fate::Silent => {
                self.orders[index].status = "Submitted".to_string();
            }
            Fate::Inactive => {
                self.orders[index].status = "Inactive".to_string();
                self.report(index);
            }
            Fate::Pending => {
                self.orders[index].status = "PendingSubmit".to_string();
                let first = Self::status_frame(&self.orders[index]);
                self.orders[index].status = "Submitted".to_string();
                let mut frames = vec![first];
                if self.prng.coin() {
                    frames.extend(self.reports(index));
                }
                self.send(client_id, frames);
            }
        }
        fate
    }

    fn cancel(&mut self, client_id: i32, order_id: i32) {
        self.received.push(Received::Cancel(client_id, order_id));
        let Some(index) = self
            .index(client_id, order_id)
            .filter(|index| self.orders[*index].transmitted && self.orders[*index].working())
        else {
            let notice = error_frame(
                i64::from(order_id),
                10147,
                &format!("OrderId {order_id} that needs to be cancelled is not found."),
            );
            self.send(client_id, vec![notice]);
            return;
        };
        match CANCEL_FATES[self.prng.weighted(&self.script.cancel_fates)] {
            CancelFate::Confirm => {
                self.cancel_group(index);
                let status = Self::status_frame(&self.orders[index]);
                let notice = error_frame(i64::from(order_id), 202, "Order Canceled - reason:");
                let frames = match self.prng.below(4) {
                    0 => vec![status],
                    1 => vec![notice],
                    2 => vec![notice, status],
                    _ => vec![status, notice],
                };
                self.send(client_id, frames);
            }
            CancelFate::FilledFirst => {
                let remaining = self.orders[index].remaining();
                self.fill(index, remaining);
            }
            CancelFate::Refuse => {
                let notice = error_frame(
                    i64::from(order_id),
                    10148,
                    &format!(
                        "OrderId {order_id} that needs to be cancelled cannot be cancelled, state: Submitted."
                    ),
                );
                self.send(client_id, vec![notice]);
            }
            CancelFate::Silent => self.cancel_group(index),
        }
    }

    fn snapshot_silent(&mut self) -> bool {
        self.prng
            .chance(self.script.snapshot_silence_per_mille, 1000)
    }

    fn handle(&mut self, client_id: i32, message_id: i32, body: &[u8]) {
        let request = pb::decode(body);
        match message_id {
            3 => self.place(client_id, &request),
            4 => self.cancel(client_id, request.int(1).unwrap_or_default() as i32),
            // reqOpenOrders and reqAllOpenOrders
            5 | 16 => {
                self.received.push(Received::Other(message_id));
                if self.snapshot_silent() {
                    return;
                }
                let indices: Vec<usize> = (0..self.orders.len())
                    .filter(|index| {
                        let order = &self.orders[*index];
                        order.transmitted
                            && order.working()
                            && (message_id == 16 || order.client_id == client_id)
                    })
                    .collect();
                let mut frames = Vec::new();
                for index in indices {
                    frames.push(self.open_order_frame(&self.orders[index].clone()));
                    if self.prng.chance(self.script.duplicate_per_mille, 1000) {
                        frames.push(self.open_order_frame(&self.orders[index].clone()));
                    }
                }
                frames.push(frame(53, Pb::default()));
                self.send(client_id, frames);
            }
            // reqCompletedOrders
            99 => {
                self.received.push(Received::Other(message_id));
                if self.snapshot_silent() {
                    return;
                }
                let mut frames = Vec::new();
                for order in self.orders.iter().filter(|order| {
                    order.transmitted && !order.working() && !order.status.is_empty()
                }) {
                    let instrument = self.instrument(order.conid);
                    let completed_status = match order.status.as_str() {
                        "Inactive" => "Rejected by the simulated exchange",
                        "Cancelled" if order.filled <= 0.0 => "Cancelled by Trader",
                        _ => "",
                    };
                    frames.push(frame(
                        101,
                        Pb::default()
                            .msg(1, instrument.contract())
                            .msg(2, order.order_message(false))
                            .msg(
                                3,
                                Pb::default()
                                    .str(1, &order.status)
                                    .opt_str(30, completed_status),
                            ),
                    ));
                }
                frames.push(frame(102, Pb::default()));
                self.send(client_id, frames);
            }
            // reqPositions
            61 => {
                self.received.push(Received::Other(message_id));
                if self.snapshot_silent() {
                    return;
                }
                let mut frames = Vec::new();
                for position in self.positions.clone() {
                    let instrument = self.instrument(position.conid);
                    frames.push(frame(
                        61,
                        Pb::default()
                            .str(1, &position.account)
                            .msg(2, instrument.contract())
                            .str(3, &format_decimal(position.size))
                            .double(4, position.average_cost),
                    ));
                }
                frames.push(frame(62, Pb::default()));
                self.send(client_id, frames);
            }
            // reqExecutions
            7 => {
                self.received.push(Received::Other(message_id));
                let request_id = request.int(1).unwrap_or_default();
                if self.snapshot_silent() {
                    return;
                }
                let account = request.message(2).text(2);
                let mut frames = Vec::new();
                for (number, execution) in self.executions.iter().enumerate() {
                    if !account.is_empty() && execution.account != account {
                        continue;
                    }
                    let instrument = self.instrument(execution.conid);
                    frames.push(frame(
                        11,
                        Pb::default()
                            .int(1, request_id)
                            .msg(2, instrument.contract())
                            .msg(
                                3,
                                Pb::default()
                                    .int(1, i64::from(execution.order_id))
                                    .str(2, &format!("0000e0d5.{number:08x}.01.01"))
                                    .str(3, "20261127 10:00:00 America/New_York")
                                    .str(4, &execution.account)
                                    .str(5, "NASDAQ")
                                    .str(6, "BOT")
                                    .str(7, &format_decimal(execution.shares))
                                    .double(8, 100.0)
                                    .int(9, execution.perm_id)
                                    .int(10, i64::from(execution.client_id))
                                    .str(12, &format_decimal(execution.shares))
                                    .double(13, 100.0)
                                    .opt_str(14, &execution.order_ref),
                            ),
                    ));
                }
                frames.push(frame(55, Pb::default().int(1, request_id)));
                self.send(client_id, frames);
            }
            // reqIds
            8 => {
                self.received.push(Received::Other(message_id));
                let next = self.next_order_id;
                self.send(
                    client_id,
                    vec![frame(9, Pb::default().int(1, i64::from(next)))],
                );
            }
            // reqManagedAccts
            17 => {
                self.received.push(Received::Other(message_id));
                self.account_requests += 1;
                if self.script.account_answers == 0 {
                    return;
                }
                self.script.account_answers -= 1;
                let accounts = self.script.accounts.join(",");
                let mut frames = Vec::new();
                if self.script.upgrade_notice {
                    frames.push(error_frame(
                        -1,
                        2172,
                        "The version of the application you are running, 1045.1, needs to be upgraded.",
                    ));
                }
                frames.push(frame(15, Pb::default().str(1, &accounts)));
                self.send(client_id, frames);
            }
            // reqContractData
            9 => {
                self.received.push(Received::Other(message_id));
                self.contract_data(client_id, &request);
            }
            // reqMarketDataType
            59 => {
                self.received.push(Received::Other(message_id));
                self.modes
                    .insert(client_id, request.int(1).unwrap_or_default());
            }
            // reqMktData
            1 => self.market_data(client_id, &request),
            // reqMarketRule
            91 => {
                self.received.push(Received::Other(message_id));
                let rule_id = request.int(1).unwrap_or_default() as i32;
                let Some(increments) = self.market_rules.get(&rule_id).cloned() else {
                    return;
                };
                let mut rule = Pb::default().int(1, i64::from(rule_id));
                for (low_edge, increment) in increments {
                    rule = rule.msg(2, Pb::default().double(1, low_edge).double(2, increment));
                }
                self.send(client_id, vec![frame(93, rule)]);
            }
            // reqSecDefOptParams
            78 => {
                self.received.push(Received::Other(message_id));
                let request_id = request.int(1).unwrap_or_default();
                let underlying = request.int(5).unwrap_or_default() as i32;
                let mut frames = Vec::new();
                for params in self
                    .option_params
                    .get(&underlying)
                    .cloned()
                    .unwrap_or_default()
                {
                    let mut row = Pb::default()
                        .int(1, request_id)
                        .str(2, &params.exchange)
                        .int(3, i64::from(underlying))
                        .str(4, &params.trading_class)
                        .str(5, &params.multiplier);
                    for expiry in &params.expirations {
                        row = row.str(6, expiry);
                    }
                    for strike in &params.strikes {
                        row = row.double(7, *strike);
                    }
                    frames.push(frame(75, row));
                }
                frames.push(frame(76, Pb::default().int(1, request_id)));
                self.send(client_id, frames);
            }
            // reqAccountSummary
            62 => {
                self.received.push(Received::Other(message_id));
                let request_id = request.int(1).unwrap_or_default();
                let mut frames = Vec::new();
                for (account, tag, value, currency) in self.summary.clone() {
                    frames.push(frame(
                        63,
                        Pb::default()
                            .int(1, request_id)
                            .str(2, &account)
                            .str(3, &tag)
                            .str(4, &value)
                            .str(5, &currency),
                    ));
                }
                if self.summary_end {
                    frames.push(frame(64, Pb::default().int(1, request_id)));
                }
                self.send(client_id, frames);
            }
            // reqHistoricalData
            20 => {
                self.received.push(Received::Other(message_id));
                let request_id = request.int(1).unwrap_or_default();
                if self.history_silent {
                    return;
                }
                if let Some((code, message)) = self.history_error.clone() {
                    self.send(client_id, vec![error_frame(request_id, code, &message)]);
                    return;
                }
                let bar = |(seconds, close): (i64, f64)| {
                    Pb::default()
                        .str(1, &seconds.to_string())
                        .double(2, close)
                        .double(3, close + 1.0)
                        .double(4, (close - 1.0).max(close / 2.0))
                        .double(5, close)
                        .str(6, "1200")
                        .str(7, &close.to_string())
                        .int(8, 12)
                };
                let mut history = Pb::default().int(1, request_id);
                for entry in self.history.clone() {
                    history = history.msg(2, bar(entry));
                }
                let mut frames = vec![
                    frame(17, history),
                    frame(
                        108,
                        Pb::default()
                            .int(1, request_id)
                            .str(2, "20261126-09:30:00")
                            .str(3, "20261127-09:30:00"),
                    ),
                ];
                if request.flag(9) {
                    for entry in self.history_updates.clone() {
                        frames.push(frame(
                            90,
                            Pb::default().int(1, request_id).msg(2, bar(entry)),
                        ));
                    }
                }
                self.send(client_id, frames);
            }
            other => self.received.push(Received::Other(other)),
        }
    }

    fn contract_data(&mut self, client_id: i32, request: &Fields) {
        let request_id = request.int(1).unwrap_or_default();
        let query = request.message(2);
        if self
            .prng
            .chance(self.script.contract_silence_per_mille, 1000)
        {
            return;
        }
        if refused_last_trade_date(&query) {
            let notice = error_frame(request_id, 10372, REFUSED_LAST_TRADE_DATE);
            self.send(client_id, vec![notice]);
            return;
        }
        let conid = query.int(1).unwrap_or_default() as i32;
        let symbol = query.text(2);
        let sec_type = query.string(3).unwrap_or_else(|| "STK".to_string());
        let expiry = query.text(4);
        let strike = query.double(5).unwrap_or_default();
        let right = query.text(6);
        let matches: Vec<Instrument> = self
            .instruments
            .iter()
            .filter(|instrument| {
                if conid > 0 {
                    return instrument.conid == conid && instrument.sec_type == sec_type;
                }
                instrument.symbol == symbol
                    && instrument.sec_type == sec_type
                    && (sec_type != "OPT"
                        || (instrument.expiry == expiry
                            && (instrument.strike - strike).abs() < 1e-9
                            && right
                                .chars()
                                .next()
                                .is_some_and(|first| instrument.right.starts_with(first))))
            })
            .cloned()
            .collect();
        if matches.is_empty() {
            let notice = error_frame(
                request_id,
                200,
                "No security definition has been found for the request",
            );
            self.send(client_id, vec![notice]);
            return;
        }
        let mut frames: Vec<Vec<u8>> = matches
            .iter()
            .map(|instrument| {
                frame(
                    10,
                    Pb::default()
                        .int(1, request_id)
                        .msg(2, instrument.contract())
                        .msg(3, instrument.details()),
                )
            })
            .collect();
        frames.push(frame(52, Pb::default().int(1, request_id)));
        self.send(client_id, frames);
    }

    fn market_data(&mut self, client_id: i32, request: &Fields) {
        let request_id = request.int(1).unwrap_or_default();
        let conid = request.message(2).int(1).unwrap_or_default() as i32;
        let snapshot = request.flag(4);
        let regulatory = request.flag(5);
        self.received.push(Received::MarketData {
            conid,
            mode: self.modes.get(&client_id).copied().unwrap_or(1),
            snapshot,
            regulatory,
            generic: request.text(3),
        });
        if refused_last_trade_date(&request.message(2)) {
            let notice = error_frame(request_id, 10372, REFUSED_LAST_TRADE_DATE);
            self.send(client_id, vec![notice]);
            return;
        }
        let mut frames = Vec::new();
        for tick in self.ticks.get(&conid).cloned().unwrap_or_default() {
            frames.push(match tick {
                Tick::Price(tick_type, price) => frame(
                    1,
                    Pb::default()
                        .int(1, request_id)
                        .int(2, tick_type)
                        .double(3, price)
                        .str(4, "100"),
                ),
                Tick::Size(tick_type, size) => frame(
                    2,
                    Pb::default()
                        .int(1, request_id)
                        .int(2, tick_type)
                        .str(3, &format_decimal(size)),
                ),
                Tick::Text(tick_type, value) => frame(
                    46,
                    Pb::default()
                        .int(1, request_id)
                        .int(2, tick_type)
                        .str(3, &value),
                ),
                Tick::Generic(tick_type, value) => frame(
                    45,
                    Pb::default()
                        .int(1, request_id)
                        .int(2, tick_type)
                        .double(3, value),
                ),
                Tick::Option(tick_type, delta, price) => frame(
                    21,
                    Pb::default()
                        .int(1, request_id)
                        .int(2, tick_type)
                        .int(3, 1)
                        .double(4, 0.3)
                        .opt_double(5, delta)
                        .opt_double(6, price)
                        .double(8, 0.01)
                        .double(9, 0.1)
                        .double(10, -0.05)
                        .double(11, 100.0),
                ),
                Tick::Mode(mode) => frame(58, Pb::default().int(1, request_id).int(2, mode)),
                Tick::Notice(code, message) => error_frame(request_id, code, &message),
                Tick::SnapshotEnd => frame(57, Pb::default().int(1, request_id)),
            });
        }
        self.send(client_id, frames);
    }
}

/// Formats a decimal the way TWS sends quantities.
fn format_decimal(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value}")
    }
}

/// A protobuf reply frame body: message id offset by 200, then the message.
fn frame(message_id: i32, body: Pb) -> Vec<u8> {
    let mut frame = (message_id + 200).to_be_bytes().to_vec();
    frame.extend_from_slice(&body.0);
    frame
}

/// An `ErrorMessage` frame for a request or order id (`-1` for none).
/// Whether IBKR refuses a contract for its last trade date: one sent back with the
/// time and zone IB Gateway reported it with (error 10372).
fn refused_last_trade_date(contract: &Fields) -> bool {
    contract.text(4).contains(char::is_whitespace)
}

const REFUSED_LAST_TRADE_DATE: &str = "Invalid contract last trade date";

pub(crate) fn error_frame(id: i64, code: i64, message: &str) -> Vec<u8> {
    let mut body = Pb::default();
    if id != -1 {
        body = body.int(1, id);
    }
    frame(4, body.int(3, code).str(4, message))
}

/// A running fake Gateway.
#[derive(Clone)]
pub(crate) struct Tws {
    /// Loopback address it listens on.
    pub(crate) address: SocketAddr,
    book: Arc<Mutex<Book>>,
}

impl Tws {
    /// Starts a fake Gateway on an ephemeral loopback port.
    pub(crate) async fn start(prng: &mut Prng, script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the fake Gateway");
        let address = listener.local_addr().expect("fake Gateway address");
        let book = Arc::new(Mutex::new(Book {
            prng: prng.fork(),
            script,
            connections: 0,
            account_requests: 0,
            next_perm_id: 900_000,
            next_order_id: 100,
            orders: Vec::new(),
            positions: Vec::new(),
            executions: Vec::new(),
            instruments: Vec::new(),
            market_rules: BTreeMap::new(),
            ticks: HashMap::new(),
            option_params: HashMap::new(),
            summary: Vec::new(),
            summary_end: true,
            history: Vec::new(),
            history_error: None,
            history_silent: false,
            history_updates: Vec::new(),
            received: Vec::new(),
            modes: HashMap::new(),
            clients: HashMap::new(),
        }));
        let shared = Arc::clone(&book);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let book = Arc::clone(&shared);
                tokio::spawn(async move {
                    let _ = socket.set_nodelay(true);
                    let (reader, writer) = socket.into_split();
                    serve(reader, writer, book).await;
                });
            }
        });
        Self { address, book }
    }

    /// Locks the book to read or change it.
    pub(crate) fn book(&self) -> std::sync::MutexGuard<'_, Book> {
        self.book.lock().expect("fake Gateway book")
    }

    /// Fills part of a working order as if the market traded through it.
    pub(crate) fn market_fill(&self, client_id: i32, order_id: i32, quantity: f64) {
        let mut book = self.book();
        if let Some(index) = book.index(client_id, order_id)
            && book.orders[index].working()
            && book.orders[index].transmitted
        {
            book.fill(index, quantity);
        }
    }
}

async fn read_frame(reader: &mut OwnedReadHalf) -> Option<Vec<u8>> {
    let len = reader.read_u32().await.ok()? as usize;
    let mut frame = vec![0; len];
    reader.read_exact(&mut frame).await.ok()?;
    Some(frame)
}

async fn write_frame(writer: &mut OwnedWriteHalf, frame: &[u8]) -> bool {
    writer.write_u32(frame.len() as u32).await.is_ok() && writer.write_all(frame).await.is_ok()
}

/// Serves one client connection: handshake, then requests until it hangs up.
async fn serve(mut reader: OwnedReadHalf, mut writer: OwnedWriteHalf, book: Arc<Mutex<Book>>) {
    let mut prefix = [0_u8; 4];
    if reader.read_exact(&mut prefix).await.is_err() || &prefix != b"API\0" {
        return;
    }
    if read_frame(&mut reader).await.is_none() {
        return;
    }
    if !write_frame(
        &mut writer,
        b"225\x0020261127 09:30:00 America/New_York\x00",
    )
    .await
    {
        return;
    }
    let Some(start_api) = read_frame(&mut reader).await else {
        return;
    };
    let client_id = pb::decode(&start_api[4..]).int(1).unwrap_or_default() as i32;
    let (queue, mut outbound) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    let (connection, next_order_id, accounts) = {
        let mut book = book.lock().expect("fake Gateway book");
        book.connections += 1;
        let connection = book.connections;
        book.clients.insert(client_id, (connection, queue.clone()));
        (
            connection,
            book.next_order_id,
            book.script.accounts.join(","),
        )
    };
    let _ = queue.send((
        Instant::now(),
        frame(9, Pb::default().int(1, i64::from(next_order_id))),
    ));
    let _ = queue.send((Instant::now(), frame(15, Pb::default().str(1, &accounts))));
    drop(queue);
    let writer_task = tokio::spawn(async move {
        let mut pending: Vec<(Instant, u64, Vec<u8>)> = Vec::new();
        let mut sequence = 0_u64;
        let mut open = true;
        loop {
            pending.sort_by_key(|(release, sequence, _)| (*release, *sequence));
            let next = pending.first().map(|(release, _, _)| *release);
            tokio::select! {
                item = outbound.recv(), if open => match item {
                    Some((release, frame)) => {
                        sequence += 1;
                        pending.push((release, sequence, frame));
                    }
                    None => open = false,
                },
                () = tokio::time::sleep_until(next.unwrap_or_else(Instant::now)), if next.is_some() => {
                    let now = Instant::now();
                    while pending.first().is_some_and(|(release, _, _)| *release <= now) {
                        let (_, _, frame) = pending.remove(0);
                        if !write_frame(&mut writer, &frame).await {
                            return;
                        }
                    }
                }
                else => return,
            }
        }
    });
    while let Some(frame) = read_frame(&mut reader).await {
        let message_id = i32::from_be_bytes(frame[..4].try_into().expect("message id")) - 200;
        book.lock()
            .expect("fake Gateway book")
            .handle(client_id, message_id, &frame[4..]);
    }
    {
        let mut book = book.lock().expect("fake Gateway book");
        if book
            .clients
            .get(&client_id)
            .is_some_and(|(current, _)| *current == connection)
        {
            book.clients.remove(&client_id);
        }
    }
    writer_task.abort();
}
