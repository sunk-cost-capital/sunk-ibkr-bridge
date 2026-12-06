//! Simulations of account values, configuration and error policies.
//!
//! Summary scenarios feed random account-summary rows (the selected and other accounts;
//! tracked, untracked and `$LEDGER-` prefixed tags; USD and other ledgers' exchange
//! rates; numbers, blanks, infinities and garbage; USD, sterling, pence-quoted sterling
//! and malformed currencies) to the real accumulator and to a reference model kept in a
//! plain list. Every row must report the model's change flag and error, and the USD
//! summary and balance must equal the model's conversion. Stream scenarios add snapshot
//! end markers and provider failures and check where each read stops. A fake-Gateway
//! scenario subscribes to the balance stream, with and without IBKR's end marker.
//!
//! Configuration scenarios build random candidate lists and client ids and check them
//! against the documented loopback and id rules; policy scenarios check every
//! provider failure's classification and each stream's retry decision.

use super::tws::{self, Script, Tws};
use crate::contract::AccountValueSummary;
use crate::gateway::*;
use crate::sim_harness::{Prng, Simulation};
use ibapi::accounts::{AccountSummary, AccountSummaryResult};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::accounts::summary_matches_reference_model",
        summary_matches_reference_model,
    )
    .seeds(1024),
    Simulation::new(
        "gateway::accounts::summary_streams_stop_where_documented",
        summary_streams_stop_where_documented,
    )
    .seeds(512),
    Simulation::new(
        "gateway::accounts::balance_stream_reads_the_initial_snapshot",
        balance_stream_reads_the_initial_snapshot,
    )
    .seeds(48),
    Simulation::new(
        "gateway::accounts::configuration_follows_loopback_rules",
        configuration_follows_loopback_rules,
    )
    .seeds(512),
    Simulation::new(
        "gateway::accounts::failures_are_classified_and_retried_by_policy",
        failures_are_classified_and_retried_by_policy,
    )
    .seeds(256),
];

const ACCOUNT: &str = "DU123456";
const TAGS: [&str; 4] = [
    "NetLiquidation",
    "TotalCashValue",
    "AvailableFunds",
    "GrossPositionValue",
];

/// The reference model: tracked values and the USD ledger rate.
#[derive(Default)]
struct Model {
    values: Vec<(&'static str, f64, String)>,
    rate: Option<f64>,
}

fn model_parse(value: &str) -> Result<Option<f64>, ()> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    match value.parse::<f64>() {
        Ok(amount) if amount.is_finite() => Ok(Some(amount)),
        _ => Err(()),
    }
}

fn model_major(currency: &str) -> Option<(String, f64)> {
    let currency = currency.trim();
    if currency == "GBp" || currency.eq_ignore_ascii_case("GBX") {
        return Some(("GBP".to_string(), 100.0));
    }
    (currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_alphabetic()))
        .then(|| (currency.to_ascii_uppercase(), 1.0))
}

impl Model {
    /// Returns the change flag, or `Err` for a malformed net liquidation.
    fn apply(&mut self, row: &AccountSummary) -> Result<bool, ()> {
        if row.account != ACCOUNT {
            return Ok(false);
        }
        if row.tag == "ExchangeRate" || row.tag == "$LEDGER-ExchangeRate" {
            if !row.currency.trim().eq_ignore_ascii_case("USD") {
                return Ok(false);
            }
            let rate = model_parse(&row.value)
                .ok()
                .flatten()
                .filter(|rate| *rate > 0.0);
            let changed = rate != self.rate;
            self.rate = rate;
            return Ok(changed);
        }
        let Some(tag) = TAGS.iter().copied().find(|tag| *tag == row.tag) else {
            return Ok(false);
        };
        let amount = if tag == "NetLiquidation" {
            model_parse(&row.value)?
        } else {
            model_parse(&row.value).ok().flatten()
        };
        let next = amount.map(|amount| (tag, amount, row.currency.trim().to_string()));
        let index = self.values.iter().position(|(known, _, _)| *known == tag);
        let before = index.map(|index| self.values[index].clone());
        let changed = before != next;
        if let Some(index) = index {
            self.values.remove(index);
        }
        if let Some(next) = next {
            self.values.push(next);
        }
        Ok(changed)
    }

    fn value(&self, tag: &str) -> Option<&(&'static str, f64, String)> {
        self.values.iter().find(|(known, _, _)| *known == tag)
    }

    fn usd_per_unit(&self, currency: &str) -> Option<f64> {
        let (major, minor) = model_major(currency)?;
        let major_rate = if major == "USD" {
            1.0
        } else {
            let base = TAGS.iter().find_map(|tag| self.value(tag))?;
            if model_major(&base.2)?.0 != major {
                return None;
            }
            let rate = self.rate?;
            let inverse = 1.0 / rate;
            if !(rate > 0.0 && inverse.is_finite()) {
                return None;
            }
            inverse
        };
        let rate = major_rate / minor;
        rate.is_finite().then_some(rate)
    }

    fn usd(&self, tag: &str) -> Option<f64> {
        let (_, amount, currency) = self.value(tag)?;
        let usd = amount * self.usd_per_unit(currency)?;
        usd.is_finite().then_some(usd)
    }

    fn summary(&self) -> AccountValueSummary {
        let net = self.value("NetLiquidation");
        AccountValueSummary {
            net_liquidation_usd: self.usd("NetLiquidation"),
            total_cash_usd: self.usd("TotalCashValue"),
            available_funds_usd: self.usd("AvailableFunds"),
            gross_position_value_usd: self.usd("GrossPositionValue"),
            native_currency: net.map(|(_, _, currency)| currency.clone()),
            native_net_liquidation: net.map(|(_, amount, _)| *amount),
            fx_rate_to_usd: net.and_then(|(_, _, currency)| self.usd_per_unit(currency)),
        }
    }
}

fn random_row(prng: &mut Prng) -> AccountSummary {
    let account = if prng.chance(7, 8) {
        ACCOUNT
    } else {
        "DU654321"
    };
    let tag = match prng.below(8) {
        0..=3 => (*prng.pick(&TAGS)).to_string(),
        4 => format!("$LEDGER-{}", prng.pick(&TAGS)),
        5 | 6 => (*prng.pick(&["ExchangeRate", "$LEDGER-ExchangeRate"])).to_string(),
        _ => (*prng.pick(&["CashBalance", "BuyingPower", "NetLiquidationByCurrency"])).to_string(),
    };
    let value = match prng.below(10) {
        0 => String::new(),
        1 => " ".to_string(),
        2 => (*prng.pick(&["inf", "NaN", "garbage", "n/a", "-inf"])).to_string(),
        3 => (*prng.pick(&["0", "-1", "1e-320", "0.8", "1.25"])).to_string(),
        _ => format!("{:.2}", prng.range_f64(-5_000.0, 50_000.0)),
    };
    let currency = (*prng.pick(&[
        "USD", "USD", "usd", "GBP", "GBp", "GBX", "gbx", " gbp ", "EUR", "BASE", "", "U$D",
    ]))
    .to_string();
    AccountSummary {
        account: account.to_string(),
        tag,
        value,
        currency,
    }
}

fn assert_summary(actual: &AccountValueSummary, expected: &AccountValueSummary) {
    let same = |left: Option<f64>, right: Option<f64>| match (left, right) {
        (Some(left), Some(right)) => left.to_bits() == right.to_bits(),
        (None, None) => true,
        _ => false,
    };
    assert!(
        same(actual.net_liquidation_usd, expected.net_liquidation_usd)
            && same(actual.total_cash_usd, expected.total_cash_usd)
            && same(actual.available_funds_usd, expected.available_funds_usd)
            && same(
                actual.gross_position_value_usd,
                expected.gross_position_value_usd
            )
            && same(
                actual.native_net_liquidation,
                expected.native_net_liquidation
            )
            && same(actual.fx_rate_to_usd, expected.fx_rate_to_usd)
            && actual.native_currency == expected.native_currency,
        "summary {actual:?} but the model says {expected:?}"
    );
}

fn summary_matches_reference_model(prng: &mut Prng) {
    let mut state = AccountSummaryState::default();
    let mut model = Model::default();
    for _ in 0..prng.between(1, 30) {
        let row = random_row(prng);
        let applied = state.apply(&row, ACCOUNT);
        let expected = model.apply(&row);
        match (&applied, expected) {
            (Ok(changed), Ok(expected)) => assert_eq!(*changed, expected, "{row:?}"),
            (Err(GatewayError::Contract(message)), Err(())) => {
                assert!(message.contains("NetLiquidation"), "{message}");
            }
            _ => panic!("{row:?}: {applied:?} but the model says {expected:?}"),
        }
        let summary = state.summary();
        assert_summary(&summary, &model.summary());
        assert_eq!(
            state.has_net_liquidation(),
            model.value("NetLiquidation").is_some()
        );
        match state.balance(ACCOUNT) {
            Ok(balance) => {
                assert_eq!(balance.account_ref, ACCOUNT);
                assert_eq!(Some(balance.balance_usd), model.usd("NetLiquidation"));
                assert_summary(&balance.summary, &model.summary());
            }
            Err(GatewayError::Unavailable(message)) => {
                assert_eq!(model.usd("NetLiquidation"), None);
                match model.value("NetLiquidation") {
                    Some((_, _, currency)) => assert_eq!(
                        message,
                        format!(
                            "IBKR reported net liquidation in {currency} without a USD exchange rate"
                        )
                    ),
                    None => assert_eq!(
                        message,
                        "IBKR did not report net liquidation for the account"
                    ),
                }
            }
            Err(error) => panic!("unexpected balance error {error}"),
        }
    }
    // The conversion helpers on their own.
    let rate = *prng.pick(&[0.8, 0.0, -1.0, 1e-320, 1.0, f64::INFINITY, f64::NAN]);
    let expected = (rate > 0.0 && (1.0 / rate).is_finite()).then(|| 1.0 / rate);
    assert_eq!(usd_per_base_unit(rate), expected);
    let currency = *prng.pick(&[
        "USD", " gbp ", "GBp", "GBX", "gbx", "BASE", "", "U$D", "EUR",
    ]);
    assert_eq!(currency_major_unit(currency), model_major(currency));
    for tag in ACCOUNT_SUMMARY_VALUE_TAGS {
        assert!(ACCOUNT_SUMMARY_REQUEST_TAGS.contains(&tag));
    }
    assert_eq!(ACCOUNT_SUMMARY_REQUEST_TAGS.last(), Some(&USD_LEDGER_TAG));
    assert_eq!(ledger_tag_name("$LEDGER-ExchangeRate"), "ExchangeRate");
    assert_eq!(ledger_tag_name("NetLiquidation"), "NetLiquidation");
}

type SummaryItem = Result<AccountSummaryResult, ibapi::Error>;

fn summary_streams_stop_where_documented(prng: &mut Prng) {
    let mut items: Vec<SummaryItem> = Vec::new();
    for _ in 0..prng.below(12) {
        items.push(match prng.below(10) {
            0 | 1 => Ok(AccountSummaryResult::End),
            2 => Err(ibapi::Error::Notice(ibapi::Notice {
                request_id: None,
                code: 322,
                message: "Maximum number of account summary requests exceeded".to_string(),
                error_time: None,
                advanced_order_reject_json: String::new(),
            })),
            _ => Ok(AccountSummaryResult::Summary(random_row(prng))),
        });
    }
    let snapshot_first = prng.coin();
    let mut model = Model::default();
    // The model walks the same items the documented way.
    let mut walk =
        |items: &[SummaryItem], start: usize, until_end: bool| -> (usize, Result<bool, ()>) {
            let mut index = start;
            while index < items.len() {
                let item = &items[index];
                index += 1;
                match item {
                    Err(_) => return (index, Err(())),
                    Ok(AccountSummaryResult::End) if until_end => return (index, Ok(true)),
                    Ok(AccountSummaryResult::End) => {}
                    Ok(AccountSummaryResult::Summary(row)) => match model.apply(row) {
                        Err(()) => return (index, Err(())),
                        Ok(true) if !until_end => return (index, Ok(true)),
                        Ok(_) => {}
                    },
                }
            }
            (index, Ok(false))
        };
    let mut expected = Vec::new();
    let mut position = 0;
    let mut until_end = snapshot_first;
    while position < items.len() {
        let (next, result) = walk(&items, position, until_end);
        expected.push(result);
        position = next;
        until_end = false;
        if result.is_err() {
            break;
        }
    }
    let actual = tws::run_local(|| async {
        let mut stream = futures::stream::iter(items);
        let mut state = AccountSummaryState::default();
        let mut results = Vec::new();
        let mut until_end = snapshot_first;
        for _ in 0..expected.len() {
            let result = if until_end {
                apply_until_snapshot_end(&mut stream, &mut state, ACCOUNT).await
            } else {
                apply_until_account_change(&mut stream, &mut state, ACCOUNT).await
            };
            until_end = false;
            let failed = result.is_err();
            results.push(result.map_err(|_| ()));
            if failed {
                break;
            }
        }
        results
    });
    assert_eq!(actual, expected);
}

fn balance_stream_reads_the_initial_snapshot(prng: &mut Prng) {
    let accounts: &[&str] = if prng.chance(1, 4) {
        &[ACCOUNT, "DU654321"]
    } else {
        &[ACCOUNT]
    };
    let rows: Vec<AccountSummary> = (0..prng.below(8)).map(|_| random_row(prng)).collect();
    let end = prng.chance(3, 4);
    let requested = if prng.chance(3, 4) {
        Some(ACCOUNT.to_string())
    } else {
        None
    };
    let mut model = Model::default();
    let mut malformed = false;
    for row in &rows {
        if model.apply(row).is_err() {
            malformed = true;
            break;
        }
    }
    tws::run(|| async {
        let fake = Tws::start(prng, Script::calm(accounts)).await;
        {
            let mut book = fake.book();
            book.summary = rows
                .iter()
                .map(|row| {
                    (
                        row.account.clone(),
                        row.tag.clone(),
                        row.value.clone(),
                        row.currency.clone(),
                    )
                })
                .collect();
            book.summary_end = end;
        }
        let gateway =
            Gateway::new(GatewayConfig::new(vec![fake.address], 17_654).unwrap()).unwrap();
        let subscription = tws::drive(gateway.account_balance_stream(requested.clone())).await;
        let mut subscription = match subscription {
            Ok(subscription) => {
                assert!(requested.is_some() || accounts.len() == 1);
                subscription
            }
            Err(GatewayError::Input(_)) => {
                assert!(requested.is_none() && accounts.len() > 1);
                return;
            }
            Err(error) => panic!("unexpected setup error {error}"),
        };
        let first = tws::drive(subscription.next())
            .await
            .expect("an initial update");
        match first {
            Ok(balance) => {
                assert!(!malformed);
                assert_eq!(Some(balance.balance_usd), model.usd("NetLiquidation"));
            }
            Err(GatewayError::Contract(_)) => assert!(malformed),
            Err(GatewayError::Unavailable(message)) => {
                assert!(!malformed);
                assert!(
                    model.usd("NetLiquidation").is_none(),
                    "{message} with {:?}",
                    model.summary()
                );
                if !end && model.value("NetLiquidation").is_none() {
                    assert_eq!(message, "IBKR initial account summary timed out");
                }
            }
            Err(error) => panic!("unexpected stream error {error}"),
        }
        tws::drive(subscription.cancel()).await;
        tws::pass(Duration::from_millis(100)).await;
        assert!(
            fake.book().received.contains(&tws::Received::Other(63)),
            "the summary was cancelled"
        );
    });
}

fn configuration_follows_loopback_rules(prng: &mut Prng) {
    let candidates = [
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4002),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 7497),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)), 4002),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 4001),
        SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 4002),
    ];
    let addresses: Vec<SocketAddr> = (0..prng.below(4))
        .map(|_| *prng.pick(&candidates))
        .collect();
    let client_id = *prng.pick(&[
        0,
        -1,
        1,
        17_654,
        i32::MAX,
        i32::MAX - 100,
        i32::MAX - 99,
        DEFAULT_DESKTOP_CLIENT_ID,
    ]);
    let valid = !addresses.is_empty()
        && client_id > 0
        && client_id <= i32::MAX - 100
        && addresses
            .iter()
            .all(|address| matches!(address.ip(), IpAddr::V4(ip) if ip.is_loopback()));
    match GatewayConfig::new(addresses.clone(), client_id) {
        Ok(config) => {
            assert!(valid);
            assert_eq!(config.addresses(), addresses.as_slice());
            assert_eq!(config.client_id(), client_id);
            assert_eq!(config.detection_client_id(), client_id + 100);
            let key = config.registry_key();
            assert!(key.starts_with(&format!("{client_id}@")));
            assert_eq!(key.matches(',').count(), addresses.len() - 1);
            assert!(Gateway::new(config).is_ok());
        }
        Err(GatewayError::Configuration(message)) => {
            assert!(!valid, "{message}");
        }
        Err(error) => panic!("unexpected error {error}"),
    }
    if client_id > 0 && client_id <= i32::MAX - 100 {
        let standard = GatewayConfig::standard(client_id).unwrap();
        assert_eq!(
            standard
                .addresses()
                .iter()
                .map(SocketAddr::port)
                .collect::<Vec<_>>(),
            [4002, 4001],
            "paper first"
        );
    }
    let text = match prng.below(6) {
        0 => format!(" 127.0.0.1:{} ", prng.between(1, 65_535)),
        1 => "localhost:4002".to_string(),
        2 => "[::1]:4002".to_string(),
        3 => "10.0.0.1:4002".to_string(),
        4 => "127.0.0.1".to_string(),
        _ => format!("127.0.{}.1:4001", prng.below(256)),
    };
    let parsed = text.trim().parse::<SocketAddr>().ok();
    let expected =
        parsed.filter(|address| matches!(address.ip(), IpAddr::V4(ip) if ip.is_loopback()));
    match parse_gateway_address(&text) {
        Ok(address) => assert_eq!(Some(address), expected),
        Err(GatewayError::Configuration(_)) => assert_eq!(expected, None, "{text}"),
        Err(error) => panic!("unexpected error {error}"),
    }
    let gateway = Gateway::new(GatewayConfig::standard(17_654).unwrap()).unwrap();
    assert!(format!("{gateway:?}").starts_with("Gateway"));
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

fn failures_are_classified_and_retried_by_policy(prng: &mut Prng) {
    let transport = prng.coin();
    let error = if transport {
        match prng.below(7) {
            0 => ibapi::Error::Io(std::io::Error::other("broken pipe")),
            1 => ibapi::Error::ConnectionFailed,
            2 => ibapi::Error::ConnectionRejected("busy".to_string()),
            3 => ibapi::Error::ConnectionReset,
            4 => ibapi::Error::Shutdown,
            5 => ibapi::Error::EndOfStream,
            _ => ibapi::Error::UnexpectedEndOfStream,
        }
    } else {
        match prng.below(5) {
            0 => ibapi::Error::Notice(notice(200, "No security definition has been found")),
            1 => ibapi::Error::Notice(notice(
                162,
                "Historical Market Data Service error message:HMDS query returned no data: SPY",
            )),
            2 => ibapi::Error::Notice(notice(162, "Historical data request pacing violation")),
            3 => ibapi::Error::Simple("refused".to_string()),
            _ => ibapi::Error::Timeout,
        }
    };
    let text = error.to_string();
    let no_security = matches!(&error, ibapi::Error::Notice(notice) if notice.code == 200);
    let empty_history = matches!(&error, ibapi::Error::Notice(notice) if notice.code == 162 && notice.message.contains("HMDS query returned no data"));
    assert_eq!(is_empty_historical_data_error(&error), empty_history);
    let classified = if prng.coin() {
        provider_error("market data", error)
    } else {
        contract_lookup_error("market data", error)
    };
    match &classified {
        GatewayError::Unavailable(message) => {
            assert!(transport);
            assert_eq!(message, &format!("IBKR market data failed: {text}"));
        }
        GatewayError::Contract(message) => {
            assert!(no_security);
            assert!(message.contains(&text));
        }
        GatewayError::Provider(message) => {
            assert!(!transport);
            assert!(message.contains(&text));
        }
        other => panic!("unexpected classification {other}"),
    }
    assert!(!classified.to_string().is_empty());
    let errors = [
        GatewayError::Input("bad".to_string()),
        GatewayError::Configuration("bad".to_string()),
        GatewayError::Unavailable("down".to_string()),
        GatewayError::Provider("refused".to_string()),
        GatewayError::Contract("unknown".to_string()),
    ];
    let error = prng.pick(&errors);
    let known_conid = prng.coin();
    let quote = should_retry_stock_quote(error, known_conid);
    match error {
        GatewayError::Input(_) => assert!(!quote),
        GatewayError::Contract(_) => assert_eq!(quote, known_conid),
        _ => assert!(quote),
    }
    assert_eq!(should_retry_candle_stream(error, known_conid), quote);
    assert_eq!(
        should_retry_account_balance(error),
        !matches!(
            error,
            GatewayError::Input(_) | GatewayError::Configuration(_)
        )
    );
    let backoff = Duration::from_millis(prng.below(120_000));
    let delay = candle_stream_retry_delay(error, backoff);
    if matches!(error, GatewayError::Provider(_) | GatewayError::Contract(_)) {
        assert_eq!(delay, backoff.max(CANDLE_STREAM_REJECTED_RETRY_DELAY));
    } else {
        assert_eq!(delay, backoff);
    }
    // Account selection: one account is implicit, several need a choice.
    let accounts: Vec<String> = (0..prng.between(1, 3))
        .map(|index| format!("DU00000{index}"))
        .collect();
    let requested = *prng.pick(&[
        None,
        Some(""),
        Some(" DU000000 "),
        Some("DU000001"),
        Some("DU999999"),
    ]);
    let wanted = requested.map(str::trim).filter(|value| !value.is_empty());
    let selected = select_account(&accounts, requested);
    match wanted {
        Some(wanted) if accounts.iter().any(|account| account == wanted) => {
            assert_eq!(selected.unwrap(), wanted);
            assert!(account_matches(&accounts, requested));
        }
        Some(_) => {
            assert!(
                matches!(selected, Err(GatewayError::Input(message)) if message == "configured account is not returned by IBKR")
            );
            assert!(!account_matches(&accounts, requested));
        }
        None if accounts.len() == 1 => assert_eq!(selected.unwrap(), accounts[0]),
        None => assert!(
            matches!(selected, Err(GatewayError::Input(message)) if message == "select one of the accounts returned by IBKR")
        ),
    }
    if wanted.is_none() {
        assert!(account_matches(&accounts, requested));
    }
    // Connection drops: no client or a disconnected one, or a replaced live one.
    let state = |prng: &mut Prng| -> Option<(u64, bool)> {
        prng.chance(3, 4).then(|| (prng.below(3), prng.coin()))
    };
    let before = state(prng);
    let after = state(prng);
    let dropped = match after {
        None | Some((_, false)) => true,
        Some((generation, true)) => {
            before.is_some_and(|(previous, connected)| connected && previous != generation)
        }
    };
    assert_eq!(connection_dropped(before, after), dropped);
}
