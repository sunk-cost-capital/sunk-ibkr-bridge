//! Simulations of the bridge's request authentication.
//!
//! Configuration scenarios offer random tokens and origin lists (paths, queries,
//! fragments, credentials, other schemes, unparsable text, default ports, mixed case) and
//! check acceptance and normalization against the URL rules, with the token never shown.
//!
//! Request scenarios build signed POST and WebSocket requests from an independent
//! rendering of the canonical string and inject one or more defects: missing or
//! non-loopback hosts, foreign origins, other protocol versions, missing, stale, future or
//! malformed timestamps, malformed nonces, bad or non-hex signatures, ambiguous or missing
//! subprotocol values, and replayed nonces (in either case). The real validator must
//! return exactly the first error in the documented check order, accept every clean
//! request once, and explain version mismatches by the side that must update.

use super::{
    HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP, HEADER_VERSION, SecurityConfig,
    SecurityError, SecurityState, WEBSOCKET_PROTOCOL, protocol_version_mismatch_message,
    websocket_protocol_version,
};
use crate::contract::PROTOCOL_VERSION;
use crate::sim_harness::{Prng, Simulation};
use axum::http::{HeaderMap, HeaderValue, Uri};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "security::configuration_accepts_only_origins",
        configuration_accepts_only_origins,
    )
    .seeds(256),
    Simulation::new(
        "security::requests_fail_at_the_first_modelled_check",
        requests_fail_at_the_first_modelled_check,
    )
    .seeds(256),
    Simulation::new(
        "security::protocol_versions_name_the_side_to_update",
        protocol_versions_name_the_side_to_update,
    )
    .seeds(64),
];

pub(crate) const TOKEN: &str = "0123456789abcdef0123456789abcdef-sim";

fn configuration_accepts_only_origins(prng: &mut Prng) {
    let token: String = "t".repeat(prng.between(28, 40) as usize);
    let mut origins = Vec::new();
    let mut valid = token.len() >= 32;
    let mut normalized = Vec::new();
    for _ in 0..prng.between(0, 3) {
        let host = *prng.pick(&["sunkcostcapital.com", "App.Example", "localhost"]);
        let (text, ok, origin) = match prng.below(9) {
            0 => (format!("https://{host}/path"), false, None),
            1 => (format!("https://{host}?q=1"), false, None),
            2 => (format!("https://{host}#frag"), false, None),
            3 => (format!("https://user:pw@{host}"), false, None),
            4 => (format!("ftp://{host}"), false, None),
            5 => ("not a url".to_owned(), false, None),
            6 => (
                format!("https://{host}:443"),
                true,
                Some(format!("https://{}", host.to_ascii_lowercase())),
            ),
            7 => (
                format!("http://{host}:8080/"),
                true,
                Some(format!("http://{}:8080", host.to_ascii_lowercase())),
            ),
            _ => (
                format!("https://{host}"),
                true,
                Some(format!("https://{}", host.to_ascii_lowercase())),
            ),
        };
        valid &= ok;
        normalized.extend(origin);
        origins.push(text);
    }
    if origins.is_empty() {
        valid = false;
    }
    match SecurityConfig::new(token.clone(), origins.clone()) {
        Ok(config) => {
            assert!(valid, "{origins:?} must be refused");
            for origin in &normalized {
                assert!(config.allowed_origins.contains(origin), "{origin}");
            }
            assert_eq!(config.allowed_origins.len(), {
                let mut unique = normalized.clone();
                unique.sort();
                unique.dedup();
                unique.len()
            });
            let rendered = format!("{config:?}");
            assert!(rendered.contains("<redacted>") && !rendered.contains(&token));
        }
        Err(error) => {
            assert!(
                !valid,
                "{origins:?} with {} bytes must be accepted: {error}",
                token.len()
            );
            assert!(!error.to_string().contains(&token));
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as u64
}

pub(crate) fn sign(
    method: &str,
    path: &str,
    origin: &str,
    timestamp: &str,
    nonce: &str,
    body: &[u8],
) -> String {
    let body_hash = hex::encode(Sha256::digest(body));
    let canonical = format!(
        "v{PROTOCOL_VERSION}\n{method}\n{path}\n{origin}\n{timestamp}\n{nonce}\n{body_hash}"
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(TOKEN.as_bytes()).expect("any key length");
    mac.update(canonical.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub(crate) fn random_nonce(prng: &mut Prng) -> String {
    let mut bytes = [0u8; 16];
    prng.fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// One generated request and the first error the documented checks must find.
pub(crate) struct Case {
    pub(crate) headers: HeaderMap,
    pub(crate) expected: Option<SecurityError>,
    pub(crate) nonce: String,
}

fn header(headers: &mut HeaderMap, name: &'static str, value: &str) {
    headers.insert(name, HeaderValue::from_str(value).expect("visible header"));
}

#[allow(clippy::too_many_lines)]
pub(crate) fn build(
    prng: &mut Prng,
    websocket: bool,
    path: &str,
    body: &[u8],
    nonce: String,
) -> Case {
    let origin = "https://sunkcostcapital.com";
    let mut headers = HeaderMap::new();
    let mut expected: Option<SecurityError> = None;
    let first = |error: SecurityError, expected: &mut Option<SecurityError>| {
        if expected.is_none() {
            *expected = Some(error);
        }
    };
    let defect = |prng: &mut Prng| prng.chance(1, 9);

    if defect(prng) {
        match prng.below(3) {
            0 => first(SecurityError::MissingHeader("host"), &mut expected),
            1 => {
                header(
                    &mut headers,
                    "host",
                    prng.pick(&["192.168.1.5:17654", "example.com", "[::2]:1"]),
                );
                first(SecurityError::Host, &mut expected);
            }
            _ => {
                header(&mut headers, "host", "bad host:x:y");
                first(SecurityError::Host, &mut expected);
            }
        }
    } else {
        header(
            &mut headers,
            "host",
            prng.pick(&[
                "127.0.0.1:17654",
                "localhost:17654",
                "[::1]:17654",
                "127.9.9.9",
            ]),
        );
    }
    if defect(prng) {
        if prng.coin() {
            first(SecurityError::MissingHeader("origin"), &mut expected);
        } else {
            header(&mut headers, "origin", "https://evil.example");
            first(SecurityError::Origin, &mut expected);
        }
    } else {
        header(&mut headers, "origin", origin);
    }

    let mut timestamp = now_ms().to_string();
    let mut timestamp_error = None;
    if defect(prng) {
        let (text, error) = match prng.below(4) {
            0 => ((now_ms() - 45_000).to_string(), SecurityError::Timestamp),
            1 => ((now_ms() + 45_000).to_string(), SecurityError::Timestamp),
            2 => ("soon".to_owned(), SecurityError::Timestamp),
            _ => ("-5".to_owned(), SecurityError::Timestamp),
        };
        timestamp = text;
        timestamp_error = Some(error);
    } else if prng.coin() {
        timestamp = (now_ms() - prng.between(0, 20_000)).to_string();
    }
    let mut nonce_text = nonce;
    let mut nonce_error = None;
    if defect(prng) {
        nonce_text = match prng.below(3) {
            0 => nonce_text[..31].to_owned(),
            1 => format!("{nonce_text}0"),
            _ => format!("zz{}", &nonce_text[2..]),
        };
        nonce_error = Some(SecurityError::Nonce);
    }
    let method = if websocket { "GET" } else { "POST" };
    let signed_body: &[u8] = if websocket { &[] } else { body };
    let mut signature = sign(method, path, origin, &timestamp, &nonce_text, signed_body);
    let mut signature_error = None;
    if defect(prng) {
        signature = match prng.below(3) {
            0 => "not-hex".to_owned(),
            1 => sign(
                method,
                "/other",
                origin,
                &timestamp,
                &nonce_text,
                signed_body,
            ),
            _ => {
                let mut bytes = hex::decode(&signature).expect("hex");
                bytes[0] ^= 1;
                hex::encode(bytes)
            }
        };
        signature_error = Some(SecurityError::Signature);
    }

    if websocket {
        let mut protocols = Vec::new();
        let mut protocol_error = None;
        match prng.weighted(&[12, 1, 1, 1, 1, 1]) {
            0 => protocols.push(WEBSOCKET_PROTOCOL.to_owned()),
            1 => {}
            2 => {
                protocols.push(WEBSOCKET_PROTOCOL.to_owned());
                protocols.push("sunk-ibkr-v2".to_owned());
            }
            3 => {
                protocols.push("sunk-ibkr-v2".to_owned());
                protocol_error = Some(SecurityError::Version { requested: Some(2) });
            }
            4 => {
                protocols.push("sunk-ibkr-v9".to_owned());
                protocol_error = Some(SecurityError::Version { requested: Some(9) });
            }
            _ => {
                protocols.push("sunk-ibkr-vx".to_owned());
                protocol_error = Some(SecurityError::Version { requested: None });
            }
        }
        if protocols.len() != 1 {
            protocol_error = Some(SecurityError::WebSocketProtocol);
        }
        let mut values = vec![
            format!("timestamp-{timestamp}"),
            format!("nonce-{nonce_text}"),
            format!("signature-{signature}"),
        ];
        if prng.chance(1, 10) {
            let duplicate = values[prng.index(3)].clone();
            values.push(duplicate);
            protocol_error.get_or_insert(SecurityError::WebSocketProtocol);
        } else if prng.chance(1, 12) {
            values.remove(prng.index(3));
            protocol_error.get_or_insert(SecurityError::WebSocketProtocol);
        } else if prng.chance(1, 12) {
            values[2] = "signature-".to_owned();
            protocol_error.get_or_insert(SecurityError::WebSocketProtocol);
        }
        protocols.extend(values);
        prng.shuffle(&mut protocols);
        let separator = *prng.pick(&[",", ", ", " ,  "]);
        if prng.chance(1, 20) {
            first(
                SecurityError::MissingHeader("sec-websocket-protocol"),
                &mut expected,
            );
        } else {
            header(
                &mut headers,
                "sec-websocket-protocol",
                &protocols.join(separator),
            );
            if let Some(error) = protocol_error {
                first(error, &mut expected);
            }
        }
    } else {
        if defect(prng) {
            let version = *prng.pick(&["2", "4", "x", ""]);
            header(&mut headers, HEADER_VERSION, version);
            first(
                SecurityError::Version {
                    requested: version.parse().ok(),
                },
                &mut expected,
            );
        } else {
            header(&mut headers, HEADER_VERSION, &PROTOCOL_VERSION.to_string());
        }
        for (name, value) in [
            (HEADER_TIMESTAMP, timestamp.clone()),
            (HEADER_NONCE, nonce_text.clone()),
            (HEADER_SIGNATURE, signature.clone()),
        ] {
            if prng.chance(1, 30) {
                first(SecurityError::MissingHeader(name), &mut expected);
            } else {
                header(&mut headers, name, &value);
            }
        }
    }
    for error in [timestamp_error, nonce_error, signature_error]
        .into_iter()
        .flatten()
    {
        first(error, &mut expected);
    }
    Case {
        headers,
        expected,
        nonce: nonce_text,
    }
}

fn requests_fail_at_the_first_modelled_check(prng: &mut Prng) {
    let config = SecurityConfig::new(
        TOKEN.to_owned(),
        vec!["https://sunkcostcapital.com".to_owned()],
    )
    .expect("valid fixture");
    let state = SecurityState::new(config);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds");
    let mut accepted: Vec<String> = Vec::new();
    for _ in 0..12 {
        let websocket = prng.coin();
        let path = *prng.pick(&["/v1/orders", "/v1/client-exchange/stream", "/v1/probe"]);
        let mut body = vec![0u8; prng.between(0, 64) as usize];
        prng.fill_bytes(&mut body);
        let nonce = match (accepted.is_empty(), prng.below(4)) {
            (false, 0) => accepted[prng.index(accepted.len())].clone(),
            (false, 1) => accepted[prng.index(accepted.len())].to_ascii_uppercase(),
            _ => random_nonce(prng),
        };
        let replay = accepted.contains(&nonce.to_ascii_lowercase());
        let case = build(prng, websocket, path, &body, nonce);
        let expected = case
            .expected
            .clone()
            .or(replay.then_some(SecurityError::Replay));
        let uri: Uri = path.parse().expect("valid path");
        let result = runtime.block_on(async {
            if websocket {
                state.authenticate_websocket(&case.headers, path).await
            } else {
                state.authenticate(&case.headers, &uri, &body).await
            }
        });
        match expected {
            Some(error) => assert_eq!(result, Err(error)),
            None => {
                assert_eq!(result, Ok("https://sunkcostcapital.com".to_owned()));
                accepted.push(case.nonce.to_ascii_lowercase());
            }
        }
    }
}

fn protocol_versions_name_the_side_to_update(prng: &mut Prng) {
    let requested = prng.coin().then(|| prng.below(12) as u8);
    let message = protocol_version_mismatch_message(requested);
    assert!(message.contains(&format!("v{PROTOCOL_VERSION}")));
    match requested {
        Some(version) if version < PROTOCOL_VERSION => {
            assert!(message.contains("Reload the Sunk web app"));
            assert!(message.contains(&format!("v{version}")));
        }
        Some(version) => {
            assert!(message.contains("Update the IBKR bridge"));
            assert!(message.contains(&format!("v{version}")));
        }
        None => assert!(message.contains("could not read")),
    }
    assert_eq!(SecurityError::Version { requested }.to_string(), message);
    let protocols = format!("{WEBSOCKET_PROTOCOL}, nonce-{}", prng.below(100));
    assert_eq!(websocket_protocol_version(&protocols), Ok(()));
    for error in [
        SecurityError::Configuration("x".to_owned()),
        SecurityError::MissingHeader("host"),
        SecurityError::Origin,
        SecurityError::Host,
        SecurityError::Timestamp,
        SecurityError::Nonce,
        SecurityError::Signature,
        SecurityError::Replay,
        SecurityError::WebSocketProtocol,
    ] {
        assert!(!error.to_string().is_empty());
    }
}
