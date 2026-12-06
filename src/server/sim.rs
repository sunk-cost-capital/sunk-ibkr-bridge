//! Simulations of the bridge's HTTP boundary, driven in-process through the router.
//!
//! Each scenario sends a random mix of requests to every route: CORS preflights (any
//! host, origin, method, requested headers, private-network flag), signed requests with
//! the security simulation's injected defects and replays, oversized bodies, bodies that
//! break the contract or carry another version, option quotes with invalid conids, order
//! previews without an account, and unknown routes. Only requests the bridge must refuse
//! before IB Gateway access are sent. Every response must carry the status, error code and
//! message the documented rules give, CORS headers exactly for an allowed origin, and the
//! bridge release on every JSON reply.
//!
//! Handshake scenarios open the WebSocket stream on a loopback socket (an upgrade needs
//! a real connection; the router has no in-memory upgrade path) with the security
//! simulation's defects: a clean v3 request switches protocols and selects exactly
//! `sunk-ibkr-v3`, anything else gets the documented status and JSON error.
//!
//! Stream-policy scenarios check that any client data frame or close ends a
//! subscription while pings and pongs do not, and that a candle stream retries every
//! failure but an invalid request or an unknown bare ticker, waiting out IBKR's history
//! pacing after a provider or contract rejection.

use super::{
    ACCESS_HEADERS, BridgeConfig, MAX_BODY_BYTES, RELEASE_HEADER, build_router, stream_client_ended,
};
use crate::contract::PROTOCOL_VERSION;
use crate::gateway::GatewayError;
use crate::security::sim::{TOKEN, build, random_nonce};
use crate::security::{SecurityConfig, SecurityError, protocol_version_mismatch_message};
use crate::sim_harness::{Prng, Simulation};
use crate::{DEFAULT_BRIDGE_CLIENT_ID, GatewayConfig};
use crate::{candle_stream_retry_delay, should_retry_candle_stream};
use axum::body::Body;
use axum::extract::ws::Message;
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use serde_json::{Value, json};
use std::time::Duration;
use tower::ServiceExt;

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "server::routes_answer_like_the_rules",
        routes_answer_like_the_rules,
    )
    .seeds(192),
    Simulation::new(
        "server::stream_handshake_accepts_only_clean_v3_requests",
        stream_handshake_accepts_only_clean_v3_requests,
    )
    .seeds(24),
    Simulation::new(
        "server::stream_policies_match_their_rules",
        stream_policies_match_their_rules,
    )
    .seeds(128),
];

const ORIGIN: &str = "https://sunkcostcapital.com";

const ROUTES: &[&str] = &[
    "/v1/client-exchange/detect",
    "/v1/client-exchange/probe",
    "/v1/client-exchange/market-data/candles",
    "/v1/client-exchange/market-data/options/chain",
    "/v1/client-exchange/market-data/options/quote",
    "/v1/client-exchange/market-data/stocks/snapshot",
    "/v1/client-exchange/account-state",
    "/v1/client-exchange/orders",
    "/v1/client-exchange/orders/preview",
    "/v1/client-exchange/orders/cancel",
    "/v1/client-exchange/orders/reconcile",
];

const PREVIEW: &str = r#"{"version":3,"connectionId":null,"provider":"ibkr","instrument":"SPY","instrumentKind":"stock","side":"buy","sizeUsd":1000,"quantity":null,"orderType":"market","limitPrice":null,"stopPrice":null,"timeInForce":"gtc","marketSlippageBps":null,"reduceOnly":false,"postOnly":false,"accountRef":null,"customerOrderId":"sunk-00000000-0000-4000-8000-000000000001"}"#;

/// What the bridge must answer.
struct Expected {
    status: StatusCode,
    code: Option<&'static str>,
    message: Option<String>,
    cors: bool,
    json: bool,
}

fn security_status(error: &SecurityError) -> (StatusCode, &'static str) {
    match error {
        SecurityError::Origin | SecurityError::Host => (StatusCode::FORBIDDEN, "forbidden"),
        SecurityError::Replay => (StatusCode::CONFLICT, "replay"),
        SecurityError::Version { .. } => (StatusCode::BAD_REQUEST, "unsupported_version"),
        _ => (StatusCode::UNAUTHORIZED, "unauthorized"),
    }
}

/// A body the bridge must refuse after authentication, with its expected answer.
fn refused_body(prng: &mut Prng, path: &str) -> (Vec<u8>, StatusCode, &'static str, String) {
    match prng.below(4) {
        0 if path.ends_with("/options/quote") => {
            let conid = *prng.pick(&[0i64, -5, i64::from(i32::MAX) + 1]);
            (
                json!({"version": PROTOCOL_VERSION, "conid": conid})
                    .to_string()
                    .into_bytes(),
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "option quote conid must be a positive IBKR contract id".to_owned(),
            )
        }
        0 if path.ends_with("/orders/preview") => (
            PREVIEW.as_bytes().to_vec(),
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "accountRef is required for order previews".to_owned(),
        ),
        1 => {
            let version = *prng.pick(&[1u8, 2, 4, 9]);
            (
                json!({"version": version, "unexpected": true})
                    .to_string()
                    .into_bytes(),
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "request JSON does not match".to_owned(),
            )
        }
        2 => (
            prng.pick(&[&b"{not json"[..], b"[]", b"null", b"{\"version\":\"3\"}"])
                .to_vec(),
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "request JSON does not match".to_owned(),
        ),
        _ => {
            let version = *prng.pick(&[1u8, 2, 4]);
            let body = match path.rsplit('/').next().unwrap_or_default() {
                "detect" => json!({"version": version}),
                "probe" | "account-state" => json!({"version": version, "accountRef": null}),
                "quote" => json!({"version": version, "conid": 900_001}),
                "reconcile" => json!({
                    "version": version,
                    "provider": "ibkr",
                    "accountRef": "U1",
                    "customerOrderId": "sunk-1"
                }),
                "cancel" => json!({"version": version, "provider": "ibkr", "orderId": 7}),
                _ => {
                    return (
                        b"{\"unexpected\":true}".to_vec(),
                        StatusCode::BAD_REQUEST,
                        "invalid_request",
                        "request JSON does not match".to_owned(),
                    );
                }
            };
            (
                body.to_string().into_bytes(),
                StatusCode::BAD_REQUEST,
                "unsupported_version",
                protocol_version_mismatch_message(Some(version)),
            )
        }
    }
}

fn routes_answer_like_the_rules(prng: &mut Prng) {
    let router = build_router(BridgeConfig {
        listen: "127.0.0.1:17654".parse().expect("valid listen address"),
        gateway: GatewayConfig::standard(DEFAULT_BRIDGE_CLIENT_ID).expect("standard gateway"),
        security: SecurityConfig::new(TOKEN.to_owned(), vec![ORIGIN.to_owned()])
            .expect("valid security"),
    })
    .expect("router builds");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds");
    let mut accepted: Vec<String> = Vec::new();
    for _ in 0..10 {
        let (request, expected) = match prng.weighted(&[3, 6, 1, 1]) {
            0 => preflight(prng),
            1 => signed(prng, &mut accepted),
            2 => {
                let request = Request::builder()
                    .method(Method::POST)
                    .uri(*prng.pick(ROUTES))
                    .header("host", "127.0.0.1:17654")
                    .header("origin", ORIGIN)
                    .body(Body::from(vec![
                        b'a';
                        MAX_BODY_BYTES
                            + prng.between(1, 100) as usize
                    ]))
                    .expect("request builds");
                let expected = Expected {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    code: None,
                    message: None,
                    cors: false,
                    json: false,
                };
                (request, expected)
            }
            _ => {
                let allowed = prng.coin();
                let request = Request::builder()
                    .method(prng.pick(&[Method::POST, Method::GET, Method::PUT]).clone())
                    .uri(*prng.pick(&["/v1/client-exchange/proxy", "/", "/v1/orders"]))
                    .header("host", "127.0.0.1:17654")
                    .header(
                        "origin",
                        if allowed {
                            ORIGIN
                        } else {
                            "https://evil.example"
                        },
                    )
                    .body(Body::empty())
                    .expect("request builds");
                let expected = Expected {
                    status: StatusCode::NOT_FOUND,
                    code: Some("not_found"),
                    message: Some("bridge route does not exist".to_owned()),
                    cors: allowed,
                    json: true,
                };
                (request, expected)
            }
        };
        let response = runtime
            .block_on(router.clone().oneshot(request))
            .expect("the router always answers");
        assert_eq!(response.status(), expected.status);
        let headers = response.headers().clone();
        let origin = headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN);
        if expected.json {
            assert_eq!(
                origin,
                expected
                    .cors
                    .then(|| HeaderValue::from_static(ORIGIN))
                    .as_ref()
            );
            assert_eq!(
                headers.get(RELEASE_HEADER),
                Some(&HeaderValue::from_static(env!("CARGO_PKG_VERSION"))),
                "every JSON reply names the bridge release"
            );
            assert_eq!(
                headers.get(header::CACHE_CONTROL),
                Some(&HeaderValue::from_static("no-store"))
            );
            if expected.cors {
                assert_eq!(
                    headers.get(header::ACCESS_CONTROL_EXPOSE_HEADERS),
                    Some(&HeaderValue::from_static(RELEASE_HEADER))
                );
            }
            let bytes = runtime
                .block_on(axum::body::to_bytes(response.into_body(), MAX_BODY_BYTES))
                .expect("body reads");
            let body: Value = serde_json::from_slice(&bytes).expect("JSON body");
            assert_eq!(body["version"], PROTOCOL_VERSION);
            if let Some(code) = expected.code {
                assert_eq!(body["error"]["code"], code, "{body}");
            }
            if let Some(message) = &expected.message {
                let text = body["error"]["message"].as_str().expect("message");
                assert!(text.starts_with(message.as_str()), "{text} vs {message}");
            }
        } else if expected.status == StatusCode::NO_CONTENT {
            assert_eq!(origin, Some(&HeaderValue::from_static(ORIGIN)));
        }
    }
}

fn preflight(prng: &mut Prng) -> (Request<Body>, Expected) {
    let stream = prng.chance(1, 4);
    let path = if stream {
        "/v1/client-exchange/stream"
    } else {
        *prng.pick(ROUTES)
    };
    let expected_method = if stream { "GET" } else { "POST" };
    let mut builder = Request::builder().method(Method::OPTIONS).uri(path);
    let host_ok = prng.chance(5, 6);
    builder = builder.header(
        "host",
        if host_ok {
            "localhost:17654"
        } else {
            "10.0.0.2:17654"
        },
    );
    let origin_ok = prng.chance(5, 6);
    if origin_ok {
        builder = builder.header("origin", ORIGIN);
    } else if prng.coin() {
        builder = builder.header("origin", "https://evil.example");
    }
    let method = match prng.below(5) {
        0 => None,
        1 => Some("PUT"),
        2 => Some(if stream { "POST" } else { "GET" }),
        _ => Some(expected_method),
    };
    if let Some(method) = method {
        builder = builder.header(header::ACCESS_CONTROL_REQUEST_METHOD, method);
    }
    let allowed: Vec<&str> = ACCESS_HEADERS.split(", ").collect();
    let mut requested: Vec<String> = (0..prng.between(0, 4))
        .map(|_| {
            let name = *prng.pick(&allowed);
            if prng.coin() {
                name.to_ascii_uppercase()
            } else {
                name.to_owned()
            }
        })
        .collect();
    let foreign = prng.chance(1, 5);
    if foreign {
        requested.push("x-evil".to_owned());
    }
    if !requested.is_empty() || prng.coin() {
        builder = builder.header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            requested.join(" , "),
        );
    }
    let private = prng.coin();
    if private {
        builder = builder.header("access-control-request-private-network", "true");
    }
    let request = builder.body(Body::empty()).expect("request builds");
    let expected = if !host_ok || !origin_ok {
        Expected {
            status: StatusCode::FORBIDDEN,
            code: Some("forbidden"),
            message: None,
            cors: false,
            json: true,
        }
    } else if method != Some(expected_method) {
        Expected {
            status: StatusCode::METHOD_NOT_ALLOWED,
            code: Some("method_not_allowed"),
            message: Some(format!("preflight method must be {expected_method}")),
            cors: true,
            json: true,
        }
    } else if foreign {
        Expected {
            status: StatusCode::FORBIDDEN,
            code: Some("forbidden_headers"),
            message: Some("preflight requested an unsupported header".to_owned()),
            cors: true,
            json: true,
        }
    } else {
        Expected {
            status: StatusCode::NO_CONTENT,
            code: None,
            message: None,
            cors: true,
            json: false,
        }
    };
    (request, expected)
}

fn signed(prng: &mut Prng, accepted: &mut Vec<String>) -> (Request<Body>, Expected) {
    let path = *prng.pick(ROUTES);
    let (body, status, code, message) = refused_body(prng, path);
    let nonce = if !accepted.is_empty() && prng.chance(1, 4) {
        accepted[prng.index(accepted.len())].clone()
    } else {
        random_nonce(prng)
    };
    let replay = accepted.contains(&nonce.to_ascii_lowercase());
    let case = build(prng, false, path, &body, nonce);
    let mut builder = Request::builder().method(Method::POST).uri(path);
    for (name, value) in &case.headers {
        builder = builder.header(name, value);
    }
    let request = builder.body(Body::from(body)).expect("request builds");
    let origin_ok = case
        .headers
        .get("origin")
        .is_some_and(|origin| origin == ORIGIN);
    let failure = case
        .expected
        .clone()
        .or(replay.then_some(SecurityError::Replay));
    let expected = match failure {
        Some(error) => {
            let (status, code) = security_status(&error);
            Expected {
                status,
                code: Some(code),
                message: Some(error.to_string()),
                cors: origin_ok,
                json: true,
            }
        }
        None => {
            accepted.push(case.nonce.to_ascii_lowercase());
            Expected {
                status,
                code: Some(code),
                message: Some(message),
                cors: true,
                json: true,
            }
        }
    };
    (request, expected)
}

fn stream_policies_match_their_rules(prng: &mut Prng) {
    let payload: Vec<u8> = (0..prng.between(0, 8))
        .map(|_| prng.next_u32() as u8)
        .collect();
    let frames = [
        (Some(Ok(Message::Text(prng.text(6).into()))), true),
        (Some(Ok(Message::Binary(payload.clone().into()))), true),
        (Some(Ok(Message::Ping(payload.clone().into()))), false),
        (Some(Ok(Message::Pong(payload.into()))), false),
        (Some(Ok(Message::Close(None))), true),
        (Some(Err(axum::Error::new("socket reset"))), true),
        (None, true),
    ];
    for (frame, ends) in frames {
        assert_eq!(stream_client_ended(frame), ends);
    }
    let backoff = Duration::from_millis(prng.between(0, 120_000));
    let known_conid = prng.coin();
    let detail = prng.text(10);
    for (error, retries, paced) in [
        (GatewayError::Unavailable(detail.clone()), true, false),
        (GatewayError::Configuration(detail.clone()), true, false),
        (GatewayError::Provider(detail.clone()), true, true),
        (GatewayError::Contract(detail.clone()), known_conid, true),
        (GatewayError::Input(detail.clone()), false, false),
    ] {
        assert_eq!(
            should_retry_candle_stream(&error, known_conid),
            retries,
            "{error}"
        );
        let expected = if paced {
            backoff.max(Duration::from_secs(60))
        } else {
            backoff
        };
        assert_eq!(
            candle_stream_retry_delay(&error, backoff),
            expected,
            "{error}"
        );
    }
}

fn router_for_sim() -> axum::Router {
    build_router(BridgeConfig {
        listen: "127.0.0.1:17654".parse().expect("valid listen address"),
        gateway: GatewayConfig::standard(DEFAULT_BRIDGE_CLIENT_ID).expect("standard gateway"),
        security: SecurityConfig::new(TOKEN.to_owned(), vec![ORIGIN.to_owned()])
            .expect("valid security"),
    })
    .expect("router builds")
}

fn stream_handshake_accepts_only_clean_v3_requests(prng: &mut Prng) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds");
    let path = "/v1/client-exchange/stream";
    let nonce = random_nonce(prng);
    let case = build(prng, true, path, &[], nonce);
    let response = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback binds");
        let address = listener.local_addr().expect("bound address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router_for_sim()).await;
        });
        let mut head = format!(
            "GET {path} HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
             Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        );
        if !case.headers.contains_key("host") {
            head.push_str("Host: \r\n");
        }
        for (name, value) in &case.headers {
            let value = value.to_str().expect("visible header");
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .expect("connects");
        stream.write_all(head.as_bytes()).await.expect("writes");
        let mut received = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buffer))
                .await
                .expect("the bridge answers the handshake")
                .expect("reads");
            received.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&received).to_string();
            if let Some(end) = text.find("\r\n\r\n") {
                let length = text[..end]
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|value| value.trim().parse::<usize>().expect("length"))
                    })
                    .unwrap_or(0);
                if received.len() >= end + 4 + length {
                    break;
                }
            }
            if read == 0 {
                break;
            }
        }
        server.abort();
        String::from_utf8_lossy(&received).to_string()
    });
    match case.expected {
        None => {
            assert!(response.starts_with("HTTP/1.1 101"), "{response}");
            assert!(
                response
                    .to_ascii_lowercase()
                    .contains("sec-websocket-protocol: sunk-ibkr-v3\r\n"),
                "only the v3 subprotocol is selected: {response}"
            );
        }
        Some(SecurityError::MissingHeader("host")) => {
            assert!(!response.starts_with("HTTP/1.1 101"), "{response}");
        }
        Some(error) => {
            let (status, code) = security_status(&error);
            assert!(
                response.starts_with(&format!("HTTP/1.1 {}", status.as_u16())),
                "{response}"
            );
            assert!(
                response.contains(&format!(r#""code":"{code}""#)),
                "{response}"
            );
            assert!(response.contains(r#""version":3"#));
            let message = serde_json::to_string(&error.to_string()).expect("message encodes");
            assert!(response.contains(message.trim_matches('"')), "{response}");
        }
    }
}
