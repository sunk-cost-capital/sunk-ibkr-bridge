//! Simulations of the bridge's command-line and environment configuration.
//!
//! Each scenario builds a random argument list (paper mode, explicit and invalid gateway
//! sockets, client ids including zero, negative and missing values, listen addresses,
//! repeated origins, tokens, `--flag=value` spellings and unknown flags) plus optional
//! environment overrides, and checks the real parser against a reference model: the last
//! flag wins, an explicit socket beats the environment which beats the selected mode, a
//! command-line client id beats the environment, every socket must be IPv4 loopback, every
//! client id must be positive, and the default origin applies only without `--allow-origin`.

use super::{Args, DEFAULT_ORIGIN};
use std::net::SocketAddr;
use sunk_ibkr_bridge::DEFAULT_BRIDGE_CLIENT_ID;
use sunk_ibkr_bridge::sim_harness::{Prng, Simulation};

/// Every simulation of the entry point, registered by the simulator binary.
pub(crate) const SIMULATIONS: &[Simulation] = &[Simulation::new(
    "main::configuration_matches_reference_model",
    configuration_matches_reference_model,
)
.seeds(512)];

fn socket_text(prng: &mut Prng) -> (String, Option<SocketAddr>) {
    let port = prng.between(1, 65_535);
    match prng.below(8) {
        0 => (format!("0.0.0.0:{port}"), None),
        1 => (format!("[::1]:{port}"), None),
        2 => ("invalid".to_owned(), None),
        3 => (format!("192.168.1.5:{port}"), None),
        4 => (
            format!(" 127.0.0.1:{port} "),
            Some(format!("127.0.0.1:{port}").parse().expect("valid")),
        ),
        _ => {
            let text = format!("127.0.{}.{}:{port}", prng.below(4), prng.between(1, 9));
            let parsed = text.parse().expect("valid");
            (text, Some(parsed))
        }
    }
}

fn client_id_text(prng: &mut Prng) -> (String, Option<i32>) {
    match prng.below(6) {
        0 => ("0".to_owned(), None),
        1 => ("-4".to_owned(), None),
        2 => ("forty".to_owned(), None),
        3 => (i32::MAX.to_string(), None),
        _ => {
            let id = prng.between(1, 100_000) as i32;
            (id.to_string(), Some(id))
        }
    }
}

#[derive(Debug, Default)]
struct Model {
    listen: Option<Result<SocketAddr, ()>>,
    gateway: Option<Option<SocketAddr>>,
    client_id: Option<i32>,
    paper: bool,
    origins: Vec<String>,
    token: Option<String>,
    parse_error: bool,
}

fn configuration_matches_reference_model(prng: &mut Prng) {
    let mut arguments = Vec::new();
    let mut model = Model::default();
    for _ in 0..prng.between(0, 6) {
        match prng.below(9) {
            0 => {
                arguments.push("--paper".to_owned());
                model.paper = true;
            }
            1 => {
                let (text, parsed) = socket_text(prng);
                arguments.extend(["--gateway-address".to_owned(), text]);
                match parsed {
                    Some(address) => model.gateway = Some(Some(address)),
                    None => {
                        model.gateway = Some(None);
                        model.parse_error = true;
                    }
                }
            }
            2 => {
                let (text, _) = client_id_text(prng);
                arguments.extend(["--client-id".to_owned(), text.clone()]);
                match text.parse::<i32>() {
                    Ok(id) => model.client_id = Some(id),
                    Err(_) => model.parse_error = true,
                }
            }
            3 => {
                let text = if prng.coin() {
                    format!("127.0.0.1:{}", prng.between(1, 65_535))
                } else {
                    "not-an-address".to_owned()
                };
                arguments.extend(["--listen".to_owned(), text.clone()]);
                match text.parse::<SocketAddr>() {
                    Ok(address) => model.listen = Some(Ok(address)),
                    Err(_) => model.parse_error = true,
                }
            }
            4 => {
                let origin = format!("https://app{}.example", prng.below(5));
                arguments.extend(["--allow-origin".to_owned(), origin.clone()]);
                model.origins.push(origin);
            }
            5 => {
                let token = format!("token-{}", prng.below(1_000));
                arguments.extend(["--token".to_owned(), token.clone()]);
                model.token = Some(token);
            }
            6 => {
                arguments.push(
                    prng.pick(&["--paper=true", "--live", "-p", "paper"])
                        .to_string(),
                );
                model.parse_error = true;
            }
            7 => {
                let flag = *prng.pick(&["--client-id", "--gateway-address", "--token"]);
                if model.parse_error {
                    continue;
                }
                arguments.push(flag.to_owned());
                model.parse_error = true;
                break;
            }
            _ => {}
        }
        if model.parse_error {
            break;
        }
    }
    let env_token = prng.coin().then(|| "env-token".to_owned());
    let parsed = Args::parse_from(arguments.clone().into_iter(), env_token.clone());
    if model.parse_error {
        assert!(parsed.is_err(), "{arguments:?} must not parse");
        return;
    }
    let args = parsed.unwrap_or_else(|error| panic!("{arguments:?} must parse: {error}"));
    let default_listen: SocketAddr = "127.0.0.1:17654".parse().expect("valid");
    assert_eq!(
        args.listen,
        model
            .listen
            .map_or(default_listen, |listen| listen.expect("ok"))
    );
    assert_eq!(args.paper, model.paper);
    assert_eq!(
        args.token,
        model.token.or(env_token),
        "--token beats the environment"
    );
    let origins = if model.origins.is_empty() {
        vec![DEFAULT_ORIGIN.to_owned()]
    } else {
        model.origins.clone()
    };
    assert_eq!(args.allowed_origins, origins);

    let (env_address_text, env_address) = if prng.coin() {
        let (text, parsed) = socket_text(prng);
        (Some(text), Some(parsed))
    } else {
        (None, None)
    };
    let (env_client_text, env_client) = if prng.coin() {
        let (text, parsed) = client_id_text(prng);
        (Some(text), Some(parsed))
    } else {
        (None, None)
    };
    let config = args.gateway_config(env_address_text.as_deref(), env_client_text.as_deref());

    let address = match model.gateway {
        Some(explicit) => explicit,
        None => match env_address {
            Some(parsed) => parsed,
            None => Some(
                if model.paper {
                    "127.0.0.1:4002"
                } else {
                    "127.0.0.1:4001"
                }
                .parse()
                .expect("valid default"),
            ),
        },
    };
    let client_id = match model.client_id {
        Some(cli) => Some(cli),
        None => match (&env_client_text, env_client) {
            (Some(text), Some(_)) => text.parse::<i32>().ok(),
            _ => Some(DEFAULT_BRIDGE_CLIENT_ID),
        },
    };
    let valid_id = client_id.filter(|id| *id > 0 && *id <= i32::MAX - 100);
    match (address, valid_id) {
        (Some(address), Some(id)) => {
            let config = config.unwrap_or_else(|error| panic!("{arguments:?}: {error}"));
            assert_eq!(config.addresses(), [address]);
            assert_eq!(config.client_id(), id);
        }
        _ => assert!(
            config.is_err(),
            "{arguments:?} {env_address_text:?} {env_client_text:?}"
        ),
    }
}
