//! Command-line entry point for the Sunk IBKR browser bridge.

use rand::RngCore;
use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use sunk_ibkr_bridge::{
    BridgeConfig, DEFAULT_BRIDGE_CLIENT_ID, DEFAULT_LIVE_GATEWAY_ADDRESS,
    DEFAULT_PAPER_GATEWAY_ADDRESS, GatewayConfig, SecurityConfig, parse_gateway_address,
};

const DEFAULT_ORIGIN: &str = "https://sunkcostcapital.com";

#[derive(Debug)]
struct Args {
    listen: SocketAddr,
    gateway_address: Option<SocketAddr>,
    client_id: Option<i32>,
    paper: bool,
    allowed_origins: Vec<String>,
    token: Option<String>,
}

impl Args {
    fn parse() -> Result<Self, Box<dyn std::error::Error>> {
        Self::parse_from(env::args().skip(1), env::var("SUNK_IBKR_BRIDGE_TOKEN").ok())
    }

    /// Parse flags before reading Gateway overrides so help and version always remain available.
    fn parse_from(
        mut arguments: impl Iterator<Item = String>,
        mut token: Option<String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut listen = "127.0.0.1:17654".parse()?;
        let mut gateway_address = None;
        let mut client_id = None;
        let mut paper = false;
        let mut allowed_origins = Vec::new();
        while let Some(argument) = arguments.next() {
            let value = match argument.as_str() {
                "--help" | "-h" => {
                    println!(
                        "sunk-ibkr-bridge {}\n\n--paper (use paper port 4002; default: live port 4001)\n--listen ADDRESS\n--gateway-address ADDRESS (overrides mode)\n--client-id ID\n--allow-origin ORIGIN (repeatable)\n--token TOKEN (or SUNK_IBKR_BRIDGE_TOKEN)",
                        env!("CARGO_PKG_VERSION")
                    );
                    std::process::exit(0);
                }
                "--version" | "-V" => {
                    println!("sunk-ibkr-bridge {}", env!("CARGO_PKG_VERSION"));
                    std::process::exit(0);
                }
                "--paper" => {
                    paper = true;
                    continue;
                }
                "--listen" | "--gateway-address" | "--client-id" | "--allow-origin" | "--token" => {
                    arguments
                        .next()
                        .ok_or_else(|| format!("{argument} requires a value"))?
                }
                _ => return Err(format!("unknown argument: {argument}").into()),
            };
            match argument.as_str() {
                "--listen" => listen = value.parse()?,
                "--gateway-address" => gateway_address = Some(parse_gateway_address(&value)?),
                "--client-id" => client_id = Some(value.parse()?),
                "--allow-origin" => allowed_origins.push(value),
                "--token" => token = Some(value),
                _ => unreachable!("help and version exit above"),
            }
        }
        if allowed_origins.is_empty() {
            allowed_origins.push(DEFAULT_ORIGIN.to_string());
        }
        Ok(Self {
            listen,
            gateway_address,
            client_id,
            paper,
            allowed_origins,
            token,
        })
    }

    /// Resolve explicit CLI sockets over environment overrides and the selected mode's default.
    fn gateway_config(
        &self,
        gateway_override: Option<&str>,
        client_id_override: Option<&str>,
    ) -> Result<GatewayConfig, Box<dyn std::error::Error>> {
        let address = match self.gateway_address {
            Some(address) => address,
            None => parse_gateway_address(gateway_override.unwrap_or(if self.paper {
                DEFAULT_PAPER_GATEWAY_ADDRESS
            } else {
                DEFAULT_LIVE_GATEWAY_ADDRESS
            }))?,
        };
        let client_id = match self.client_id {
            Some(client_id) => client_id,
            None => client_id_override
                .map(str::parse::<i32>)
                .transpose()?
                .unwrap_or(DEFAULT_BRIDGE_CLIENT_ID),
        };
        Ok(GatewayConfig::new(vec![address], client_id)?)
    }
}

/// Read an optional process override without treating non-Unicode input as absent.
fn optional_env(key: &str) -> Result<Option<String>, Box<dyn std::error::Error>> {
    match env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(format!("could not read {key}: {error}").into()),
    }
}

fn generated_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "sunk_ibkr_bridge=info".into()),
        )
        .init();

    let args = Args::parse()?;
    let gateway = args.gateway_config(
        optional_env("SUNK_IBKR_GATEWAY_ADDRESS")?.as_deref(),
        optional_env("SUNK_IBKR_CLIENT_ID")?.as_deref(),
    )?;
    if !args.listen.ip().is_loopback() {
        return Err("--listen must use a loopback address".into());
    }
    if args.listen.ip() == IpAddr::V4(Ipv4Addr::UNSPECIFIED) {
        return Err("--listen cannot use an unspecified address".into());
    }

    let token = args.token.unwrap_or_else(|| {
        let token = generated_token();
        eprintln!(
            "Generated temporary bridge token (copy it into the Sunk web connection):\n{token}"
        );
        token
    });
    let config = BridgeConfig {
        listen: args.listen,
        gateway,
        security: SecurityConfig::new(token, args.allowed_origins)?,
    };
    sunk_ibkr_bridge::run(config).await?;
    Ok(())
}

#[cfg(feature = "sim")]
#[allow(dead_code)]
#[path = "main/sim.rs"]
pub(crate) mod sim;
