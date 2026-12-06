//! IBKR bridge simulator: replays pinned regression seeds and explores fresh ones for every
//! simulation of the library and of the command-line entry point, which is mounted here so
//! its private argument parsing can be driven. Run through `bun run sim`; see
//! `packages/sim` for the flags.

#[allow(dead_code)]
#[path = "../main.rs"]
mod bridge_main;

fn main() -> std::process::ExitCode {
    let mut simulations = sunk_ibkr_bridge::simulations::all();
    simulations.extend_from_slice(bridge_main::sim::SIMULATIONS);
    sunk_ibkr_bridge::sim_harness::run_cli(&simulations)
}
