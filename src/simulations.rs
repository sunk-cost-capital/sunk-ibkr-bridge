//! Registry of every IBKR bridge library simulation, run by the `sunk-ibkr-bridge-sim`
//! binary (which adds the command-line entry point's own).
//!
//! A simulation lives in a `sim` child module next to the code it drives, which gives it
//! the same private access a unit test had.

use crate::sim_harness::Simulation;

const MODULES: &[&[Simulation]] = &[
    crate::security::sim::SIMULATIONS,
    crate::contract::sim::SIMULATIONS,
    crate::gateway::order_messages::sim::SIMULATIONS,
    crate::gateway::server_link::sim::SIMULATIONS,
    crate::gateway::sim::session::SIMULATIONS,
    crate::gateway::sim::accounts::SIMULATIONS,
    crate::gateway::sim::orders::SIMULATIONS,
    crate::gateway::sim::brackets::SIMULATIONS,
    crate::gateway::sim::leg_events::SIMULATIONS,
    crate::gateway::leg_state::sim::SIMULATIONS,
    crate::gateway::order_messages::sim::arrival::SIMULATIONS,
    crate::gateway::sim::market_data::SIMULATIONS,
    crate::gateway::sim::streams::SIMULATIONS,
    crate::gateway::linked_exits::sim::SIMULATIONS,
    crate::order_events::sim::SIMULATIONS,
    crate::server::sim::SIMULATIONS,
];

/// Every library simulation, in registration order.
pub fn all() -> Vec<Simulation> {
    MODULES
        .iter()
        .flat_map(|module| module.iter().copied())
        .collect()
}
