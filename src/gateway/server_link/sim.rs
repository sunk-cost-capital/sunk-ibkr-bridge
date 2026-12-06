//! Simulations of the IB Gateway server-link state machine.
//!
//! Each scenario replays a random sequence of TWS system-message codes (the outage,
//! restore and farm-OK codes, mixed with unrelated codes) through the real state machine
//! and checks it after every message against a model that tracks the two outage kinds
//! separately: a `1100` loss stays until `1101`/`1102`, a `2110` break that happened while
//! the link was otherwise up clears on a restore or any farm-OK code, a `2110` during a
//! `1100` loss is absorbed by it, and every other code changes nothing.

use super::LinkState;
use crate::contract::ServerLink;
use crate::sim_harness::{Prng, Simulation};

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[Simulation::new(
    "gateway::server_link::link_matches_outage_model",
    link_matches_outage_model,
)
.seeds(512)];

fn link_matches_outage_model(prng: &mut Prng) {
    let mut state = LinkState::default();
    let mut lost = false;
    let mut broken = false;
    for _ in 0..prng.between(1, 40) {
        let code = match prng.weighted(&[3, 3, 3, 3, 4]) {
            0 => 1100,
            1 => 2110,
            2 => *prng.pick(&[1101, 1102]),
            3 => *prng.pick(&[2104, 2106, 2158]),
            _ => *prng.pick(&[2107, 2108, 399, 202, 1300, 0, -1, 2103]),
        };
        match code {
            1100 => {
                lost = true;
                broken = false;
            }
            2110 if !lost => broken = true,
            1101 | 1102 => {
                lost = false;
                broken = false;
            }
            2104 | 2106 | 2158 if !lost => broken = false,
            _ => {}
        }
        state = state.after(code);
        let expected = if lost || broken {
            ServerLink::Lost
        } else {
            ServerLink::Connected
        };
        assert_eq!(state.link(), expected, "after {code}");
        assert_eq!(state == LinkState::Lost, lost);
        assert_eq!(state == LinkState::ServerBroken, broken);
    }
}
