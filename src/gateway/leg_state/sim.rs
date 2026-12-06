//! Simulations of one IBKR order leg as a monotonic state machine.
//!
//! Random replays of provider events agree in every order, keep terminal states and every
//! fill; every pair of states joins the same in either order; a working report after the
//! order ended is stale; an inactive order stays inactive for its submission; an ending order
//! is not protection; a pending cancel can still fill; and a pending-submit parent is
//! accepted while a child is undecided.

use crate::sim_harness::{Prng, Simulation};

use super::*;

use rand::rngs::StdRng;

use rand::{Rng, SeedableRng};

const EVENTS: [LegEvent; 13] = [
    LegEvent::Submitting,
    LegEvent::Working,
    LegEvent::Executed,
    LegEvent::Filled,
    LegEvent::Cancelled { executed: false },
    LegEvent::Cancelled { executed: true },
    LegEvent::Inactive { executed: false },
    LegEvent::Inactive { executed: true },
    LegEvent::Rejected,
    LegEvent::Ending { executed: false },
    LegEvent::Ending { executed: true },
    LegEvent::CancelPending { executed: false },
    LegEvent::CancelPending { executed: true },
];

pub(in crate::gateway) fn is_terminal(state: LegState) -> bool {
    matches!(
        state,
        LegState::Filled
            | LegState::EndedAfterFill
            | LegState::Cancelled
            | LegState::Inactive
            | LegState::Rejected
    )
}

fn stopped(state: LegState) -> bool {
    matches!(
        state,
        LegState::PendingCancel
            | LegState::ExecutedPendingCancel
            | LegState::Cancelling
            | LegState::Cancelled
            | LegState::Inactive
            | LegState::Rejected
            | LegState::EndedAfterFill
    )
}

fn executed(state: LegState) -> bool {
    matches!(
        state,
        LegState::Executing
            | LegState::ExecutedPendingCancel
            | LegState::Filled
            | LegState::EndedAfterFill
    )
}

fn replay(events: &[LegEvent]) -> LegState {
    events
        .iter()
        .fold(LegState::default(), |state, event| state.after(*event))
}

/// Every simulation in this module, registered by `crate::simulations`.
pub(crate) const SIMULATIONS: &[Simulation] = &[
    Simulation::new(
        "gateway::leg_state::a_working_report_after_the_order_ended_is_stale",
        a_working_report_after_the_order_ended_is_stale,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::executions_are_never_lost",
        executions_are_never_lost,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::an_inactive_order_stays_inactive_for_the_submission",
        an_inactive_order_stays_inactive_for_the_submission,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::an_ending_order_is_not_protection",
        an_ending_order_is_not_protection,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::a_pending_cancel_can_still_fill",
        a_pending_cancel_can_still_fill,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::a_pending_submit_parent_is_accepted_but_a_child_is_undecided",
        a_pending_submit_parent_is_accepted_but_a_child_is_undecided,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::random_replays_agree_in_every_order",
        random_replays_agree_in_every_order,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::every_state_pair_joins_the_same_in_either_order",
        every_state_pair_joins_the_same_in_either_order,
    )
    .seeds(1),
    Simulation::new(
        "gateway::leg_state::random_replays_keep_terminal_states_and_fills",
        random_replays_keep_terminal_states_and_fills,
    )
    .seeds(1),
];

fn a_working_report_after_the_order_ended_is_stale(prng: &mut Prng) {
    let _ = prng;
    use LegEvent::*;
    assert_eq!(replay(&[Working, Rejected, Working]), LegState::Rejected);
    assert_eq!(
        replay(&[Rejected, Inactive { executed: false }, Submitting, Working]),
        LegState::Rejected
    );
    assert_eq!(
        replay(&[Working, Cancelled { executed: false }, Working]),
        LegState::Cancelled
    );
    assert_eq!(replay(&[Working, Filled, Working]), LegState::Filled);
    assert_eq!(
        replay(&[Working, Ending { executed: false }, Working]),
        LegState::Cancelling
    );
}

fn executions_are_never_lost(prng: &mut Prng) {
    let _ = prng;
    use LegEvent::*;
    assert_eq!(replay(&[Filled, Executed, Working]), LegState::Filled);
    assert_eq!(
        replay(&[Executed, Cancelled { executed: false }]),
        LegState::EndedAfterFill
    );
    assert_eq!(
        replay(&[Executed, Ending { executed: false }]),
        LegState::EndedAfterFill
    );
    assert_eq!(
        replay(&[Ending { executed: false }, Executed]),
        LegState::EndedAfterFill
    );
    assert_eq!(
        replay(&[Cancelled { executed: false }, Executed]),
        LegState::EndedAfterFill
    );
    assert_eq!(replay(&[Executed, Working]), LegState::Executing);
    assert_eq!(
        replay(&[Ending { executed: false }, Filled]),
        LegState::Filled
    );
}

fn an_inactive_order_stays_inactive_for_the_submission(prng: &mut Prng) {
    let _ = prng;
    use LegEvent::*;
    let inactive = Inactive { executed: false };
    assert_eq!(replay(&[Working, inactive, Working]), LegState::Inactive);
    assert_eq!(replay(&[inactive, Submitting]), LegState::Inactive);
    assert_eq!(
        replay(&[Ending { executed: false }, inactive, Working]),
        LegState::Inactive
    );
    assert_eq!(replay(&[inactive, Rejected]), LegState::Rejected);
    assert_eq!(replay(&[inactive, Executed]), LegState::EndedAfterFill);
    assert_eq!(replay(&[Executed, inactive]), LegState::EndedAfterFill);
    let (ok, status, _) = LegState::Inactive.order_outcome().expect("decided");
    assert!(!ok);
    assert_eq!(status, OrderOutcomeStatus::Indeterminate);
    assert_eq!(
        LegState::Inactive.protection(LegState::Filled),
        ProtectionStatus::Rejected
    );
}

fn an_ending_order_is_not_protection(prng: &mut Prng) {
    let _ = prng;
    use LegEvent::*;
    let partial = replay(&[Working, Ending { executed: true }]);
    assert_eq!(partial, LegState::EndedAfterFill);
    assert_eq!(
        partial.protection(LegState::Filled),
        ProtectionStatus::Rejected
    );
    let unfilled = replay(&[Working, Ending { executed: false }]);
    assert_eq!(
        unfilled.protection(LegState::Filled),
        ProtectionStatus::Unknown
    );
    assert_eq!(unfilled.order_outcome(), None);
}

fn a_pending_cancel_can_still_fill(prng: &mut Prng) {
    let _ = prng;
    use LegEvent::*;
    let partial = replay(&[Working, CancelPending { executed: true }]);
    assert_eq!(partial, LegState::ExecutedPendingCancel);
    assert!(!partial.done_after_fill());
    assert_eq!(
        LegState::Working.protection(partial),
        ProtectionStatus::Pending
    );
    assert_eq!(
        partial.protection(LegState::Filled),
        ProtectionStatus::Unknown
    );
    assert_eq!(
        replay(&[CancelPending { executed: true }, Filled]),
        LegState::Filled
    );
    assert_eq!(
        replay(&[
            CancelPending { executed: true },
            Cancelled { executed: false }
        ]),
        LegState::EndedAfterFill
    );
    assert_eq!(
        replay(&[CancelPending { executed: false }, Executed]),
        LegState::ExecutedPendingCancel
    );
    assert_eq!(
        replay(&[
            CancelPending { executed: false },
            Ending { executed: false },
            Executed
        ]),
        LegState::EndedAfterFill
    );
    assert_eq!(
        replay(&[CancelPending { executed: false }, Working]),
        LegState::PendingCancel
    );
}

fn a_pending_submit_parent_is_accepted_but_a_child_is_undecided(prng: &mut Prng) {
    let _ = prng;
    let state = replay(&[LegEvent::Submitting]);
    assert_eq!(
        state.order_outcome().map(|(ok, status, _)| (ok, status)),
        Some((true, OrderOutcomeStatus::Accepted))
    );
    assert!(!state.settles_child());
    assert_eq!(
        replay(&[LegEvent::Working, LegEvent::Submitting]),
        LegState::Working
    );
}

fn random_replays_agree_in_every_order(prng: &mut Prng) {
    let _ = prng;
    for seed in 0..2_000_u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut events = (0..rng.gen_range(1..6))
            .map(|_| EVENTS[rng.gen_range(0..EVENTS.len())])
            .collect::<Vec<_>>();
        let expected = replay(&events);
        for _ in 0..8 {
            for index in (1..events.len()).rev() {
                events.swap(index, rng.gen_range(0..=index));
            }
            assert_eq!(
                replay(&events),
                expected,
                "seed {seed}: {events:?} disagrees with another order"
            );
        }
    }
}

fn every_state_pair_joins_the_same_in_either_order(prng: &mut Prng) {
    let _ = prng;
    let states = EVENTS
        .iter()
        .map(|event| event.state())
        .chain([LegState::Open])
        .collect::<Vec<_>>();
    for a in &states {
        for b in &states {
            let ab = a.facts().join(b.facts()).state();
            assert_eq!(ab, b.facts().join(a.facts()).state(), "{a:?} {b:?}");
            for c in &states {
                assert_eq!(
                    ab.facts().join(c.facts()).state(),
                    a.facts()
                        .join(b.facts().join(c.facts()).state().facts())
                        .state(),
                    "{a:?} {b:?} {c:?}"
                );
            }
        }
    }
}

fn random_replays_keep_terminal_states_and_fills(prng: &mut Prng) {
    let _ = prng;
    for seed in 0..2_000_u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut state = LegState::default();
        let mut terminal = false;
        let mut seen_execution = false;
        let mut seen_stop = false;
        let mut filled = false;
        for _ in 0..rng.gen_range(1..24) {
            let event = EVENTS[rng.gen_range(0..EVENTS.len())];
            let before = state;
            state = state.after(event);
            seen_execution |= matches!(
                event,
                LegEvent::Executed
                    | LegEvent::Filled
                    | LegEvent::Ending { executed: true }
                    | LegEvent::CancelPending { executed: true }
                    | LegEvent::Cancelled { executed: true }
                    | LegEvent::Inactive { executed: true }
            );
            seen_stop |= !matches!(
                event,
                LegEvent::Submitting | LegEvent::Working | LegEvent::Executed | LegEvent::Filled
            );
            filled |= event == LegEvent::Filled;
            assert!(
                !terminal || is_terminal(state),
                "seed {seed}: {before:?} left a terminal state for {state:?} on {event:?}"
            );
            assert!(
                !executed(before) || executed(state),
                "seed {seed}: {before:?} lost its execution on {event:?}"
            );
            assert_eq!(
                executed(state),
                seen_execution,
                "seed {seed}: {state:?} after {event:?}"
            );
            assert_eq!(state == LegState::Filled, filled, "seed {seed}: {event:?}");
            assert_eq!(
                stopped(state),
                seen_stop && !filled,
                "seed {seed}: {state:?} after {event:?}"
            );
            if seen_stop && !filled {
                assert!(
                    !matches!(
                        state.protection(LegState::Filled),
                        ProtectionStatus::Attached | ProtectionStatus::Pending
                    ),
                    "seed {seed}: {state:?} reports working protection"
                );
            }
            terminal = is_terminal(state);
        }
    }
}
