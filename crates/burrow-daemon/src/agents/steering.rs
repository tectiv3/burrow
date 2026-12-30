//! Daemon-side hold for tracked steers: steers sent with `trackSteer: true`
//! are kept out of the provider's immediate steer path and released one per
//! turn boundary. This is the transport-independent baseline; a provider
//! bridge with native steer queues can replace the transport without changing
//! `waitingSteers`, withdrawal or undelivered rows.
//!
//! Pi's native bridge ops (`steer_queue`/`steer_withdraw`/`steer_clear` from
//! unit 4b) plug in through `SessionControl::steer_withdraw`: [`withdraw`]
//! takes the provider's cancel result, so a refused bridge cancel maps to
//! [`WithdrawResolution::Refused`] instead of assuming the hold can always
//! be dropped.

use std::collections::{BTreeMap, VecDeque};

use burrow_protocol::directory::WaitingSteer;
use serde_json::Value;

use super::cell::RunState;
use super::envelope::Body;
use super::inbox::Prompt;
use super::live::RunGuard;
use crate::daemon::Daemon;

pub(super) const STEER_DROPPED: &str = "The turn ended before the steer was delivered";

/// How many read markers stay available to answer a late withdrawal.
const REMEMBERED_READS: usize = 256;

/// Where a tracked steer is in its lifecycle. Only [`Waiting`](Self::Held)
/// and [`Released`](Self::Released) steers appear in `waitingSteers`; read
/// markers stay for late withdrawal queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SteerState {
    /// Held, not yet released to the inbox or provider.
    Held,
    /// Released to the inbox/provider and not yet consumed (no row yet).
    Released,
    /// Consumed: its `user_message` row is recorded.
    Read,
}

pub(super) struct HeldSteer {
    pub(super) message_id: String,
    pub(super) text: String,
    pub(super) attachments: Option<Vec<BTreeMap<String, Value>>>,
    pub(super) sent_at: String,
    pub(super) user_message: Value,
    /// The turn the steer was sent into, for an undelivered row when a later
    /// turn drops it.
    pub(super) turn_id: String,
    pub(super) prompt: Option<Prompt<Body>>,
    pub(super) state: SteerState,
}

impl HeldSteer {
    pub(super) fn new(
        prompt: Prompt<Body>,
        turn_id: String,
        sent_at: String,
        attachments: Option<Vec<BTreeMap<String, Value>>>,
    ) -> Self {
        Self {
            message_id: prompt.id.clone(),
            text: prompt.body.text.clone(),
            attachments,
            sent_at,
            user_message: prompt.body.user_message.clone(),
            turn_id,
            prompt: Some(prompt),
            state: SteerState::Held,
        }
    }

    pub(super) fn waiting(&self) -> WaitingSteer {
        WaitingSteer {
            message_id: self.message_id.clone(),
            text: self.text.clone(),
            attachments: self.attachments.clone(),
            sent_at: self.sent_at.clone(),
        }
    }
}

pub(super) fn waiting_steers(held: &VecDeque<HeldSteer>) -> Vec<WaitingSteer> {
    held.iter()
        .filter(|held| held.state != SteerState::Read)
        .map(HeldSteer::waiting)
        .collect()
}

pub(super) fn sync_waiting_steers(daemon: &Daemon, agent_id: &str, waiting: &[WaitingSteer]) {
    super::update(daemon, agent_id, |agent| {
        agent.waiting_steers = (!waiting.is_empty()).then(|| waiting.to_vec());
    });
}

/// Releases the oldest unreleased steer, moving its prompt out for delivery.
pub(super) fn release_one(held: &mut VecDeque<HeldSteer>) -> Option<Prompt<Body>> {
    let held = held
        .iter_mut()
        .find(|held| held.state == SteerState::Held)?;
    held.state = SteerState::Released;
    held.prompt.take()
}

/// Removes and returns the steers that were never released.
pub(super) fn take_unreleased(held: &mut VecDeque<HeldSteer>) -> Vec<HeldSteer> {
    let mut dropped = Vec::new();
    let mut kept = VecDeque::new();
    for steer in held.drain(..) {
        if steer.state == SteerState::Held {
            dropped.push(steer);
        } else {
            kept.push_back(steer);
        }
    }
    *held = kept;
    dropped
}

/// Removes every steer still waiting (released or not) and read tombstones,
/// for an agent that is archived or otherwise cleared.
pub(super) fn take_all(held: &mut VecDeque<HeldSteer>) -> Vec<HeldSteer> {
    (held.drain(..))
        .filter(|steer| steer.state != SteerState::Read)
        .collect()
}

/// A released tracked steer whose user_message row was recorded is read.
pub(super) fn settle_read(daemon: &Daemon, agent_id: &str, state: &mut RunState, message_id: &str) {
    let Some(held) = state
        .held_steers
        .iter_mut()
        .rev()
        .find(|held| held.message_id == message_id && held.state != SteerState::Read)
    else {
        return;
    };
    held.state = SteerState::Read;
    held.prompt = None;
    prune_reads(&mut state.held_steers);
    sync_waiting_steers(daemon, agent_id, &waiting_steers(&state.held_steers));
}

fn prune_reads(held: &mut VecDeque<HeldSteer>) {
    let mut reads = held
        .iter()
        .filter(|held| held.state == SteerState::Read)
        .count();
    let mut index = 0;
    while reads > REMEMBERED_READS && index < held.len() {
        if held[index].state == SteerState::Read {
            held.remove(index);
            reads -= 1;
        } else {
            index += 1;
        }
    }
}

/// [`settle_read`] for a caller holding a live run guard; orphan sessions
/// touch none of the agent's record.
pub(super) fn settle_read_guard(
    daemon: &Daemon,
    agent_id: &str,
    state: &mut RunGuard<'_>,
    message_id: &str,
) {
    if matches!(state, RunGuard::Cell(_)) {
        settle_read(daemon, agent_id, state, message_id);
    }
}

/// What trying to withdraw a tracked steer resolved to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WithdrawResolution {
    Withdrawn,
    Read,
    Released,
    Refused,
    NotFound,
}

/// Resolves a withdrawal: a consuming steer is `read`, a released one is
/// `released`, and an unreleased one is removed only when the transport's
/// cancel accepts it (otherwise `refused`).
pub(super) fn withdraw(
    held: &mut VecDeque<HeldSteer>,
    message_id: &str,
    cancel_accepted: impl FnOnce() -> bool,
) -> WithdrawResolution {
    let Some(index) = held.iter().rposition(|held| held.message_id == message_id) else {
        return WithdrawResolution::NotFound;
    };
    match held[index].state {
        SteerState::Read => WithdrawResolution::Read,
        SteerState::Released => WithdrawResolution::Released,
        SteerState::Held => {
            if !cancel_accepted() {
                return WithdrawResolution::Refused;
            }
            held.remove(index);
            WithdrawResolution::Withdrawn
        }
    }
}

/// Marks each dropped steer as an undelivered `user_message` row, in order.
pub(super) fn record_undelivered(daemon: &Daemon, agent_id: &str, dropped: &[HeldSteer]) {
    for held in dropped {
        let mut item = held.user_message.clone();
        item["undelivered"] = true.into();
        super::record(daemon, agent_id, Some(held.turn_id.clone()), item);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(id: &str, state: SteerState) -> HeldSteer {
        HeldSteer {
            message_id: id.into(),
            text: id.into(),
            attachments: None,
            sent_at: "2026-01-01T00:00:00Z".into(),
            user_message: serde_json::json!({"type": "user_message", "messageId": id}),
            turn_id: "t1".into(),
            prompt: None,
            state,
        }
    }

    #[test]
    fn withdrawal_resolves_each_lifecycle_state_and_refusal() {
        let mut steer = VecDeque::from([held("held", SteerState::Held)]);
        assert_eq!(
            withdraw(&mut steer, "held", || false),
            WithdrawResolution::Refused
        );
        assert_eq!(steer.len(), 1, "a refused cancel keeps the steer");

        let mut steer = VecDeque::from([held("held", SteerState::Held)]);
        assert_eq!(
            withdraw(&mut steer, "held", || true),
            WithdrawResolution::Withdrawn
        );
        assert!(steer.is_empty());

        let mut steer = VecDeque::from([
            held("released", SteerState::Released),
            held("read", SteerState::Read),
        ]);
        assert_eq!(
            withdraw(&mut steer, "released", || false),
            WithdrawResolution::Released
        );
        assert_eq!(
            withdraw(&mut steer, "read", || false),
            WithdrawResolution::Read
        );
        assert_eq!(
            withdraw(&mut steer, "missing", || false),
            WithdrawResolution::NotFound
        );
    }

    #[test]
    fn waiting_lists_held_and_released_but_not_read_markers() {
        let list = || {
            VecDeque::from([
                held("a", SteerState::Held),
                held("b", SteerState::Released),
                held("c", SteerState::Read),
            ])
        };
        let held = list();
        let waiting: Vec<String> = waiting_steers(&held)
            .into_iter()
            .map(|steer| steer.message_id)
            .collect();
        assert_eq!(waiting, ["a", "b"]);
        assert_eq!(take_unreleased(&mut list()).len(), 1);
        assert_eq!(take_all(&mut list()).len(), 2);
    }
}
