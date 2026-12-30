//! Tracked steers: steers sent with `trackSteer: true` are held out of the
//! provider's immediate steer path until their turn boundary and can be
//! withdrawn before they are read.
//!
//! Two transports share the same `waitingSteers`, withdrawal and
//! undelivered-row bookkeeping. Non-Pi providers use the daemon-side hold
//! baseline: the prompt is kept here and released one per successful turn
//! end. Pi's bridge queues the steer in its extension (`steer_queue`) and
//! reports release/read over the event stream; the daemon must not also
//! release or deliver that prompt.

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

/// Where a tracked steer is in its lifecycle. Only [`Held`](Self::Held) and
/// [`Released`](Self::Released) steers appear in `waitingSteers`; read
/// markers stay for late withdrawal queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SteerState {
    /// A Pi bridge `steer_queue` request in flight, not yet confirmed.
    Pending,
    /// Held, not yet released to the inbox or provider.
    Held,
    /// Released to the inbox/provider and not yet consumed (no row yet).
    Released,
    /// A turn-end drop whose undelivered row is recorded. Kept so a bridge
    /// event that raced the turn end can still redeem it as delivered.
    Undelivered,
    /// Consumed: its `user_message` row is recorded.
    Read,
}

#[derive(Debug, Clone)]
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
    /// Whether the provider bridge reports release and read events for this
    /// steer (Pi's `steer_released` / `submitted_user_entry`).
    pub(super) reports_settlement: bool,
    /// The timeline row written when a turn-end drop marked this undelivered.
    pub(super) undelivered_row: Option<u64>,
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
            reports_settlement: false,
            undelivered_row: None,
        }
    }

    pub(super) fn provider(
        prompt: Prompt<Body>,
        turn_id: String,
        sent_at: String,
        attachments: Option<Vec<BTreeMap<String, Value>>>,
    ) -> Self {
        Self {
            state: SteerState::Pending,
            reports_settlement: true,
            ..Self::new(prompt, turn_id, sent_at, attachments)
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
        .filter(|held| matches!(held.state, SteerState::Held | SteerState::Released))
        .map(HeldSteer::waiting)
        .collect()
}

pub(super) fn sync_waiting_steers(daemon: &Daemon, agent_id: &str, waiting: &[WaitingSteer]) {
    super::update(daemon, agent_id, |agent| {
        agent.waiting_steers = (!waiting.is_empty()).then(|| waiting.to_vec());
    });
}

/// Releases the oldest unreleased daemon-held steer, moving its prompt out
/// for delivery. Provider-managed steers are released by their bridge.
pub(super) fn release_one(held: &mut VecDeque<HeldSteer>) -> Option<Prompt<Body>> {
    let held = held.iter_mut().find(|held| {
        !held.reports_settlement && matches!(held.state, SteerState::Held | SteerState::Pending)
    })?;
    held.state = SteerState::Released;
    held.prompt.take()
}

/// What a Pi bridge release did to the tracked steer.
pub(super) enum ProviderRelease {
    /// A live steer moved to [`SteerState::Released`] and stays in waiting.
    Released,
    /// A turn-end undelivered tombstone was redeemed as delivered.
    Redeemed(HeldSteer),
}

/// Pi's bridge handed a queued steer to Pi.
pub(super) fn provider_release(
    held: &mut VecDeque<HeldSteer>,
    id: &str,
) -> Option<ProviderRelease> {
    let index = held.iter().rposition(|held| {
        held.reports_settlement
            && held.message_id == id
            && matches!(
                held.state,
                SteerState::Pending | SteerState::Held | SteerState::Undelivered
            )
    })?;
    match held[index].state {
        SteerState::Pending | SteerState::Held => {
            held[index].state = SteerState::Released;
            Some(ProviderRelease::Released)
        }
        SteerState::Undelivered => {
            held[index].state = SteerState::Read;
            held[index].prompt = None;
            let read = held[index].clone();
            prune_tombstones(held);
            Some(ProviderRelease::Redeemed(read))
        }
        _ => None,
    }
}

/// What a Pi submitted user entry did to the tracked steer.
pub(super) struct ProviderSubmitted {
    pub(super) steer: HeldSteer,
    /// The row was already written as undelivered and must be amended rather
    /// than appended.
    pub(super) amend_undelivered: bool,
}

/// Pi stored the submitted user entry for the tracked steer `id`, settling
/// it as read. Returns the old record for the timeline row.
pub(super) fn provider_submitted(
    held: &mut VecDeque<HeldSteer>,
    id: &str,
) -> Option<ProviderSubmitted> {
    let index = held.iter().rposition(|held| {
        held.reports_settlement
            && held.message_id == id
            && matches!(held.state, SteerState::Released | SteerState::Undelivered)
    })?;
    let amend_undelivered = held[index].state == SteerState::Undelivered;
    let read = held[index].clone();
    held[index].state = SteerState::Read;
    held[index].prompt = None;
    prune_tombstones(held);
    Some(ProviderSubmitted {
        steer: read,
        amend_undelivered,
    })
}

/// What a turn end did to bridge-managed steers: unreleased ones are dropped
/// (the bridge clears them at `agent_settled`), released ones count as read
/// (Pi read every steer it was handed). A Stop/cancel drops every bridge
/// steer before the turn ends, so callers settle those first.
pub(super) struct ProviderTurnEnd {
    pub(super) dropped: Vec<HeldSteer>,
    pub(super) read: Vec<HeldSteer>,
}

pub(super) fn settle_provider_on_end(held: &mut VecDeque<HeldSteer>) -> ProviderTurnEnd {
    let mut dropped = Vec::new();
    let mut read = Vec::new();
    let mut kept = VecDeque::new();
    for mut steer in held.drain(..) {
        if !steer.reports_settlement {
            kept.push_back(steer);
            continue;
        }
        match steer.state {
            SteerState::Pending | SteerState::Held => {
                steer.prompt = None;
                steer.state = SteerState::Undelivered;
                dropped.push(steer.clone());
                kept.push_back(steer);
            }
            SteerState::Released => {
                let seen = steer.clone();
                steer.state = SteerState::Read;
                steer.prompt = None;
                kept.push_back(steer);
                read.push(seen);
            }
            SteerState::Undelivered | SteerState::Read => kept.push_back(steer),
        }
    }
    *held = kept;
    prune_tombstones(held);
    ProviderTurnEnd { dropped, read }
}

/// Removes and returns the steers that were never released.
pub(super) fn take_unreleased(held: &mut VecDeque<HeldSteer>) -> Vec<HeldSteer> {
    let mut dropped = Vec::new();
    let mut kept = VecDeque::new();
    for steer in held.drain(..) {
        if matches!(steer.state, SteerState::Pending | SteerState::Held) {
            dropped.push(steer);
        } else {
            kept.push_back(steer);
        }
    }
    *held = kept;
    dropped
}

/// Removes every steer still waiting (released or not), leaving settled
/// tombstones behind, for an agent that is archived or otherwise cleared.
pub(super) fn take_all(held: &mut VecDeque<HeldSteer>) -> Vec<HeldSteer> {
    (held.drain(..))
        .filter(|steer| !matches!(steer.state, SteerState::Read | SteerState::Undelivered))
        .collect()
}

/// A released tracked steer whose user_message row was recorded is read.
pub(super) fn settle_read(daemon: &Daemon, agent_id: &str, state: &mut RunState, message_id: &str) {
    let Some(held) = state.held_steers.iter_mut().rev().find(|held| {
        held.message_id == message_id
            && !matches!(held.state, SteerState::Read | SteerState::Undelivered)
    }) else {
        return;
    };
    held.state = SteerState::Read;
    held.prompt = None;
    prune_tombstones(&mut state.held_steers);
    sync_waiting_steers(daemon, agent_id, &waiting_steers(&state.held_steers));
}

fn prune_tombstones(held: &mut VecDeque<HeldSteer>) {
    let mut settled = held
        .iter()
        .filter(|held| matches!(held.state, SteerState::Read | SteerState::Undelivered))
        .count();
    let mut index = 0;
    while settled > REMEMBERED_READS && index < held.len() {
        if matches!(
            held[index].state,
            SteerState::Read | SteerState::Undelivered
        ) {
            held.remove(index);
            settled -= 1;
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
        SteerState::Undelivered => WithdrawResolution::NotFound,
        SteerState::Pending | SteerState::Held => {
            if !cancel_accepted() {
                return WithdrawResolution::Refused;
            }
            held.remove(index);
            WithdrawResolution::Withdrawn
        }
    }
}

/// Amends a recorded undelivered row once a late bridge event shows the
/// steer was delivered.
pub(super) fn amend_undelivered(daemon: &Daemon, agent_id: &str, seq: u64) {
    daemon.apply(|store| {
        let event = store.amend_undelivered_row(agent_id, seq);
        ((), event.into_iter().collect())
    });
}

/// Marks each dropped steer as an undelivered `user_message` row, in order,
/// returning each row's seq when written.
pub(super) fn record_undelivered(
    daemon: &Daemon,
    agent_id: &str,
    dropped: &[HeldSteer],
) -> Vec<Option<u64>> {
    let mut rows = Vec::with_capacity(dropped.len());
    for held in dropped {
        let mut item = held.user_message.clone();
        item["undelivered"] = true.into();
        let seq = daemon.apply(|store| {
            let event = store.append_timeline(
                agent_id,
                item,
                Some(held.turn_id.clone()),
                crate::clock::now_iso(),
            );
            let seq = event.as_ref().and_then(|event| match event {
                crate::store::StoreEvent::Timeline { row, .. } => Some(row.seq),
                _ => None,
            });
            (seq, event.into_iter().collect())
        });
        rows.push(seq);
    }
    rows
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
            reports_settlement: false,
            undelivered_row: None,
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
    fn waiting_lists_held_and_released_but_not_pending_or_read_markers() {
        let list = || {
            VecDeque::from([
                held("a", SteerState::Pending),
                held("b", SteerState::Held),
                held("c", SteerState::Released),
                held("d", SteerState::Read),
            ])
        };
        let held = list();
        let waiting: Vec<String> = waiting_steers(&held)
            .into_iter()
            .map(|steer| steer.message_id)
            .collect();
        assert_eq!(waiting, ["b", "c"]);
        assert_eq!(take_unreleased(&mut list()).len(), 2);
        assert_eq!(take_all(&mut list()).len(), 3);
    }

    #[test]
    fn provider_steers_release_read_and_settle_at_turn_end() {
        let mut provider = held("p", SteerState::Pending);
        provider.reports_settlement = true;
        let mut list = VecDeque::from([provider]);
        assert_eq!(waiting_steers(&list).len(), 0);
        assert!(matches!(
            provider_release(&mut list, "p"),
            Some(ProviderRelease::Released)
        ));
        assert_eq!(list[0].state, SteerState::Released);
        assert_eq!(waiting_steers(&list).len(), 1);
        let read = provider_submitted(&mut list, "p").expect("matched");
        assert!(!read.amend_undelivered);
        assert_eq!(read.steer.state, SteerState::Released);
        assert_eq!(list[0].state, SteerState::Read);
        assert_eq!(waiting_steers(&list).len(), 0);

        let mut list = VecDeque::from([
            {
                let mut s = held("dropped", SteerState::Held);
                s.reports_settlement = true;
                s
            },
            {
                let mut s = held("taken", SteerState::Released);
                s.reports_settlement = true;
                s
            },
            held("daemon", SteerState::Held),
        ]);
        let settled = settle_provider_on_end(&mut list);
        assert_eq!(settled.dropped.len(), 1);
        assert_eq!(settled.read.len(), 1);
        assert_eq!(
            list.len(),
            3,
            "dropped and read tombstones, and the daemon steer"
        );
        assert_eq!(
            list.iter()
                .find(|steer| steer.message_id == "dropped")
                .unwrap()
                .state,
            SteerState::Undelivered
        );
        assert!(release_one(&mut list).is_none());
        assert_eq!(
            list.iter()
                .find(|steer| steer.message_id == "daemon")
                .unwrap()
                .state,
            SteerState::Released
        );
    }

    #[test]
    fn provider_submitted_requires_a_released_id_not_text() {
        let provider = |id: &str, text: &str, state: SteerState| {
            let mut s = held(id, state);
            s.text = text.into();
            s.reports_settlement = true;
            s
        };
        let mut list = VecDeque::from([
            provider("held", "same", SteerState::Held),
            provider("pending", "same", SteerState::Pending),
            provider("released", "same", SteerState::Released),
        ]);
        assert!(provider_submitted(&mut list, "held").is_none());
        assert!(provider_submitted(&mut list, "pending").is_none());
        assert!(provider_submitted(&mut list, "missing").is_none());
        assert!(provider_submitted(&mut list, "released").is_some());
        assert!(provider_submitted(&mut list, "released").is_none());
        assert_eq!(list[1].state, SteerState::Pending);

        let mut empty = VecDeque::from([
            provider("image", "", SteerState::Released),
            provider("ordinary-text", "same", SteerState::Released),
        ]);
        assert!(provider_submitted(&mut empty, "same").is_none());
        assert!(provider_submitted(&mut empty, "image").is_some());
    }
}
