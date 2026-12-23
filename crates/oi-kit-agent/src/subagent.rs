use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use futures::future::{self, Either};
use futures::stream::{self, SelectAll, StreamExt};
use futures::FutureExt;
use oi_kit_provider_types::conversation::message::Message;
use oi_kit_provider_types::conversation::Conversation;
use oi_kit_provider_types::maybe_send::{MaybeSend, MaybeSync};
use tokio::sync::{Mutex, Notify};

use crate::operation::{
    applied, ends_turn, not_applicable, trailing_error, Emitter, Operation, OperationResult,
    OperationStream,
};
use crate::steer::SteerQueue;

const OPERATION_NAME: &str = "foreground_subagent";
const DELIVERED: &str = "delivered";
const CANCELLED: &str = "cancelled";
const WAKE: &str = "wake";
const ENDED_WITHOUT_OUTCOME: &str = "it ended without an outcome";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubagentOutcome {
    Completed(String),
    Failed(String),
    Cancelled,
}

#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum SubagentUpdate {
    /// Shown to the user without entering the parent's conversation.
    ToParent(Message),
    /// Added to the parent's conversation. The parent answers it before it goes back to
    /// waiting for its subagents.
    Wake(Message),
    Finished(SubagentOutcome),
}

/// Whether `message` is a result or message of a subagent, added to the parent's conversation.
pub(crate) fn is_subagent_update(message: &Message) -> bool {
    [DELIVERED, WAKE].into_iter().any(|key| {
        message
            .metadata
            .operation_note(OPERATION_NAME, key)
            .is_some()
    })
}

/// The message the parent still has to answer: a [`SubagentUpdate::Wake`] or user guidance
/// that arrived while its subagents were running.
fn unanswered(conversation: &Conversation) -> Option<usize> {
    let messages = conversation.messages();
    let wake = messages.iter().rposition(|message| {
        message
            .metadata
            .operation_note(OPERATION_NAME, WAKE)
            .is_some()
            || message.metadata.steer
    })?;
    let since_wake = &messages[wake..];
    let answered = since_wake.iter().enumerate().any(|(index, message)| {
        let same_turn_continues = since_wake
            .get(index + 1)
            .is_some_and(|next| next.role == rmcp::model::Role::Assistant);
        !same_turn_continues && ends_turn(std::slice::from_ref(message))
    });
    (!answered).then_some(wake)
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait SubagentRunner<S>: MaybeSend + MaybeSync {
    /// Returns every subagent session ID that `message` asks to run, even if that subagent
    /// has already run. `SubagentOperation` calls this for every message in the parent
    /// conversation and decides which still need to run.
    fn requested_subagent_session_ids(&self, parent_session: &S, message: &Message) -> Vec<String>;

    /// Whether the parent keeps working while this subagent, requested by `message`, runs.
    /// The parent only waits for it once it has nothing else to do.
    fn runs_in_background(&self, _message: &Message, _subagent_session_id: &str) -> bool {
        false
    }

    /// Updates are only read while the parent is between steps. A runner that has something
    /// for the user in the meantime sends it through `emit`.
    async fn start(
        &self,
        parent_session: &S,
        subagent_session_id: &str,
        emit: &Emitter,
    ) -> OperationStream<'static, SubagentUpdate>;

    fn on_subagent_finished(
        &self,
        _subagent_session_id: &str,
        _outcome: &SubagentOutcome,
        _remaining: usize,
        _emit: &Emitter,
    ) {
    }

    /// Called when the parent is stopped, for every subagent that did not finish, including
    /// those that never started.
    fn on_subagents_cancelled(&self, _subagent_session_ids: &[String]) {}
}

fn finished_subagent_session_ids(message: &Message) -> impl Iterator<Item = &str> {
    let delivered = message
        .metadata
        .operation_note(OPERATION_NAME, DELIVERED)
        .and_then(serde_json::Value::as_str);
    let cancelled = message
        .metadata
        .operation_note(OPERATION_NAME, CANCELLED)
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str);
    delivered.into_iter().chain(cancelled)
}

fn subagent_label(subagent_session_id: &str) -> String {
    format!("Subagent {subagent_session_id}")
}

fn subagent_result_message(
    subagent_session_id: &str,
    outcome: &SubagentOutcome,
) -> Option<Message> {
    let label = subagent_label(subagent_session_id);
    let text = match outcome {
        SubagentOutcome::Completed(output) => format!("{label} completed: {output}"),
        SubagentOutcome::Failed(reason) => format!("{label} failed: {reason}"),
        SubagentOutcome::Cancelled => {
            return subagent_cancelled_message(&[subagent_session_id.to_string()])
        }
    };
    let mut message = Message::user().with_text(text).with_visibility(false, true);
    message.metadata.set_operation_note(
        OPERATION_NAME,
        DELIVERED,
        serde_json::json!(subagent_session_id),
    );
    Some(message)
}

fn subagent_cancelled_message(subagent_session_ids: &[String]) -> Option<Message> {
    if subagent_session_ids.is_empty() {
        return None;
    }
    let text = subagent_session_ids
        .iter()
        .map(|subagent_session_id| {
            format!(
                "{} was cancelled before it finished.",
                subagent_label(subagent_session_id)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let mut message = Message::user().with_text(text).with_visibility(false, true);
    message.metadata.set_operation_note(
        OPERATION_NAME,
        CANCELLED,
        serde_json::json!(subagent_session_ids),
    );
    Some(message)
}

fn tracked_updates(
    subagent_session_id: String,
    updates: OperationStream<'static, SubagentUpdate>,
) -> OperationStream<'static, (String, SubagentUpdate)> {
    Box::pin(stream::unfold(Some(updates), move |updates| {
        let subagent_session_id = subagent_session_id.clone();
        async move {
            let mut updates = updates?;
            let update = updates.next().await.unwrap_or_else(|| {
                SubagentUpdate::Finished(SubagentOutcome::Failed(ENDED_WITHOUT_OUTCOME.to_string()))
            });
            let rest = match update {
                SubagentUpdate::Finished(_) => None,
                SubagentUpdate::ToParent(_) | SubagentUpdate::Wake(_) => Some(updates),
            };
            Some(((subagent_session_id, update), rest))
        }
    }))
}

#[derive(Default)]
struct Running {
    subagent_session_ids: HashSet<String>,
    subagent_runs: SelectAll<OperationStream<'static, (String, SubagentUpdate)>>,
}

/// The subagents a [`SubagentOperation`] has running. Dropping the last clone stops them, so
/// a caller that rebuilds its operations in the middle of a turn keeps one.
#[derive(Clone, Default)]
pub struct SubagentRuns(Arc<Mutex<Running>>);

impl SubagentRuns {
    pub async fn is_empty(&self) -> bool {
        self.0.lock().await.subagent_session_ids.is_empty()
    }
}

struct PendingSubagent {
    session_id: String,
    background: bool,
    requested_at: usize,
}

pub struct SubagentOperation<S> {
    runner: Arc<dyn SubagentRunner<S>>,
    runs: SubagentRuns,
    max_concurrency: NonZeroUsize,
    steer: Option<(SteerQueue, Arc<Notify>)>,
}

impl<S> SubagentOperation<S> {
    pub fn new(runner: Arc<dyn SubagentRunner<S>>) -> Self {
        Self {
            runner,
            runs: SubagentRuns::default(),
            max_concurrency: NonZeroUsize::MAX,
            steer: None,
        }
    }

    pub fn with_runs(mut self, runs: SubagentRuns) -> Self {
        self.runs = runs;
        self
    }

    /// Limits how many subagents run at once; additional subagents remain pending.
    pub fn with_max_concurrency(mut self, max_concurrency: NonZeroUsize) -> Self {
        self.max_concurrency = max_concurrency;
        self
    }

    /// Lets user guidance interrupt the wait for subagents. `arrived` is notified after each
    /// message pushed to `queue`; a later [`crate::steer::SteerOperation`] takes them.
    pub fn with_steer(mut self, queue: SteerQueue, arrived: Arc<Notify>) -> Self {
        self.steer = Some((queue, arrived));
        self
    }

    async fn steered(&self) {
        let Some((queue, arrived)) = &self.steer else {
            return future::pending().await;
        };
        while queue.lock().await.is_empty() {
            arrived.notified().await;
        }
    }

    fn pending_subagents(&self, session: &S, conversation: &Conversation) -> Vec<PendingSubagent> {
        let mut pending: Vec<PendingSubagent> = Vec::new();
        for (requested_at, message) in conversation.messages().iter().enumerate() {
            for finished in finished_subagent_session_ids(message) {
                pending.retain(|pending| pending.session_id != finished);
            }
            for session_id in self.runner.requested_subagent_session_ids(session, message) {
                if !pending
                    .iter()
                    .any(|pending| pending.session_id == session_id)
                {
                    pending.push(PendingSubagent {
                        background: self.runner.runs_in_background(message, &session_id),
                        session_id,
                        requested_at,
                    });
                }
            }
        }
        pending
    }

    fn deliver<E: From<Message>>(
        &self,
        subagent_session_id: &str,
        outcome: &SubagentOutcome,
        remaining: usize,
        emit: &Emitter,
    ) -> Option<E> {
        let message = subagent_result_message(subagent_session_id, outcome)?;
        self.runner
            .on_subagent_finished(subagent_session_id, outcome, remaining, emit);
        Some(E::from(message))
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S, E> Operation<S, E> for SubagentOperation<S>
where
    S: MaybeSend + MaybeSync + 'static,
    E: From<Message> + MaybeSend + 'static,
{
    fn name(&self) -> &'static str {
        OPERATION_NAME
    }

    async fn finalize_cancellation(
        &self,
        session: &S,
        conversation: &Conversation,
        emit: &Emitter,
    ) -> Vec<E> {
        let mut stopped = std::mem::take(&mut *self.runs.0.lock().await);
        let pending = self.pending_subagents(session, conversation);
        let mut effects = Vec::new();
        let mut delivered = HashSet::new();
        while let Some((subagent_session_id, update)) =
            stopped.subagent_runs.next().now_or_never().flatten()
        {
            let outcome = match update {
                SubagentUpdate::ToParent(_) => continue,
                SubagentUpdate::Wake(message) => {
                    effects.push(E::from(message));
                    continue;
                }
                SubagentUpdate::Finished(outcome) => outcome,
            };
            if outcome == SubagentOutcome::Cancelled {
                continue;
            }
            let remaining = pending.len().saturating_sub(delivered.len() + 1);
            if let Some(effect) = self.deliver(&subagent_session_id, &outcome, remaining, emit) {
                delivered.insert(subagent_session_id);
                effects.push(effect);
            }
        }
        drop(stopped);

        let cancelled: Vec<String> = pending
            .into_iter()
            .map(|pending| pending.session_id)
            .filter(|subagent_session_id| !delivered.contains(subagent_session_id))
            .collect();
        self.runner.on_subagents_cancelled(&cancelled);
        effects.extend(subagent_cancelled_message(&cancelled).map(E::from));
        effects
    }

    async fn run(
        &self,
        session: &S,
        conversation: &Conversation,
        emit: &Emitter,
    ) -> Result<OperationResult<E>> {
        if trailing_error(conversation).is_some() {
            return not_applicable();
        }
        let pending = self.pending_subagents(session, conversation);
        let remaining = pending.len().saturating_sub(1);

        let mut running = self.runs.0.lock().await;
        for subagent_session_id in pending.iter().map(|pending| &pending.session_id) {
            if running.subagent_session_ids.len() >= self.max_concurrency.get() {
                break;
            }
            if running.subagent_session_ids.contains(subagent_session_id) {
                continue;
            }
            let updates = self.runner.start(session, subagent_session_id, emit).await;
            running
                .subagent_session_ids
                .insert(subagent_session_id.clone());
            running
                .subagent_runs
                .push(tracked_updates(subagent_session_id.clone(), updates));
        }

        let only_background = pending.iter().all(|pending| pending.background);
        let is_answering = unanswered(conversation).is_some_and(|since| {
            !pending
                .iter()
                .any(|pending| !pending.background && pending.requested_at > since)
        });
        let parent_is_busy =
            is_answering || (only_background && !ends_turn(conversation.messages()));

        loop {
            let next = running.subagent_runs.next();
            let update = if parent_is_busy {
                next.now_or_never().flatten()
            } else {
                match future::select(pin!(self.steered()), next).await {
                    Either::Left(_) => return not_applicable(),
                    Either::Right((update, _)) => update,
                }
            };
            let Some((subagent_session_id, update)) = update else {
                return not_applicable();
            };
            let outcome = match update {
                SubagentUpdate::ToParent(message) => {
                    emit.message(message);
                    continue;
                }
                SubagentUpdate::Wake(mut message) => {
                    message.metadata.set_operation_note(
                        OPERATION_NAME,
                        WAKE,
                        serde_json::json!(true),
                    );
                    return applied([E::from(message)]);
                }
                SubagentUpdate::Finished(outcome) => outcome,
            };
            running.subagent_session_ids.remove(&subagent_session_id);
            if let Some(effect) = self.deliver(&subagent_session_id, &outcome, remaining, emit) {
                return applied([effect]);
            }
        }
    }
}
