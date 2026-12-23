use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use futures::stream::BoxStream;
use tokio::sync::watch;
use tracing::warn;

use super::protocol::{Event, EventId, RunOutcome, SessionEvent};
use crate::conversation::message::{Message, MessageContent};
use crate::conversation::Conversation;

const MAX_EVENTS: usize = 10_000;
const MAX_BYTES: usize = 8 * 1024 * 1024;

/// Matches no buffer, so a client that reconnects with it gets a new `Reset`.
const INCOMPLETE_RESET: EventId = EventId { epoch: 0, seq: 0 };

/// The events of one session, numbered from 1 and kept until newer ones push them out.
/// Subscribers read it at their own pace, so appending never waits for a client.
pub(super) struct EventBuffer {
    epoch: u64,
    max_events: usize,
    max_bytes: usize,
    state: Mutex<State>,
    changed: watch::Sender<()>,
}

struct State {
    entries: VecDeque<Entry>,
    bytes: usize,
    last_seq: u64,
    active_run_id: Option<String>,
    /// Requests nobody answered yet. The conversation has no copy of a subagent's approval
    /// request or of a form, and `entries` may drop it long before it is answered.
    unanswered: Vec<Unanswered>,
    /// `last_seq` after the latest `invalidate`.
    invalidated_at: u64,
    closed: bool,
}

struct Unanswered {
    requests: Vec<Request>,
    event: Arc<Event>,
}

/// Something a message asks the user.
#[derive(Debug, Clone)]
pub(super) struct Request {
    pub(super) id: String,
    pub(super) kind: RequestKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RequestKind {
    /// Its id is that of the tool call, so the tool's response settles it.
    Approval,
    SubagentApproval,
    Form,
}

struct Entry {
    event: Arc<Event>,
    bytes: usize,
}

enum Next {
    Event(u64, Arc<Event>),
    Wait,
    Reset,
    End,
}

impl State {
    /// The oldest position a subscriber can continue from.
    fn resumable_from(&self) -> u64 {
        self.last_seq - self.entries.len() as u64
    }

    fn settle(&mut self, request_id: &str) {
        self.unanswered.retain_mut(|unanswered| {
            unanswered
                .requests
                .retain(|request| request.id != request_id);
            !unanswered.requests.is_empty()
        });
    }
}

impl EventBuffer {
    /// For a session that was just created: replaying the buffer tells all of it.
    pub(super) fn new() -> Self {
        Self::with_limits(0, MAX_EVENTS, MAX_BYTES)
    }

    /// For a session that may already have messages. It starts as if one event had been
    /// evicted, so a subscriber without a position gets the history as a `Reset`.
    pub(super) fn with_history() -> Self {
        Self::with_limits(1, MAX_EVENTS, MAX_BYTES)
    }

    fn with_limits(last_seq: u64, max_events: usize, max_bytes: usize) -> Self {
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is past 1970")
            .as_nanos() as u64;
        Self {
            epoch,
            max_events,
            max_bytes,
            state: Mutex::new(State {
                entries: VecDeque::new(),
                bytes: 0,
                last_seq,
                active_run_id: None,
                unanswered: Vec::new(),
                invalidated_at: 0,
                closed: false,
            }),
            changed: watch::channel(()).0,
        }
    }

    pub(super) fn append(&self, event: Event) {
        self.append_after(event, Vec::new(), || ());
    }

    /// Appends a message and keeps it for every `Reset` until its `requests` are settled.
    pub(super) fn append_message(&self, message: Message, requests: Vec<Request>) {
        self.append_after(Event::Message { message }, requests, || ());
    }

    /// Appends `RunFinished` after `release` freed the session. Both happen under the
    /// buffer's lock: a client that sees the event can start the next run, and that run's
    /// `RunStarted` cannot get in front of it.
    pub(super) fn finish_run(&self, run_id: String, outcome: RunOutcome, release: impl FnOnce()) {
        self.append_after(Event::RunFinished { run_id, outcome }, Vec::new(), release);
    }

    /// The request was answered, or can no longer be.
    pub(super) fn settle(&self, request_id: &str) {
        self.state().settle(request_id);
    }

    pub(super) fn unanswered(&self) -> Vec<Request> {
        self.state()
            .unanswered
            .iter()
            .flat_map(|unanswered| unanswered.requests.iter().cloned())
            .collect()
    }

    /// The conversation changed without the buffer being told how, so every subscriber gets
    /// a new `Reset`.
    pub(super) fn invalidate(&self) {
        {
            let mut state = self.state();
            state.entries.clear();
            state.bytes = 0;
            state.last_seq += 1;
            state.invalidated_at = state.last_seq;
        }
        self.changed.send_replace(());
    }

    fn append_after(&self, event: Event, requests: Vec<Request>, before: impl FnOnce()) {
        let bytes = json_len(&event);
        {
            let mut state = self.state();
            before();
            match &event {
                Event::RunStarted { run_id, .. } => state.active_run_id = Some(run_id.clone()),
                Event::RunFinished { .. } => {
                    state.active_run_id = None;
                    state.unanswered.clear();
                }
                Event::Message { message } => {
                    for content in &message.content {
                        if let MessageContent::ToolResponse(response) = content {
                            state.settle(&response.id);
                        }
                    }
                }
                _ => {}
            }
            let event = Arc::new(event);
            if !requests.is_empty() {
                state.unanswered.push(Unanswered {
                    requests,
                    event: Arc::clone(&event),
                });
            }
            state.last_seq += 1;
            state.bytes += bytes;
            state.entries.push_back(Entry { event, bytes });
            // The newest event stays even if it alone is too big, or subscribers that are
            // up to date would never receive it.
            while state.entries.len() > 1
                && (state.entries.len() > self.max_events || state.bytes > self.max_bytes)
            {
                if let Some(evicted) = state.entries.pop_front() {
                    state.bytes -= evicted.bytes;
                }
            }
        }
        self.changed.send_replace(());
    }

    /// Ends every subscription once it has delivered what is buffered.
    pub(super) fn close(&self) {
        self.state().closed = true;
        self.changed.send_replace(());
    }

    pub(super) fn subscribe<F, Fut>(
        self: &Arc<Self>,
        after: Option<EventId>,
        load_conversation: F,
    ) -> BoxStream<'static, SessionEvent>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Conversation>> + Send + 'static,
    {
        let buffer = Arc::clone(self);
        let mut changed = self.changed.subscribe();
        let mut position = match after {
            None => Some(0),
            Some(id) => (id.epoch == self.epoch).then_some(id.seq),
        };
        Box::pin(async_stream::stream! {
            loop {
                match buffer.next(position) {
                    Next::Event(seq, event) => {
                        position = Some(seq);
                        yield SessionEvent {
                            id: buffer.id(seq),
                            event: Arc::unwrap_or_clone(event),
                        };
                    }
                    Next::Wait => {
                        if changed.changed().await.is_err() {
                            break;
                        }
                    }
                    Next::Reset => {
                        let before_load = buffer.state().last_seq;
                        let conversation = match load_conversation().await {
                            Ok(conversation) => conversation,
                            Err(error) => {
                                warn!(%error, "Could not load the conversation for a subscriber");
                                break;
                            }
                        };
                        let Some((seq, events)) = buffer.reset(conversation, before_load) else {
                            continue;
                        };
                        position = Some(seq);
                        for event in events {
                            yield event;
                        }
                    }
                    Next::End => break,
                }
            }
        })
    }

    fn next(&self, position: Option<u64>) -> Next {
        let state = self.state();
        let oldest = state.resumable_from();
        let Some(position) = position.filter(|seq| (oldest..=state.last_seq).contains(seq)) else {
            return Next::Reset;
        };
        match state.entries.get((position - oldest) as usize) {
            Some(entry) => Next::Event(position + 1, Arc::clone(&entry.event)),
            None if state.closed => Next::End,
            None => Next::Wait,
        }
    }

    /// The `Reset` for `conversation`, what it lacks, and the position to continue from.
    ///
    /// A message is streamed before it is saved, so the saved conversation alone would lose
    /// the message being written right now. The `Reset` is therefore followed by the events
    /// of the latest run that the conversation does not contain, matched by message id, and
    /// then by everything newer. `conversation` must be loaded after `before_load` was read
    /// and before this call: then nothing is missing. Text can only repeat when the agent's
    /// output is saved but not yet appended here by the time the load returns, or when a
    /// client later resumes from the middle of a message it got in a `Reset`.
    ///
    /// Requests that are still unanswered and in none of these come last.
    ///
    /// Only the last of these events has a real position; a client that disconnects before
    /// it has an incomplete picture and starts over with a new `Reset`.
    ///
    /// `None` when the buffer was invalidated during the load: `conversation` may be older.
    fn reset(
        &self,
        conversation: Conversation,
        before_load: u64,
    ) -> Option<(u64, Vec<SessionEvent>)> {
        let state = self.state();
        if state.invalidated_at > before_load {
            return None;
        }
        let entries = &state.entries;
        let first_seq = state.resumable_from() + 1;

        // `conversation` may predate a replacement that happened during the load; the
        // replacement then takes its place, with everything after it.
        let replaced_during_load = entries
            .iter()
            .rposition(|entry| matches!(*entry.event, Event::HistoryReplaced { .. }))
            .filter(|index| first_seq + *index as u64 > before_load);
        let unsaved: Vec<Event> = match replaced_during_load {
            Some(index) => entries
                .range(index..)
                .map(|entry| Event::clone(&entry.event))
                .collect(),
            None => {
                let saved: HashSet<&str> = message_ids(&conversation).collect();
                // What precedes a replacement was removed from the conversation on purpose.
                let start = entries
                    .iter()
                    .rposition(|entry| {
                        matches!(
                            *entry.event,
                            Event::RunStarted { .. } | Event::HistoryReplaced { .. }
                        )
                    })
                    .unwrap_or(0);
                entries
                    .range(start..)
                    .filter(|entry| !is_saved(&entry.event, &saved))
                    .map(|entry| Event::clone(&entry.event))
                    .collect()
            }
        };

        let replacement = unsaved.iter().find_map(|event| match event {
            Event::HistoryReplaced { conversation } => Some(conversation),
            _ => None,
        });
        let shown: HashSet<&str> = message_ids(replacement.unwrap_or(&conversation))
            .chain(unsaved.iter().filter_map(message_id))
            .collect();
        let unanswered: Vec<Event> = state
            .unanswered
            .iter()
            .filter(|unanswered| message_id(&unanswered.event).is_none_or(|id| !shown.contains(id)))
            .map(|unanswered| Event::clone(&unanswered.event))
            .collect();

        let mut events: Vec<SessionEvent> = std::iter::once(Event::Reset {
            conversation,
            active_run_id: state.active_run_id.clone(),
        })
        .chain(unsaved)
        .chain(unanswered)
        .map(|event| SessionEvent {
            id: INCOMPLETE_RESET,
            event,
        })
        .collect();
        if let Some(last) = events.last_mut() {
            last.id = self.id(state.last_seq);
        }
        Some((state.last_seq, events))
    }

    fn id(&self, seq: u64) -> EventId {
        EventId {
            epoch: self.epoch,
            seq,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("event buffer poisoned")
    }
}

fn is_saved(event: &Event, saved: &HashSet<&str>) -> bool {
    match event {
        // The prompt is saved under the id of its run.
        Event::RunStarted { run_id, .. } => saved.contains(run_id.as_str()),
        Event::Message { .. } => message_id(event).is_some_and(|id| saved.contains(id)),
        Event::HistoryReplaced { .. } => true,
        _ => false,
    }
}

fn message_ids(conversation: &Conversation) -> impl Iterator<Item = &str> {
    conversation
        .messages()
        .iter()
        .filter_map(|message| message.id.as_deref())
}

fn message_id(event: &Event) -> Option<&str> {
    match event {
        Event::Message { message } => message.id.as_deref(),
        _ => None,
    }
}

struct ByteCount(usize);

impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_len(event: &Event) -> usize {
    let mut count = ByteCount(0);
    // The size is only an estimate, so what was counted before a failure is good enough.
    let _ = serde_json::to_writer(&mut count, event);
    count.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, StreamExt};

    fn message(id: &str, text: &str) -> Event {
        Event::Message {
            message: Message::assistant().with_id(id).with_text(text),
        }
    }

    fn run_started(run_id: &str) -> Event {
        Event::RunStarted {
            run_id: run_id.to_string(),
            prompt: "prompt".to_string(),
        }
    }

    fn saved(ids: &[&str]) -> Conversation {
        Conversation::new_unvalidated(ids.iter().map(|id| Message::user().with_id(*id)))
    }

    fn subscribe(
        buffer: &Arc<EventBuffer>,
        after: Option<EventId>,
        saved_ids: &'static [&'static str],
    ) -> BoxStream<'static, SessionEvent> {
        buffer.subscribe(after, move || async move { Ok(saved(saved_ids)) })
    }

    fn ready(events: &mut BoxStream<'static, SessionEvent>) -> Vec<SessionEvent> {
        std::iter::from_fn(|| events.next().now_or_never().flatten()).collect()
    }

    fn names(events: &[SessionEvent]) -> Vec<&'static str> {
        events.iter().map(|event| event.event.name()).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn subscribers_get_every_event_once_while_events_are_appended() {
        const COUNT: u64 = 2_000;
        let buffer = Arc::new(EventBuffer::new());
        let writer = tokio::spawn({
            let buffer = Arc::clone(&buffer);
            async move {
                for index in 0..COUNT {
                    buffer.append(message("m", &index.to_string()));
                    if index % 50 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
                buffer.close();
            }
        });
        let readers = (0..2).map(|_| {
            let buffer = Arc::clone(&buffer);
            tokio::spawn(async move {
                let first: Vec<_> = subscribe(&buffer, None, &[]).take(100).collect().await;
                let resumed = subscribe(&buffer, Some(first[99].id), &[]);
                first
                    .into_iter()
                    .chain(resumed.collect::<Vec<_>>().await)
                    .map(|event| event.id.seq)
                    .collect::<Vec<_>>()
            })
        });
        for reader in futures::future::join_all(readers).await {
            assert_eq!(reader.unwrap(), (1..=COUNT).collect::<Vec<_>>());
        }
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn an_evicted_position_gets_a_reset_and_then_continues() {
        let buffer = Arc::new(EventBuffer::with_limits(0, 3, MAX_BYTES));
        buffer.append(message("a", "a"));
        let mut slow = subscribe(&buffer, None, &["a", "b", "c", "d", "e"]);
        assert_eq!(names(&ready(&mut slow)), ["message"]);

        for id in ["b", "c", "d", "e"] {
            buffer.append(message(id, id));
        }
        let reset = ready(&mut slow);
        assert_eq!(names(&reset), ["reset"]);
        assert_eq!(reset[0].id, buffer.id(5));

        buffer.append(message("f", "f"));
        let live = ready(&mut slow);
        assert_eq!(names(&live), ["message"]);
        assert_eq!(live[0].id, buffer.id(6));
    }

    #[tokio::test]
    async fn the_byte_limit_evicts_but_keeps_the_newest_event() {
        let buffer = Arc::new(EventBuffer::with_limits(0, MAX_EVENTS, 1_000));
        buffer.append(message("a", "small"));
        let mut current = subscribe(&buffer, None, &[]);
        ready(&mut current);

        buffer.append(message("b", &"x".repeat(5_000)));
        assert_eq!(names(&ready(&mut current)), ["message"]);
        assert_eq!(
            names(&ready(&mut subscribe(&buffer, None, &["b"]))),
            ["reset"]
        );
    }

    #[tokio::test]
    async fn an_unknown_position_gets_a_reset() {
        let buffer = Arc::new(EventBuffer::new());
        buffer.append(message("a", "a"));
        let old_epoch = EventId {
            epoch: buffer.epoch - 1,
            seq: 1,
        };
        for position in [old_epoch, buffer.id(2)] {
            let mut events = subscribe(&buffer, Some(position), &["a"]);
            assert_eq!(names(&ready(&mut events)), ["reset"]);
        }
        let mut up_to_date = subscribe(&buffer, Some(buffer.id(1)), &["a"]);
        assert!(ready(&mut up_to_date).is_empty());
    }

    #[tokio::test]
    async fn a_reset_is_followed_by_what_the_conversation_lacks() {
        let buffer = Arc::new(EventBuffer::with_history());
        buffer.append(run_started("run_1"));
        buffer.append(message("lost", "never saved"));
        buffer.finish_run("run_1".to_string(), RunOutcome::Completed, || ());
        buffer.append(run_started("run_2"));
        buffer.append(message("done", "saved"));
        buffer.append(message("streaming", "half a "));

        let mut events = subscribe(&buffer, None, &["run_1", "run_2", "done"]);
        let reset = ready(&mut events);
        assert_eq!(names(&reset), ["reset", "message"]);
        assert!(matches!(
            &reset[0].event,
            Event::Reset { active_run_id: Some(run_id), .. } if run_id == "run_2"
        ));
        assert_eq!(reset[1].id, buffer.id(7));

        let mut interrupted = subscribe(&buffer, Some(reset[0].id), &["run_2", "done"]);
        assert_eq!(names(&ready(&mut interrupted)), ["reset", "message"]);

        buffer.append(message("streaming", "sentence"));
        assert_eq!(names(&ready(&mut events)), ["message"]);
    }

    #[tokio::test]
    async fn a_replacement_during_the_load_wins_over_the_loaded_conversation() {
        let buffer = Arc::new(EventBuffer::with_history());
        buffer.append(run_started("run_1"));
        let mut events = buffer.subscribe(None, {
            let buffer = Arc::clone(&buffer);
            move || {
                let conversation = saved(&["run_1", "old"]);
                buffer.append(Event::HistoryReplaced {
                    conversation: saved(&["summary"]),
                });
                buffer.append(message("old", "after the replacement"));
                async move { Ok(conversation) }
            }
        });
        assert_eq!(
            names(&ready(&mut events)),
            ["reset", "history_replaced", "message"]
        );

        let mut later = subscribe(&buffer, None, &["summary", "old"]);
        assert_eq!(names(&ready(&mut later)), ["reset"]);
    }

    fn ask(buffer: &EventBuffer, id: &str, kind: RequestKind) {
        let request = Request {
            id: id.to_string(),
            kind,
        };
        let message = Message::assistant()
            .with_id(format!("message_{id}"))
            .with_text("may I?");
        buffer.append_message(message, vec![request]);
    }

    #[tokio::test]
    async fn an_unanswered_request_survives_until_it_is_settled() {
        let buffer = Arc::new(EventBuffer::with_limits(1, 3, MAX_BYTES));
        buffer.append(run_started("run_1"));
        ask(&buffer, "subagent", RequestKind::SubagentApproval);
        ask(&buffer, "call", RequestKind::Approval);

        // Replayed from the entries, so not once more.
        let mut early = subscribe(&buffer, None, &["run_1"]);
        assert_eq!(names(&ready(&mut early)), ["reset", "message", "message"]);

        buffer.append(Event::HistoryReplaced {
            conversation: saved(&["summary"]),
        });
        assert_eq!(names(&ready(&mut early)), ["history_replaced"]);
        for id in ["a", "b", "c"] {
            buffer.append(message(id, id));
        }
        let mut late = subscribe(&buffer, None, &["summary", "a", "b", "c"]);
        let reset = ready(&mut late);
        assert_eq!(names(&reset), ["reset", "message", "message"]);
        assert_eq!(reset[2].id, buffer.id(8));
        let mut known = subscribe(
            &buffer,
            None,
            &["a", "b", "c", "message_subagent", "message_call"],
        );
        assert_eq!(names(&ready(&mut known)), ["reset"]);

        buffer.append(Event::Message {
            message: Message::user()
                .with_id("d")
                .with_tool_response("call", Ok(rmcp::model::CallToolResult::success(vec![]))),
        });
        let ids: Vec<_> = buffer.unanswered().into_iter().map(|r| r.id).collect();
        assert_eq!(ids, ["subagent"]);
        buffer.settle("subagent");
        assert!(buffer.unanswered().is_empty());

        ask(&buffer, "form", RequestKind::Form);
        buffer.finish_run("run_1".to_string(), RunOutcome::Completed, || ());
        assert!(buffer.unanswered().is_empty());
    }

    #[tokio::test]
    async fn an_invalidation_resets_every_subscriber_also_during_a_load() {
        let buffer = Arc::new(EventBuffer::new());
        let mut live = subscribe(&buffer, None, &[]);
        assert!(ready(&mut live).is_empty());
        buffer.invalidate();
        assert_eq!(names(&ready(&mut live)), ["reset"]);
        assert!(ready(&mut live).is_empty());

        let loads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut loading = buffer.subscribe(None, {
            let buffer = Arc::clone(&buffer);
            let loads = Arc::clone(&loads);
            move || {
                if loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                    buffer.invalidate();
                }
                async { Ok(Conversation::default()) }
            }
        });
        assert_eq!(names(&ready(&mut loading)), ["reset"]);
        assert_eq!(loads.load(std::sync::atomic::Ordering::Relaxed), 2);
    }
}
