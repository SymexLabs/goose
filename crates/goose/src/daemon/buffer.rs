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
    closed: bool,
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
                closed: false,
            }),
            changed: watch::channel(()).0,
        }
    }

    pub(super) fn append(&self, event: Event) {
        self.append_after(event, || ());
    }

    /// Appends `RunFinished` after `release` freed the session. Both happen under the
    /// buffer's lock: a client that sees the event can start the next run, and that run's
    /// `RunStarted` cannot get in front of it.
    pub(super) fn finish_run(&self, run_id: String, outcome: RunOutcome, release: impl FnOnce()) {
        self.append_after(Event::RunFinished { run_id, outcome }, release);
    }

    fn append_after(&self, event: Event, before: impl FnOnce()) {
        let bytes = json_len(&event);
        {
            let mut state = self.state();
            before();
            match &event {
                Event::RunStarted { run_id, .. } => state.active_run_id = Some(run_id.clone()),
                Event::RunFinished { .. } => state.active_run_id = None,
                _ => {}
            }
            state.last_seq += 1;
            state.bytes += bytes;
            state.entries.push_back(Entry {
                event: Arc::new(event),
                bytes,
            });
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
                        let (seq, events) = buffer.reset(conversation, before_load);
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
    /// Only the last of these events has a real position; a client that disconnects before
    /// it has an incomplete picture and starts over with a new `Reset`.
    fn reset(&self, conversation: Conversation, before_load: u64) -> (u64, Vec<SessionEvent>) {
        let state = self.state();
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
                let saved: HashSet<&str> = conversation
                    .messages()
                    .iter()
                    .filter_map(|message| message.id.as_deref())
                    .collect();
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

        let mut events: Vec<SessionEvent> = std::iter::once(Event::Reset {
            conversation,
            active_run_id: state.active_run_id.clone(),
        })
        .chain(unsaved)
        .map(|event| SessionEvent {
            id: INCOMPLETE_RESET,
            event,
        })
        .collect();
        if let Some(last) = events.last_mut() {
            last.id = self.id(state.last_seq);
        }
        (state.last_seq, events)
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
        Event::Message { message } => message.id.as_deref().is_some_and(|id| saved.contains(id)),
        Event::HistoryReplaced { .. } => true,
        _ => false,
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
    use crate::conversation::message::Message;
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
}
