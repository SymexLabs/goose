use goose::conversation::message::Message;
use std::collections::VecDeque;

struct Queued {
    text: String,
    /// Id of the message handed to the running turn. The entry stays queued until the turn
    /// reports that id, because the turn may end without having read it.
    steer_id: Option<String>,
}

/// Messages the user submitted that goose has not read yet.
#[derive(Default)]
pub struct MessageQueue {
    /// Under way to the daemon as the prompt of a run that has not begun yet.
    starting: Option<String>,
    entries: VecDeque<Queued>,
}

impl MessageQueue {
    pub fn push(&mut self, text: String) {
        self.entries.push_back(Queued {
            text,
            steer_id: None,
        });
    }

    pub fn pop_front(&mut self) -> Option<String> {
        self.entries.pop_front().map(|entry| entry.text)
    }

    pub fn texts(&self) -> impl Iterator<Item = &str> {
        let entries = self.entries.iter().map(|entry| &entry.text);
        self.starting.iter().chain(entries).map(String::as_str)
    }

    pub fn drain(&mut self) -> Vec<String> {
        self.entries.drain(..).map(|entry| entry.text).collect()
    }

    /// The next message to hand to the running turn. Commands need a turn of their own, and
    /// what was submitted after one has to wait for it.
    pub fn next_steer(&mut self) -> Option<Message> {
        let entry = self
            .entries
            .iter_mut()
            .take_while(|entry| !is_command(&entry.text))
            .find(|entry| entry.steer_id.is_none())?;
        let message = Message::user().with_text(&entry.text).with_generated_id();
        entry.steer_id = message.id.clone();
        Some(message)
    }

    pub fn delivered(&mut self, message_id: &str) {
        self.entries
            .retain(|entry| entry.steer_id.as_deref() != Some(message_id));
    }

    /// Makes what the turn did not read ordinary queued messages again.
    pub fn end_turn(&mut self) {
        for entry in &mut self.entries {
            entry.steer_id = None;
        }
    }
}

#[cfg(feature = "acp-http")]
impl MessageQueue {
    pub fn start(&mut self, text: String) {
        self.starting = Some(text);
    }

    pub fn started(&mut self) {
        self.starting = None;
    }

    /// Makes the text an ordinary queued message, still ahead of what was submitted later.
    pub fn start_refused(&mut self) {
        if let Some(text) = self.starting.take() {
            self.entries.push_front(Queued {
                text,
                steer_id: None,
            });
        }
    }

    /// What the running turn was not given either.
    pub fn unsent(&self) -> impl Iterator<Item = &str> {
        self.entries
            .iter()
            .filter(|entry| entry.steer_id.is_none())
            .map(|entry| entry.text.as_str())
    }
}

/// `!` runs a shell command and ends the turn it is read in.
fn is_command(text: &str) -> bool {
    text.trim_start().starts_with(['/', '!'])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(texts: &[&str]) -> MessageQueue {
        let mut queue = MessageQueue::default();
        for text in texts {
            queue.push(text.to_string());
        }
        queue
    }

    fn steer_all(queue: &mut MessageQueue) -> Vec<Message> {
        std::iter::from_fn(|| queue.next_steer()).collect()
    }

    fn texts(messages: &[Message]) -> Vec<String> {
        messages.iter().map(Message::as_concat_text).collect()
    }

    #[test]
    fn delivered_messages_leave_the_queue_and_the_rest_is_sent_later() {
        let mut queue = queue(&["one", "two"]);
        let steered = steer_all(&mut queue);
        assert_eq!(texts(&steered), ["one", "two"]);
        assert_eq!(queue.texts().collect::<Vec<_>>(), ["one", "two"]);

        queue.delivered(steered[0].id.as_deref().unwrap());
        queue.end_turn();
        assert_eq!(queue.texts().collect::<Vec<_>>(), ["two"]);

        let again = steer_all(&mut queue);
        assert_eq!(texts(&again), ["two"]);
        assert_ne!(again[0].id, steered[1].id);
    }

    #[cfg(feature = "acp-http")]
    #[test]
    fn a_refused_start_becomes_the_first_steer_of_the_other_run() {
        let mut queue = queue(&["first", "second"]);
        let text = queue.pop_front().unwrap();
        queue.start(text);
        assert_eq!(queue.texts().collect::<Vec<_>>(), ["first", "second"]);

        queue.start_refused();
        assert_eq!(texts(&steer_all(&mut queue)), ["first", "second"]);

        queue.end_turn();
        assert_eq!(queue.pop_front().as_deref(), Some("first"));
    }

    #[cfg(feature = "acp-http")]
    #[test]
    fn a_start_under_way_is_neither_steered_nor_restored() {
        let mut queue = queue(&["later"]);
        queue.start("now".to_string());
        assert_eq!(texts(&steer_all(&mut queue)), ["later"]);
        assert_eq!(queue.drain(), ["later"]);
        assert_eq!(queue.texts().collect::<Vec<_>>(), ["now"]);

        queue.started();
        assert_eq!(queue.texts().count(), 0);
    }

    #[test]
    fn commands_hold_back_everything_after_them() {
        for command in ["/compact", "  /help", "!ls"] {
            let mut queue = queue(&["before", command, "after"]);
            let steered = steer_all(&mut queue);
            assert_eq!(texts(&steered), ["before"]);

            queue.delivered(steered[0].id.as_deref().unwrap());
            assert!(queue.next_steer().is_none());
            assert_eq!(queue.drain(), [command, "after"]);
        }
    }

    #[test]
    fn identical_texts_are_delivered_one_at_a_time() {
        let mut queue = queue(&["again", "again"]);
        let steered = steer_all(&mut queue);
        assert_eq!(steered.len(), 2);

        let first = steered[0].id.as_deref().unwrap();
        queue.delivered(first);
        queue.delivered(first);
        assert_eq!(queue.texts().collect::<Vec<_>>(), ["again"]);
        queue.delivered(steered[1].id.as_deref().unwrap());
        assert_eq!(queue.pop_front(), None);
    }
}
