use goose::conversation::message::{Message, MessageContent};
use rmcp::model::Role;
use std::collections::HashMap;

/// How much of one kind of content was shown, and up to where it is being repeated.
#[derive(Default)]
struct Part {
    shown: usize,
    position: usize,
}

impl Part {
    /// Moves past the next `length` units and returns how many of them were shown before.
    fn advance(&mut self, length: usize) -> usize {
        let repeated = self.shown.saturating_sub(self.position).min(length);
        self.position += length;
        self.shown = self.shown.max(self.position);
        repeated
    }
}

#[derive(Default)]
struct Parts {
    text: Part,
    thinking: Part,
    other: Part,
}

/// What the transcript has shown of each message. A reset repeats messages, also ones that
/// were still being streamed, as a whole or in deltas that are cut differently.
#[derive(Default)]
pub struct Shown(HashMap<String, Parts>);

impl Shown {
    /// From now on messages are repeated from their beginning.
    pub fn rewind(&mut self) {
        for parts in self.0.values_mut() {
            for part in [&mut parts.text, &mut parts.thinking, &mut parts.other] {
                part.position = 0;
            }
        }
    }

    pub fn contains(&self, message_id: &str) -> bool {
        self.0.contains_key(message_id)
    }

    /// The part of `message` that was not shown yet, which from now on counts as shown.
    pub fn unseen(&mut self, mut message: Message) -> Option<Message> {
        let Some(id) = message.id.clone() else {
            return Some(message);
        };
        // What the user wrote is never streamed, and the saved text may differ in detail.
        let whole = message.role == Role::User && !message.is_tool_response();
        let parts = self.0.entry(id).or_default();
        if whole || message.content.is_empty() {
            // The agent echoes the prompt of a slash command that `RunStarted` already showed.
            let is_new = parts.other.shown == 0;
            parts.other.shown = 1;
            return is_new.then_some(message);
        }

        message.content.retain_mut(|content| match content {
            MessageContent::Text(text) => {
                let repeated = parts.text.advance(text.text.len());
                drop_start(&mut text.text, repeated)
            }
            MessageContent::Thinking(thinking) => {
                let repeated = parts.thinking.advance(thinking.thinking.len());
                drop_start(&mut thinking.thinking, repeated)
            }
            _ => parts.other.advance(1) == 0,
        });
        (!message.content.is_empty()).then_some(message)
    }
}

/// Returns whether anything is left to show.
fn drop_start(text: &mut String, length: usize) -> bool {
    text.drain(..text.floor_char_boundary(length));
    length == 0 || !text.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::CallToolRequestParams;

    fn text(id: &str, text: &str) -> Message {
        Message::assistant().with_id(id).with_text(text)
    }

    fn unseen(shown: &mut Shown, message: Message) -> Option<String> {
        shown
            .unseen(message)
            .map(|message| message.as_concat_text())
    }

    #[test]
    fn a_reset_shows_only_messages_that_are_new() {
        let mut shown = Shown::default();
        let prompt = || Message::user().with_id("run_1").with_text("prompt");
        assert!(shown.unseen(prompt()).is_some());
        assert!(unseen(&mut shown, text("a", "Hel")).is_some());
        assert!(unseen(&mut shown, text("a", "lo")).is_some());

        shown.rewind();
        assert!(shown.unseen(prompt()).is_none());
        assert_eq!(unseen(&mut shown, text("a", "Hello")), None);
        assert_eq!(unseen(&mut shown, text("b", "new")).as_deref(), Some("new"));
    }

    #[test]
    fn a_message_shown_in_part_continues_where_it_stopped() {
        let mut shown = Shown::default();
        unseen(&mut shown, text("a", "grü"));

        shown.rewind();
        assert_eq!(
            unseen(&mut shown, text("a", "grüße")).as_deref(),
            Some("ße")
        );

        shown.rewind();
        assert_eq!(unseen(&mut shown, text("a", "gr")), None);
        assert_eq!(
            unseen(&mut shown, text("a", "üße an")).as_deref(),
            Some(" an")
        );
        assert_eq!(unseen(&mut shown, text("a", "an")).as_deref(), Some("an"));
    }

    #[test]
    fn tool_calls_that_share_an_id_with_text_are_told_apart() {
        let call = |id: &str| {
            Message::assistant()
                .with_id("a")
                .with_tool_request(id, Ok(CallToolRequestParams::new("shell")))
        };
        let mut shown = Shown::default();
        unseen(&mut shown, text("a", "Running"));
        assert!(shown.unseen(call("t1")).is_some());

        shown.rewind();
        let saved = call("t1")
            .with_text("Running")
            .with_tool_request("t2", Ok(CallToolRequestParams::new("shell")));
        let rest = shown.unseen(saved).unwrap();
        assert!(matches!(
            rest.content.as_slice(),
            [MessageContent::ToolRequest(request)] if request.id == "t2"
        ));
    }

    #[test]
    fn messages_without_an_id_are_always_shown() {
        let mut shown = Shown::default();
        let message = || Message::assistant().with_text("notice");
        assert!(shown.unseen(message()).is_some());
        assert!(shown.unseen(message()).is_some());
    }

    #[test]
    fn an_echoed_prompt_is_shown_once() {
        let mut shown = Shown::default();
        let prompt = || Message::user().with_id("run").with_text("/status");
        assert!(shown.unseen(prompt()).is_some());
        assert!(shown.unseen(prompt()).is_none());
        shown.rewind();
        assert!(shown.unseen(prompt()).is_none());
    }
}
