use goose::conversation::message::{
    ActionRequiredData, Message, MessageContent, ToolConfirmationRequest,
};
use rmcp::model::Role;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

use crate::session::tui::agents;

#[derive(Clone)]
pub enum Request {
    Permission(ToolConfirmationRequest),
    Question {
        id: String,
        message: String,
        schema: Value,
    },
}

impl Request {
    pub fn id(&self) -> &str {
        match self {
            Request::Permission(request) => &request.id,
            Request::Question { id, .. } => id,
        }
    }
}

struct Open {
    request: Request,
    /// The subagent that asks. It and the main agent work independently of each other.
    subagent: Option<String>,
}

/// The requests of the active run that still need an answer. No event says that one was
/// answered, possibly by another client; it shows in what the agent does next.
#[derive(Default)]
pub struct Approvals {
    open: Vec<Open>,
    /// Which subagent waits for which request, as announced before the request arrives.
    waiting: HashMap<String, String>,
    /// Answered here. Until the agent continues, the daemon may repeat them.
    answered: HashSet<String>,
}

impl Approvals {
    pub fn observe(&mut self, message: &Message) {
        if let Some((subagent, request_id)) = agents::waiting(message) {
            self.observe_subagent(subagent, request_id);
            return;
        }
        for content in &message.content {
            match content {
                MessageContent::ActionRequired(action) => match &action.data {
                    ActionRequiredData::ToolConfirmation {
                        id,
                        tool_name,
                        arguments,
                        prompt,
                    } => self.ask(Request::Permission(ToolConfirmationRequest {
                        id: id.clone(),
                        tool_name: tool_name.clone(),
                        arguments: arguments.clone(),
                        prompt: prompt.clone(),
                    })),
                    ActionRequiredData::Elicitation {
                        id,
                        message,
                        requested_schema,
                    } => self.ask(Request::Question {
                        id: id.clone(),
                        message: message.clone(),
                        schema: requested_schema.clone(),
                    }),
                    ActionRequiredData::ToolConfirmationResponse { id, .. }
                    | ActionRequiredData::ElicitationResponse { id, .. } => self.close(id),
                },
                MessageContent::ToolResponse(response) => self.close(&response.id),
                MessageContent::Text(text)
                    if !text.text.is_empty()
                        && (message.role == Role::Assistant || message.is_user_visible()) =>
                {
                    self.main_agent_continued()
                }
                MessageContent::Thinking(_)
                | MessageContent::RedactedThinking(_)
                | MessageContent::ToolRequest(_) => self.main_agent_continued(),
                _ => {}
            }
        }
    }

    pub fn first(&self) -> Option<&Request> {
        self.open.first().map(|open| &open.request)
    }

    pub fn is_open(&self, request_id: &str) -> bool {
        self.open.iter().any(|open| open.request.id() == request_id)
    }

    pub fn answered(&mut self, request_id: &str) {
        self.close(request_id);
        self.answered.insert(request_id.to_string());
    }

    /// The answer did not reach the daemon.
    pub fn reopen(&mut self, request: Request) {
        self.answered.remove(request.id());
        self.ask(request);
    }

    /// Forgets what is open, but not what was answered here.
    pub fn rewind(&mut self) {
        self.open.clear();
        self.waiting.clear();
    }

    pub fn clear(&mut self) {
        self.rewind();
        self.answered.clear();
    }

    /// Subagents in the background go on asking meanwhile.
    pub fn main_agent_continued(&mut self) {
        self.open.retain(|open| open.subagent.is_some());
    }

    fn observe_subagent(&mut self, subagent: String, request_id: Option<String>) {
        match request_id {
            Some(request_id) => {
                let open = self
                    .open
                    .iter_mut()
                    .find(|open| open.request.id() == request_id);
                if let Some(open) = open {
                    open.subagent = Some(subagent.clone());
                }
                self.waiting.insert(request_id, subagent);
            }
            None => {
                self.open
                    .retain(|open| open.subagent.as_ref() != Some(&subagent));
                self.waiting.retain(|_, waiting| *waiting != subagent);
            }
        }
    }

    fn ask(&mut self, request: Request) {
        if self.is_open(request.id()) || self.answered.contains(request.id()) {
            return;
        }
        self.open.push(Open {
            subagent: self.waiting.get(request.id()).cloned(),
            request,
        });
    }

    fn close(&mut self, request_id: &str) {
        self.open.retain(|open| open.request.id() != request_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use goose::conversation::message::SystemNotificationType;
    use goose::permission::Permission;
    use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, JsonObject};
    use serde_json::json;

    fn approval(id: &str) -> Message {
        Message::assistant().with_action_required(id, "shell".to_string(), JsonObject::new(), None)
    }

    fn call(id: &str) -> Message {
        Message::assistant().with_tool_request(id, Ok(CallToolRequestParams::new("shell")))
    }

    fn response(id: &str) -> Message {
        let result = CallToolResult::success(vec![ContentBlock::text("done")]);
        Message::user().with_tool_response(id, Ok(result))
    }

    fn subagent(state: &str, request_id: Option<&str>) -> Message {
        Message::assistant().with_system_notification_with_data(
            SystemNotificationType::ProgressMessage,
            "progress",
            json!({ "subagent": {
                "id": "agent-1",
                "name": "docs",
                "state": state,
                "activity": "Shell",
                "background": true,
                "request_id": request_id,
            }}),
        )
    }

    fn open(messages: &[Message]) -> Vec<String> {
        let mut approvals = Approvals::default();
        messages
            .iter()
            .for_each(|message| approvals.observe(message));
        ids(&approvals)
    }

    fn ids(approvals: &Approvals) -> Vec<String> {
        approvals
            .open
            .iter()
            .map(|open| open.request.id().to_string())
            .collect()
    }

    #[test]
    fn requests_stay_open_until_the_agent_shows_that_they_were_answered() {
        let asked = [call("a"), call("b"), approval("a"), approval("b")];
        let after = |later: Message| open(&[&asked[..], &[later]].concat());

        assert_eq!(open(&asked), ["a", "b"]);
        assert_eq!(after(response("a")), ["b"]);
        assert_eq!(after(Message::assistant().with_text("")), ["a", "b"]);
        assert!(after(Message::assistant().with_text("Done")).is_empty());
        assert!(after(call("c")).is_empty());
        assert!(after(Message::user().with_text("next prompt")).is_empty());
    }

    #[test]
    fn a_saved_answer_closes_its_request_only() {
        let answer = Message::user()
            .with_content(MessageContent::action_required_tool_confirmation_response(
                "a",
                Permission::AllowOnce,
            ))
            .with_visibility(false, false);
        assert_eq!(open(&[approval("a"), approval("b"), answer]), ["b"]);
    }

    #[test]
    fn a_subagent_waits_while_the_main_agent_continues() {
        let asked = [
            subagent("waiting", Some("f1")),
            approval("f1"),
            subagent("waiting", Some("f2")),
            approval("f2"),
            approval("main"),
            Message::assistant().with_text("Meanwhile"),
        ];
        assert_eq!(open(&asked), ["f1", "f2"]);
        let running = subagent("running", None);
        assert!(open(&[&asked[..], &[running]].concat()).is_empty());
    }

    #[test]
    fn a_repeated_request_is_not_asked_twice() {
        let mut approvals = Approvals::default();
        approvals.observe(&approval("a"));
        approvals.observe(&approval("a"));
        assert_eq!(ids(&approvals), ["a"]);

        let request = approvals.first().unwrap().clone();
        approvals.answered("a");
        approvals.rewind();
        approvals.observe(&approval("a"));
        assert!(ids(&approvals).is_empty());

        approvals.reopen(request);
        assert_eq!(ids(&approvals), ["a"]);
    }
}
