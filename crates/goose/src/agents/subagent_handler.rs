use crate::{
    agents::{
        agent_mail::{AgentMail, MAIN_AGENT},
        state_machine::{messages_since_kickoff, Emitter},
        AgentEvent, SessionConfig, StateMachineServices,
    },
    conversation::message::{
        ActionRequiredData, Message, MessageContent, SystemNotificationType, ToolNameParts,
    },
    prompt_template::render_template,
    session::extension_data::{EnabledExtensionsState, ExtensionState},
    session::{Session, SessionManager, SessionType},
    utils::safe_truncate,
};
use anyhow::{anyhow, Result};
use futures::stream::BoxStream;
use futures::StreamExt;
use oi_kit_agent::final_output::FinalOutputTool;
use oi_kit_agent::subagent::{SubagentOutcome, SubagentUpdate};
use rmcp::model::{JsonObject, Role};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument;

const RUNNING: &str = "running";
const WAITING: &str = "waiting";
const FINISHED: &str = "finished";
const THINKING: &str = "Thinking…";
const ACTIVITY_CHARS: usize = 80;

#[derive(Serialize)]
pub struct SubagentPromptContext {
    pub name: String,
    pub main_agent: &'static str,
    pub teammates: Vec<String>,
    pub can_send_messages: bool,
    pub max_turns: usize,
    pub tool_count: usize,
    pub available_tools: String,
}

pub(crate) async fn prepare_subagent(
    services: &StateMachineServices,
    session: &Session,
) -> Result<SessionConfig> {
    let session_id = &session.id;
    if session.session_type != SessionType::SubAgent {
        return Err(anyhow!("Session {session_id} is not a subagent"));
    }
    let recipe = session
        .recipe
        .as_ref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved recipe"))?;
    let max_turns = recipe
        .settings
        .as_ref()
        .and_then(|settings| settings.max_turns)
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved turn limit"))?;
    let provider_name = session
        .provider_name
        .as_deref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved provider"))?;
    let model_config = session
        .model_config
        .as_ref()
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved model"))?;
    session
        .extension_data
        .get_extension_state(
            EnabledExtensionsState::EXTENSION_NAME,
            EnabledExtensionsState::VERSION,
        )
        .ok_or_else(|| anyhow!("Subagent {session_id} has no saved extension selection"))?;

    services
        .switch_provider(session_id, provider_name, model_config.clone())
        .await?;

    let subagent_prompt = build_subagent_prompt(services, max_turns, session).await?;
    services
        .session_manager
        .update(session_id)
        .system_prompt_override(Some(subagent_prompt))
        .apply()
        .await?;
    Ok(SessionConfig {
        id: session_id.to_string(),
        schedule_id: None,
        max_turns: Some(max_turns as u32),
    })
}

#[derive(Debug, Clone)]
pub(crate) struct AgentLabel {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) background: bool,
}

impl fmt::Display for AgentLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Agent {}", self.name)?;
        if self.background {
            f.write_str(" (background)")?;
        }
        Ok(())
    }
}

impl AgentLabel {
    fn progress(&self, state: &str, activity: &str, request_id: Option<&str>) -> Message {
        let mut subagent = json!({
            "id": self.id,
            "name": self.name,
            "state": state,
            "activity": activity,
            "background": self.background,
        });
        if let Some(request_id) = request_id {
            subagent["request_id"] = json!(request_id);
        }
        Message::assistant().with_system_notification_with_data(
            SystemNotificationType::ProgressMessage,
            format!("{}: {activity}", self.name),
            json!({ "subagent": subagent }),
        )
    }
}

#[derive(Clone)]
pub(crate) struct ForegroundSubagentRunner {
    services: Arc<StateMachineServices>,
    unfinished: Arc<Mutex<HashMap<String, AgentLabel>>>,
}

impl ForegroundSubagentRunner {
    pub(crate) fn new(services: Arc<StateMachineServices>) -> Self {
        Self {
            services,
            unfinished: Arc::default(),
        }
    }

    pub(crate) fn session_manager(&self) -> &SessionManager {
        &self.services.session_manager
    }

    pub(crate) async fn load(&self, subagent_id: &str) -> Result<Session> {
        self.session_manager().get_session(subagent_id, true).await
    }

    pub(crate) fn remember(&self, agent: AgentLabel) {
        self.unfinished
            .lock()
            .expect("subagent labels poisoned")
            .insert(agent.id.clone(), agent);
    }

    /// Returns the agent's label and how many other background agents are unfinished.
    pub(crate) fn forget(&self, subagent_id: &str) -> (Option<AgentLabel>, usize) {
        let mut unfinished = self.unfinished.lock().expect("subagent labels poisoned");
        let agent = unfinished.remove(subagent_id);
        let background = unfinished.values().filter(|agent| agent.background).count();
        (agent, background)
    }

    pub(crate) fn spawn(
        &self,
        subagent: Session,
        agent: AgentLabel,
        emit: &Emitter,
    ) -> BoxStream<'static, SubagentUpdate> {
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        let mail = self.session_manager().agent_mail();
        mail.start(&agent.id, &to_parent);
        emit.message(agent.progress(RUNNING, "Starting…", None));
        let presence = Presence {
            mail,
            agent: agent.clone(),
            emit: emit.clone(),
        };
        let run = self
            .clone()
            .run(subagent, agent, emit.cancel_token().clone(), to_parent);
        spawn_run(run, from_subagent, presence)
    }

    async fn run_to_end(
        &self,
        subagent: &Session,
        agent: &AgentLabel,
        cancel: CancellationToken,
        to_parent: &mpsc::UnboundedSender<SubagentUpdate>,
    ) -> Result<()> {
        let parent_id = subagent
            .parent_session_id
            .as_deref()
            .ok_or_else(|| anyhow!("Subagent {} has no parent", subagent.id))?;
        let session_config = prepare_subagent(&self.services, subagent).await?;
        let mut events = self
            .services
            .run_subagent_turn(session_config, cancel)
            .await?;
        let mut reporter = Reporter {
            agent,
            parent_id,
            session_manager: self.session_manager(),
            to_parent,
            activity: THINKING.to_string(),
            asked: Vec::new(),
        };
        reporter.report(RUNNING, THINKING, None);
        while let Some(event) = events.next().await {
            reporter.on_event(event?).await;
        }
        Ok(())
    }

    async fn run(
        self,
        subagent: Session,
        agent: AgentLabel,
        cancel: CancellationToken,
        to_parent: mpsc::UnboundedSender<SubagentUpdate>,
    ) -> SubagentOutcome {
        let ending = SubagentEnding {
            services: Arc::clone(&self.services),
            subagent_id: subagent.id.clone(),
            ended: false,
        };
        let run_result = self
            .run_to_end(&subagent, &agent, cancel.clone(), &to_parent)
            .await;
        // Nobody reads the inbox anymore, so senders have to be told instead of losing mail.
        self.session_manager().agent_mail().finish(&subagent.id);
        ending.end().await;
        let stopped = cancel.is_cancelled();
        let subagent = match self.session_manager().get_session(&subagent.id, true).await {
            Ok(subagent) => subagent,
            Err(error) => return SubagentOutcome::Failed(error.to_string()),
        };
        let conversation = subagent.conversation.as_ref();
        let latest_turn = conversation
            .and_then(|conversation| messages_since_kickoff(conversation).ok())
            .unwrap_or_default();
        if let Some(output) = FinalOutputTool::successful_output(latest_turn) {
            return SubagentOutcome::Completed(output);
        }
        if stopped {
            return SubagentOutcome::Cancelled;
        }
        if let Err(error) = run_result {
            return SubagentOutcome::Failed(error.to_string());
        }
        SubagentOutcome::Failed(failure_reason(latest_turn))
    }
}

/// Emits everything but [`SubagentUpdate::ToParent`] through the returned stream; those
/// messages are shown at once because the parent may not read the stream for a while.
fn spawn_run(
    run: impl Future<Output = SubagentOutcome> + Send + 'static,
    mut from_subagent: mpsc::UnboundedReceiver<SubagentUpdate>,
    presence: Presence,
) -> BoxStream<'static, SubagentUpdate> {
    let run = AbortOnDropHandle::new(tokio::spawn(run.in_current_span()));
    let (to_stream, mut updates) = mpsc::unbounded_channel();
    let pump = AbortOnDropHandle::new(tokio::spawn(async move {
        while let Some(update) = from_subagent.recv().await {
            match update {
                SubagentUpdate::ToParent(message) => {
                    presence.emit.message(message);
                }
                update => {
                    let _ = to_stream.send(update);
                }
            }
        }
        let outcome = run
            .await
            .unwrap_or_else(|error| SubagentOutcome::Failed(error.to_string()));
        drop(presence);
        let _ = to_stream.send(SubagentUpdate::Finished(outcome));
    }));
    Box::pin(async_stream::stream! {
        let _pump = pump;
        while let Some(update) = updates.recv().await {
            yield update;
        }
    })
}

/// A subagent the user sees as working and other agents can write to. Ends from `Drop`
/// because an aborted run has to end as well.
struct Presence {
    mail: Arc<AgentMail>,
    agent: AgentLabel,
    emit: Emitter,
}

impl Drop for Presence {
    fn drop(&mut self) {
        self.mail.finish(&self.agent.id);
        self.emit
            .message(self.agent.progress(FINISHED, "Finished", None));
    }
}

/// Tells the parent's user what a subagent is doing.
struct Reporter<'a> {
    agent: &'a AgentLabel,
    parent_id: &'a str,
    session_manager: &'a SessionManager,
    to_parent: &'a mpsc::UnboundedSender<SubagentUpdate>,
    activity: String,
    /// Forwarded requests since the subagent last continued.
    asked: Vec<String>,
}

impl Reporter<'_> {
    fn send(&self, message: Message) {
        let _ = self.to_parent.send(SubagentUpdate::ToParent(message));
    }

    fn report(&self, state: &str, activity: &str, request_id: Option<&str>) {
        self.send(self.agent.progress(state, activity, request_id));
    }

    async fn on_event(&mut self, event: AgentEvent) {
        let mut activities = match event {
            AgentEvent::Message(message) if asks_for_a_decision(&message) => {
                self.ask(message);
                return;
            }
            AgentEvent::Message(message) if message.is_user_visible() => {
                let activities = activities(&message);
                if activities.is_empty() && !message.is_tool_response() {
                    return;
                }
                activities
            }
            AgentEvent::McpNotification(_) => Vec::new(),
            _ => return,
        };
        // Tools running next to one that asked the user keep producing events.
        if self.awaits_elicitation().await {
            return;
        }
        let resumed = !std::mem::take(&mut self.asked).is_empty();
        if resumed && activities.is_empty() {
            activities.push(self.activity.clone());
        }
        for activity in activities {
            if resumed || activity != self.activity {
                self.report(RUNNING, &activity, None);
                self.activity = activity;
            }
        }
    }

    fn ask(&mut self, message: Message) {
        let message = forwarded(
            message,
            self.parent_id,
            &self.agent.id,
            self.session_manager,
        );
        for content in &message.content {
            let MessageContent::ActionRequired(action) = content else {
                continue;
            };
            let (id, activity) = match &action.data {
                ActionRequiredData::ToolConfirmation {
                    id,
                    tool_name,
                    arguments,
                    ..
                } => (
                    id,
                    format!(
                        "Waiting for approval: {}",
                        tool_activity(
                            ToolNameParts::from(tool_name.as_str()).tool_name,
                            Some(arguments)
                        )
                    ),
                ),
                ActionRequiredData::Elicitation { id, message, .. } => (
                    id,
                    safe_truncate(
                        &single_line(&format!("Waiting for an answer: {message}")),
                        ACTIVITY_CHARS,
                    ),
                ),
                _ => continue,
            };
            self.report(WAITING, &activity, Some(id));
            self.asked.push(id.clone());
        }
        self.send(message);
    }

    async fn awaits_elicitation(&self) -> bool {
        let action_required = self.session_manager.action_required();
        for id in &self.asked {
            if action_required
                .pending_elicitation(self.parent_id, id)
                .await
                .is_some()
            {
                return true;
            }
        }
        false
    }
}

fn activities(message: &Message) -> Vec<String> {
    message
        .content
        .iter()
        .filter_map(|content| match content {
            MessageContent::ToolRequest(request) => {
                let arguments = request.tool_call.as_ref().ok()?.arguments.as_ref();
                Some(tool_activity(
                    request.tool_name_parts()?.tool_name,
                    arguments,
                ))
            }
            MessageContent::Text(text)
                if message.role == Role::Assistant && !text.text.is_empty() =>
            {
                Some(THINKING.to_string())
            }
            MessageContent::Thinking(_) | MessageContent::RedactedThinking(_) => {
                Some(THINKING.to_string())
            }
            _ => None,
        })
        .collect()
}

fn tool_activity(tool_name: &str, arguments: Option<&JsonObject>) -> String {
    let name = single_line(tool_name)
        .split(['_', '-', ' '])
        .filter_map(|word| {
            let mut chars = word.chars();
            let first = chars.next()?;
            Some(first.to_uppercase().chain(chars).collect::<String>())
        })
        .collect::<Vec<_>>()
        .join(" ");
    let name = safe_truncate(&name, ACTIVITY_CHARS / 2);
    let argument = arguments.and_then(|arguments| {
        ["command", "path", "file_path", "url", "query", "pattern"]
            .into_iter()
            .filter_map(|key| arguments.get(key))
            .chain(arguments.values())
            .filter_map(|value| match value {
                Value::String(text) => Some(single_line(text)),
                Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
                _ => None,
            })
            .find(|argument| !argument.is_empty())
    });
    match argument {
        Some(argument) => {
            let room = ACTIVITY_CHARS - name.chars().count() - "()".len();
            format!("{name}({})", safe_truncate(&argument, room))
        }
        None => name,
    }
}

fn single_line(text: &str) -> String {
    text.split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Aborting the parent's turn drops a running subagent's task, so the session is also ended
/// from `Drop`.
struct SubagentEnding {
    services: Arc<StateMachineServices>,
    subagent_id: String,
    ended: bool,
}

impl SubagentEnding {
    async fn end(mut self) {
        end_subagent(&self.services, &self.subagent_id).await;
        self.ended = true;
    }
}

impl Drop for SubagentEnding {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let services = Arc::clone(&self.services);
        let subagent_id = std::mem::take(&mut self.subagent_id);
        runtime.spawn(async move { end_subagent(&services, &subagent_id).await });
    }
}

async fn end_subagent(services: &StateMachineServices, subagent_id: &str) {
    services.release_session(subagent_id).await;
    services
        .emit_hook(crate::hooks::HookEvent::SessionEnd, subagent_id)
        .await;
}

fn forwarded(
    mut message: Message,
    parent_id: &str,
    subagent_id: &str,
    session_manager: &SessionManager,
) -> Message {
    for content in &mut message.content {
        if let MessageContent::ActionRequired(action) = content {
            if let ActionRequiredData::ToolConfirmation { id, .. }
            | ActionRequiredData::Elicitation { id, .. } = &mut action.data
            {
                *id = session_manager
                    .action_required()
                    .forward(parent_id, subagent_id, id);
            }
        }
    }
    message
}

fn asks_for_a_decision(message: &Message) -> bool {
    message.content.iter().any(|content| {
        matches!(
            content,
            MessageContent::ActionRequired(action)
                if matches!(
                    action.data,
                    ActionRequiredData::ToolConfirmation { .. }
                        | ActionRequiredData::Elicitation { .. }
                )
        )
    })
}

fn failure_reason(messages: &[Message]) -> String {
    let Some(last) = messages.last() else {
        return "stopped without final output".to_string();
    };
    if let Some(error) = last.error() {
        return error.message.clone();
    }
    if let Some(error) = last.error_kind() {
        return format!("{error:?}");
    }
    let last_text = last.as_concat_text();
    if last_text.is_empty() {
        "stopped without final output".to_string()
    } else {
        last_text
    }
}

pub const SUBAGENT_TOOL_REQUEST_TYPE: &str = "subagent_tool_request";

async fn build_subagent_prompt(
    services: &StateMachineServices,
    max_turns: usize,
    session: &Session,
) -> Result<String> {
    let mut tool_names: Vec<_> = services
        .list_tools(&session.id, None)
        .await?
        .into_iter()
        .filter(super::reply_parts::is_tool_visible_to_model)
        .map(|t| t.name.to_string())
        .collect();
    tool_names.sort_unstable();
    let has_tool = |name: &str| {
        tool_names
            .iter()
            .any(|tool| ToolNameParts::from(tool.as_str()).tool_name == name)
    };
    let mut teammates = services.session_manager.agent_mail().reachable(&session.id);
    teammates.retain(|name| name != MAIN_AGENT);
    render_template(
        "subagent_system.md",
        &SubagentPromptContext {
            name: crate::agents::agent_mail::agent_name(session),
            main_agent: MAIN_AGENT,
            teammates,
            can_send_messages: has_tool("send_message"),
            max_turns,
            tool_count: tool_names.len(),
            available_tools: tool_names.join(", "),
        },
    )
    .map_err(|e| anyhow!("Failed to render subagent system prompt: {}", e))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::conversation::message::MessageErrorKind;
    use tokio::sync::oneshot;

    fn agent() -> AgentLabel {
        AgentLabel {
            id: "docs-id".to_string(),
            name: "docs".to_string(),
            background: true,
        }
    }

    struct Run {
        mail: Arc<AgentMail>,
        to_parent: mpsc::UnboundedSender<SubagentUpdate>,
        from_subagent: mpsc::UnboundedReceiver<SubagentUpdate>,
        presence: Presence,
        shown: mpsc::UnboundedReceiver<AgentEvent>,
    }

    fn new_run() -> Run {
        let mail = Arc::new(AgentMail::default());
        mail.join("main-id", "docs-id", "docs").unwrap();
        let (to_parent, from_subagent) = mpsc::unbounded_channel();
        mail.start("docs-id", &to_parent);
        let (events, shown) = mpsc::unbounded_channel();
        Run {
            presence: Presence {
                mail: Arc::clone(&mail),
                agent: agent(),
                emit: Emitter::new(events, CancellationToken::new()),
            },
            mail,
            to_parent,
            from_subagent,
            shown,
        }
    }

    fn progress(message: &Message) -> Option<&Value> {
        match message.content.as_slice() {
            [MessageContent::SystemNotification(notification)] => {
                notification.data.as_ref()?.get("subagent")
            }
            _ => None,
        }
    }

    async fn next_shown(shown: &mut mpsc::UnboundedReceiver<AgentEvent>) -> Option<Message> {
        match tokio::time::timeout(Duration::from_secs(5), shown.recv())
            .await
            .expect("nothing was shown")
        {
            Some(AgentEvent::Message(message)) => Some(message),
            _ => None,
        }
    }

    #[tokio::test]
    async fn dropping_a_started_run_aborts_it_and_ends_its_presence() {
        let mut run = new_run();
        let (alive, aborted) = oneshot::channel::<()>();
        let to_parent = run.to_parent;
        let updates = spawn_run(
            async move {
                let _alive = alive;
                let _to_parent = to_parent;
                std::future::pending::<SubagentOutcome>().await
            },
            run.from_subagent,
            run.presence,
        );
        assert_eq!(run.mail.reachable("main-id"), ["docs"]);

        drop(updates);

        let ended = tokio::time::timeout(Duration::from_secs(5), aborted).await;
        assert!(ended.expect("the task was not aborted").is_err());
        let finished = next_shown(&mut run.shown).await.unwrap();
        assert_eq!(progress(&finished).unwrap()["state"], FINISHED);
        assert!(next_shown(&mut run.shown).await.is_none());
        assert!(run.mail.reachable("main-id").is_empty());
    }

    #[tokio::test]
    async fn messages_for_the_user_do_not_wait_for_the_parent() {
        let mut run = new_run();
        let to_parent = run.to_parent;
        let _updates = spawn_run(
            async move {
                to_parent
                    .send(SubagentUpdate::ToParent(
                        Message::assistant().with_text("may I run cargo test?"),
                    ))
                    .unwrap();
                std::future::pending::<SubagentOutcome>().await
            },
            run.from_subagent,
            run.presence,
        );

        let shown = next_shown(&mut run.shown).await.unwrap();
        assert_eq!(shown.as_concat_text(), "may I run cargo test?");
    }

    #[tokio::test]
    async fn a_wake_sent_right_before_the_end_arrives_before_the_outcome() {
        let mut run = new_run();
        let to_parent = run.to_parent;
        let mail = Arc::clone(&run.mail);
        let updates: Vec<_> = spawn_run(
            async move {
                let _to_parent = to_parent;
                mail.send("docs-id", MAIN_AGENT, "almost done").unwrap();
                SubagentOutcome::Completed("done".to_string())
            },
            run.from_subagent,
            run.presence,
        )
        .collect()
        .await;

        assert!(matches!(
            updates.as_slice(),
            [
                SubagentUpdate::Wake(_),
                SubagentUpdate::Finished(SubagentOutcome::Completed(_))
            ]
        ));
        let notice = next_shown(&mut run.shown).await.unwrap();
        assert!(progress(&notice).is_none());
        let finished = next_shown(&mut run.shown).await.unwrap();
        assert_eq!(progress(&finished).unwrap()["state"], FINISHED);
        assert!(next_shown(&mut run.shown).await.is_none());
    }

    #[tokio::test]
    async fn a_panicking_run_is_reported_as_failed() {
        let run = new_run();
        let to_parent = run.to_parent;
        let updates: Vec<_> = spawn_run(
            async move {
                let _to_parent = to_parent;
                panic!("subagent crashed")
            },
            run.from_subagent,
            run.presence,
        )
        .collect()
        .await;

        assert!(matches!(
            updates.as_slice(),
            [SubagentUpdate::Finished(SubagentOutcome::Failed(_))]
        ));
        assert!(run.mail.reachable("main-id").is_empty());
    }

    #[tokio::test]
    async fn a_waiting_notice_precedes_the_forwarded_request_with_the_same_id() {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let session_manager = SessionManager::new(temp_dir.path().to_path_buf());
        let agent = agent();
        let (to_parent, mut updates) = mpsc::unbounded_channel();
        let mut reporter = Reporter {
            agent: &agent,
            parent_id: "main-id",
            session_manager: &session_manager,
            to_parent: &to_parent,
            activity: THINKING.to_string(),
            asked: Vec::new(),
        };
        let arguments = json!({"command": "cargo test"})
            .as_object()
            .unwrap()
            .clone();
        for message in [
            Message::assistant().with_action_required(
                "original",
                "developer__shell".to_string(),
                arguments,
                None,
            ),
            Message::assistant().with_text("Tests"),
            Message::assistant().with_text(" pass"),
        ] {
            reporter.on_event(AgentEvent::Message(message)).await;
        }

        let mut next = || match updates.try_recv() {
            Ok(SubagentUpdate::ToParent(message)) => message,
            other => panic!("expected a message for the user, got {other:?}"),
        };
        let waiting = next();
        let request = next();
        let running = next();
        let waiting = progress(&waiting).unwrap();
        assert_eq!(waiting["state"], WAITING);
        assert_eq!(
            waiting["activity"],
            "Waiting for approval: Shell(cargo test)"
        );
        let [MessageContent::ActionRequired(action)] = request.content.as_slice() else {
            panic!("expected the forwarded request");
        };
        let ActionRequiredData::ToolConfirmation { id, .. } = &action.data else {
            panic!("expected a tool confirmation");
        };
        assert_ne!(id, "original");
        assert_eq!(waiting["request_id"], json!(id));
        assert_eq!(progress(&running).unwrap()["state"], RUNNING);
        assert!(updates.try_recv().is_err());
    }

    #[test]
    fn tool_activity_is_one_short_clean_line() {
        let arguments = json!({"flag": true, "command": "cargo\n\u{1b}[31m test"});
        assert_eq!(
            tool_activity("run_shell", arguments.as_object()),
            "Run Shell(cargo [31m test)"
        );
        let arguments = json!({"path": "é".repeat(200)});
        assert_eq!(
            tool_activity("read", arguments.as_object()).chars().count(),
            ACTIVITY_CHARS
        );
        assert_eq!(tool_activity("list-files", None), "List Files");
    }

    #[test]
    fn failure_reason_describes_how_the_subagent_stopped() {
        let cases = [
            (vec![], "stopped without final output".to_string()),
            (
                vec![Message::assistant().with_text("")],
                "stopped without final output".to_string(),
            ),
            (
                vec![Message::assistant().with_text("I gave up")],
                "I gave up".to_string(),
            ),
            (
                vec![Message::assistant()
                    .with_error(MessageErrorKind::ResourceExhausted, "turn budget exhausted")],
                "turn budget exhausted".to_string(),
            ),
        ];
        for (messages, expected) in cases {
            assert_eq!(failure_reason(&messages), expected);
        }
    }
}
