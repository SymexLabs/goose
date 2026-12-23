use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, Result};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use lru::LruCache;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;
use uuid::Uuid;

use super::buffer::EventBuffer;
use super::protocol::{
    Command, CommandAccepted, CreateSession, DaemonError, Event, EventId, RunOutcome, SessionEvent,
    SessionInfo,
};
use crate::acp::server_factory::AcpServer;
use crate::agents::extension_manager::client_context;
use crate::agents::{AgentEvent, Attachment, SessionConfig, StartRunError, StateMachineServices};
use crate::config::{resolve_extensions_for_new_session, Config};
use crate::conversation::message::{Message, MessageContent, SystemNotificationType};
use crate::conversation::Conversation;
use crate::model_config::resolve_provider_and_model_config;
use crate::plugins::mcp_servers::enabled_plugin_mcp_servers;
use crate::session::session_manager::SessionType;
use crate::session::Session;

/// Buffers in use are kept beyond this number; idle ones are dropped, least recently used
/// first, and their clients continue with a `Reset`.
const MAX_BUFFERS: usize = 32;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Runs agent sessions for clients that come and go: a run belongs to the hub and ends when
/// it is done or cancelled, not when a client disconnects.
pub struct DaemonHub {
    server: Arc<AcpServer>,
    buffers: Mutex<LruCache<String, Arc<EventBuffer>>>,
    runs: TaskTracker,
    shutdown: CancellationToken,
    next_connection: AtomicU64,
}

impl DaemonHub {
    pub fn new(server: Arc<AcpServer>) -> Arc<Self> {
        Arc::new(Self {
            server,
            buffers: Mutex::new(LruCache::unbounded()),
            runs: TaskTracker::new(),
            shutdown: CancellationToken::new(),
            // Counts down, away from the ids of the ACP connections, which count up from 0.
            next_connection: AtomicU64::new(u64::MAX),
        })
    }

    pub async fn create_session(
        self: &Arc<Self>,
        request: CreateSession,
    ) -> Result<SessionInfo, DaemonError> {
        let hub = Arc::clone(self);
        run_to_completion(async move { hub.create(request).await }).await
    }

    /// The sessions with a buffer in this daemon.
    pub async fn list_sessions(&self) -> Result<Vec<SessionInfo>, DaemonError> {
        let session_ids: Vec<String> = self
            .buffers
            .lock()
            .expect("event buffers poisoned")
            .iter()
            .map(|(session_id, _)| session_id.clone())
            .collect();
        let mut sessions = Vec::with_capacity(session_ids.len());
        for session_id in session_ids {
            match self.session(&session_id).await {
                Ok(session) => sessions.push(session),
                // Deleted through another client.
                Err(DaemonError::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(sessions)
    }

    pub async fn session(&self, session_id: &str) -> Result<SessionInfo, DaemonError> {
        let services = self.server.services().await?;
        let session = find_session(&services, session_id).await?;
        Ok(SessionInfo {
            active_run_id: services.runtime.runs.agent_run_id(session_id),
            id: session.id,
            name: session.name,
            working_dir: session.working_dir,
        })
    }

    pub async fn command(
        self: &Arc<Self>,
        session_id: &str,
        command: Command,
    ) -> Result<CommandAccepted, DaemonError> {
        let hub = Arc::clone(self);
        let session_id = session_id.to_string();
        run_to_completion(async move { hub.execute(session_id, command).await }).await
    }

    /// The events after `after`, then the live ones. When that position is not available,
    /// and for a session older than its buffer, the stream starts with `Event::Reset`.
    pub async fn subscribe(
        self: &Arc<Self>,
        session_id: &str,
        after: Option<EventId>,
    ) -> Result<BoxStream<'static, SessionEvent>, DaemonError> {
        let services = self.server.services().await?;
        find_session(&services, session_id).await?;
        let buffer = self.buffer(session_id, EventBuffer::with_history)?;
        let session_manager = Arc::clone(&services.session_manager);
        let session_id = session_id.to_string();
        Ok(buffer.subscribe(after, move || {
            let session_manager = Arc::clone(&session_manager);
            let session_id = session_id.clone();
            async move {
                let session = session_manager.get_session(&session_id, true).await?;
                Ok(session.conversation.unwrap_or_default())
            }
        }))
    }

    /// Cancels every run, waits a limited time until they are recorded, and ends all
    /// subscriptions after their last event. Commands and subscriptions are refused from
    /// the start.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        self.runs.close();
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, self.runs.wait())
            .await
            .is_err()
        {
            warn!("Shutting down while agent runs are still stopping");
        }
        for (_, buffer) in self.buffers.lock().expect("event buffers poisoned").iter() {
            buffer.close();
        }
    }

    async fn create(&self, request: CreateSession) -> Result<SessionInfo, DaemonError> {
        self.refuse_during_shutdown()?;
        let CreateSession { working_dir, name } = request;
        if !working_dir.is_absolute() || !working_dir.is_dir() {
            return Err(DaemonError::Invalid(format!(
                "working_dir must be the absolute path of an existing directory: {}",
                working_dir.display()
            )));
        }

        let services = self.server.services().await?;
        let config = Config::global();
        let (provider, model_config) =
            resolve_provider_and_model_config(config, None, None, None).await?;
        let mut extensions = resolve_extensions_for_new_session(None, None);
        for plugin in enabled_plugin_mcp_servers(Some(&working_dir)) {
            extensions.retain(|extension| extension.key() != plugin.key());
            extensions.push(plugin);
        }

        let session_manager = &services.session_manager;
        let session = session_manager
            .create_session(
                working_dir,
                "New Chat".to_string(),
                SessionType::User,
                config.get_goose_mode().unwrap_or_default(),
            )
            .await?;
        session_manager
            .update(&session.id)
            .provider_name(provider)
            .model_config(model_config)
            .user_provided_name(name.unwrap_or_default())
            .apply()
            .await?;
        session_manager
            .update_enabled_extensions(&session.id, |selected| *selected = extensions)
            .await?;
        self.buffer(&session.id, EventBuffer::new)?;

        services.touch_session(&session.id).await;
        // A slow extension must not hold up the answer; the first run waits for the same
        // start instead of beginning a second one.
        let tools = services.current_tools(&session.id).await?;
        tokio::spawn(async move {
            for extension in tools.start().await {
                if let Some(error) = extension.error {
                    warn!(extension = %extension.name, %error, "Extension failed to start");
                }
            }
        });

        self.session(&session.id).await
    }

    async fn execute(
        &self,
        session_id: String,
        command: Command,
    ) -> Result<CommandAccepted, DaemonError> {
        self.refuse_during_shutdown()?;
        let services = self.server.services().await?;
        find_session(&services, &session_id).await?;
        let runs = &services.runtime.runs;
        let run_id = match command {
            Command::Start { prompt } => self.start(services, session_id, prompt).await?,
            Command::Cancel { run_id } => {
                // Read before the check, so it cannot be the token of a run that starts later.
                let cancel = runs.agent_cancel_token(&session_id);
                require_active_run(&services, &session_id, &run_id)?;
                if let Some(cancel) = cancel {
                    cancel.cancel();
                }
                run_id
            }
            Command::Steer { run_id, text } => {
                require_text(&text)?;
                require_active_run(&services, &session_id, &run_id)?;
                let message = Message::user()
                    .with_text(text)
                    .with_id(format!("steer_{}", Uuid::new_v4()));
                services.steer(&session_id, message).await?;
                run_id
            }
            Command::Confirm {
                request_id,
                permission,
            } => {
                let run_id = runs
                    .agent_run_id(&session_id)
                    .ok_or_else(|| DaemonError::Conflict("no active run".to_string()))?;
                services
                    .submit_tool_confirmation(&session_id, &request_id, permission)
                    .await
                    .map_err(|error| match error.is::<sqlx::Error>() {
                        true => DaemonError::Internal(error),
                        false => DaemonError::Conflict(error.to_string()),
                    })?;
                run_id
            }
        };
        Ok(CommandAccepted { run_id })
    }

    async fn start(
        &self,
        services: Arc<StateMachineServices>,
        session_id: String,
        prompt: String,
    ) -> Result<String, DaemonError> {
        require_text(&prompt)?;
        // Taken before `buffer` checks for a shutdown: either that refuses this run, or the
        // shutdown waits for it.
        let tracked = self.runs.token();
        let buffer = self.buffer(&session_id, EventBuffer::with_history)?;
        let run_id = format!("run_{}", Uuid::new_v4());
        let run = Run {
            // Its own connection keeps the session open when an ACP client closes it.
            connection: self.next_connection.fetch_sub(1, Ordering::Relaxed),
            cancel: self.shutdown.child_token(),
            run_id: run_id.clone(),
            services,
            session_id,
            buffer,
        };
        run.register().await?;
        run.buffer.append(Event::RunStarted {
            run_id: run_id.clone(),
            prompt: prompt.clone(),
        });
        tokio::spawn(async move {
            run.drive(prompt).await;
            drop(tracked);
        });
        Ok(run_id)
    }

    fn buffer(
        &self,
        session_id: &str,
        create: fn() -> EventBuffer,
    ) -> Result<Arc<EventBuffer>, DaemonError> {
        let mut buffers = self.buffers.lock().expect("event buffers poisoned");
        // Under the lock, so a buffer is either refused here or closed by `shutdown`.
        self.refuse_during_shutdown()?;
        if let Some(buffer) = buffers.get(session_id) {
            return Ok(Arc::clone(buffer));
        }
        let buffer = Arc::new(create());
        buffers.put(session_id.to_string(), Arc::clone(&buffer));
        let excess = buffers.len().saturating_sub(MAX_BUFFERS);
        // Runs and subscriptions hold their buffer, so one only the map holds is idle.
        let idle: Vec<String> = buffers
            .iter()
            .rev()
            .filter(|(_, buffer)| Arc::strong_count(buffer) == 1)
            .map(|(session_id, _)| session_id.clone())
            .take(excess)
            .collect();
        for session_id in idle {
            buffers.pop(&session_id);
        }
        Ok(buffer)
    }

    fn refuse_during_shutdown(&self) -> Result<(), DaemonError> {
        if self.shutdown.is_cancelled() {
            return Err(DaemonError::Conflict(
                "the daemon is shutting down".to_string(),
            ));
        }
        Ok(())
    }
}

/// An HTTP handler is dropped when its client disconnects; the work it began must not stop
/// halfway, for instance between registering a run and driving it.
async fn run_to_completion<T: Send + 'static>(
    work: impl Future<Output = Result<T, DaemonError>> + Send + 'static,
) -> Result<T, DaemonError> {
    tokio::spawn(work)
        .await
        .map_err(|error| DaemonError::Internal(error.into()))?
}

async fn find_session(
    services: &StateMachineServices,
    session_id: &str,
) -> Result<Session, DaemonError> {
    services
        .session_manager
        .get_session(session_id, false)
        .await
        .map_err(|error| match error.is::<sqlx::Error>() {
            true => DaemonError::Internal(error),
            false => DaemonError::NotFound(format!("session '{session_id}' not found")),
        })
}

fn require_text(text: &str) -> Result<(), DaemonError> {
    if text.trim().is_empty() {
        return Err(DaemonError::Invalid("the text is empty".to_string()));
    }
    Ok(())
}

fn require_active_run(
    services: &StateMachineServices,
    session_id: &str,
    run_id: &str,
) -> Result<(), DaemonError> {
    match services.runtime.runs.agent_run_id(session_id) {
        Some(active) if active == run_id => Ok(()),
        Some(active) => Err(DaemonError::Conflict(format!(
            "run '{run_id}' is not active; the active run is '{active}'"
        ))),
        None => Err(DaemonError::Conflict(format!(
            "run '{run_id}' is not active"
        ))),
    }
}

struct Run {
    run_id: String,
    session_id: String,
    connection: u64,
    cancel: CancellationToken,
    services: Arc<StateMachineServices>,
    buffer: Arc<EventBuffer>,
}

impl Run {
    async fn register(&self) -> Result<(), DaemonError> {
        let attachment = Attachment {
            client: client_context(&self.services.goose_platform, None),
            session_names: None,
        };
        self.services
            .start_prompt_run(
                &self.session_id,
                self.connection,
                attachment,
                self.run_id.clone(),
                self.cancel.clone(),
            )
            .await
            .map_err(|error| {
                DaemonError::Conflict(match error {
                    StartRunError::AgentRunExists { run_id } => {
                        format!("the session already has the active run '{run_id}'")
                    }
                    StartRunError::LiveVoiceInteractionExists => {
                        "the session has an active Live conversation".to_string()
                    }
                    StartRunError::LiveVoiceInteractionMissing => {
                        unreachable!("prompt runs do not require Live")
                    }
                })
            })?;
        // One accepted just as the previous run ended was not meant for this run.
        self.services.discard_pending_steers(&self.session_id);
        Ok(())
    }

    async fn drive(self, prompt: String) {
        let result = AssertUnwindSafe(self.reply(prompt))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(anyhow!("the agent run panicked")));
        let outcome = if self.cancel.is_cancelled() {
            RunOutcome::Cancelled
        } else {
            match result {
                Ok(None) => RunOutcome::Completed,
                Ok(Some(error)) => RunOutcome::Failed { error },
                Err(error) => RunOutcome::Failed {
                    error: format!("{error:#}"),
                },
            }
        };
        self.buffer.finish_run(self.run_id.clone(), outcome, || {
            let runs = &self.services.runtime.runs;
            if runs.remove_agent_run(&self.session_id, &self.run_id) {
                self.services.discard_pending_steers(&self.session_id);
            }
        });
        self.services.detach_connection(self.connection).await;
    }

    /// Runs the prompt and returns the error the agent ended with, if it did.
    async fn reply(&self, prompt: String) -> Result<Option<String>> {
        // The buffer recognizes a saved prompt by the id of its run.
        let message = Message::user()
            .with_text(prompt)
            .with_id(self.run_id.clone());
        let session_config = SessionConfig {
            id: self.session_id.clone(),
            schedule_id: None,
            max_turns: None,
        };
        let mut events = self
            .services
            .reply(message, session_config, Some(self.cancel.clone()))
            .await?;
        let mut last_message_was_error = false;
        while let Some(event) = events.next().await {
            let event = match event? {
                // Elicitation requests are among these, but no command answers them yet.
                AgentEvent::Message(message) => {
                    last_message_was_error = message.error_kind().is_some();
                    Event::Message { message }
                }
                AgentEvent::Usage(usage) => Event::Usage {
                    input_tokens: usage.usage.input_tokens,
                    output_tokens: usage.usage.output_tokens,
                },
                AgentEvent::HistoryReplaced(conversation) => {
                    Event::HistoryReplaced { conversation }
                }
                AgentEvent::MessageUsage { .. } | AgentEvent::McpNotification(_) => continue,
            };
            self.buffer.append(event);
        }
        if !last_message_was_error {
            return Ok(None);
        }
        // It may have been a subagent's; the run failed if its own conversation ends with it.
        let session = self
            .services
            .session_manager
            .get_session(&self.session_id, true)
            .await?;
        Ok(session
            .conversation
            .as_ref()
            .and_then(Conversation::last)
            .and_then(error_text))
    }
}

fn error_text(message: &Message) -> Option<String> {
    message.content.iter().find_map(|content| match content {
        MessageContent::Error(error) => Some(error.message.clone()),
        MessageContent::SystemNotification(notification)
            if notification.notification_type == SystemNotificationType::CreditsExhausted =>
        {
            Some(notification.msg.clone())
        }
        _ => None,
    })
}

#[cfg(all(test, feature = "scheduler"))]
mod tests {
    use super::*;
    use crate::acp::server::AcpBuiltinSelection;
    use crate::acp::server_factory::AcpServerFactoryConfig;
    use crate::agents::GoosePlatform;
    use crate::config::GooseMode;
    use crate::permission::Permission;
    use crate::providers::base::{MessageStream, Provider};
    use oi_kit_providers::conversation::token_usage::{ProviderUsage, Usage};
    use oi_kit_providers::errors::ProviderError;
    use oi_kit_providers::model::ModelConfig;
    use tokio::sync::Semaphore;

    /// Answers "partial answer", waiting for a permit in the middle.
    struct GatedProvider {
        gate: Arc<Semaphore>,
    }

    #[async_trait::async_trait]
    impl Provider for GatedProvider {
        fn get_name(&self) -> &str {
            "gated"
        }

        async fn get_context_limit(&self, _model: &str, _override: Option<usize>) -> usize {
            100_000
        }

        async fn stream(
            &self,
            _model_config: &ModelConfig,
            _system: &str,
            _messages: &[Message],
            _tools: &[rmcp::model::Tool],
        ) -> Result<MessageStream, ProviderError> {
            let gate = Arc::clone(&self.gate);
            let id = format!("msg_{}", Uuid::new_v4());
            Ok(Box::pin(async_stream::stream! {
                let delta = |text: &str| Message::assistant().with_id(id.clone()).with_text(text);
                yield Ok::<_, ProviderError>((Some(delta("partial ")), None));
                gate.acquire().await.unwrap().forget();
                let usage = ProviderUsage::new("model".into(), Usage::new(Some(2), Some(1), Some(3)));
                yield Ok((Some(delta("answer")), Some(usage)));
            }))
        }
    }

    struct Fixture {
        hub: Arc<DaemonHub>,
        session_id: String,
        gate: Arc<Semaphore>,
        dir: tempfile::TempDir,
    }

    impl Fixture {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let server = Arc::new(AcpServer::new_for_test(
                AcpServerFactoryConfig {
                    builtins: AcpBuiltinSelection::default(),
                    config_dir: dir.path().to_path_buf(),
                    goose_platform: GoosePlatform::GooseCli,
                    additional_source_roots: Vec::new(),
                    session_cwd: None,
                    enable_scheduler: false,
                },
                dir.path().to_path_buf(),
            ));
            let services = server.services().await.unwrap();
            let session = services
                .session_manager
                .create_session(
                    dir.path().to_path_buf(),
                    "test".to_string(),
                    SessionType::User,
                    GooseMode::Auto,
                )
                .await
                .unwrap();
            services
                .session_manager
                .update(&session.id)
                .provider_name("gated")
                .model_config(ModelConfig::new("model"))
                .user_provided_name("test")
                .apply()
                .await
                .unwrap();
            let gate = Arc::new(Semaphore::new(0));
            services
                .providers
                .set_provider(
                    &session.id,
                    Arc::new(GatedProvider {
                        gate: Arc::clone(&gate),
                    }),
                )
                .await;
            Self {
                hub: DaemonHub::new(server),
                session_id: session.id,
                gate,
                dir,
            }
        }

        async fn send(&self, command: Command) -> Result<String, DaemonError> {
            self.hub
                .command(&self.session_id, command)
                .await
                .map(|accepted| accepted.run_id)
        }

        async fn start(&self) -> Result<String, DaemonError> {
            self.send(Command::Start {
                prompt: "hello".to_string(),
            })
            .await
        }

        async fn subscribe(&self, after: Option<EventId>) -> BoxStream<'static, SessionEvent> {
            self.hub.subscribe(&self.session_id, after).await.unwrap()
        }
    }

    async fn next(events: &mut BoxStream<'static, SessionEvent>) -> SessionEvent {
        tokio::time::timeout(Duration::from_secs(20), events.next())
            .await
            .expect("an event arrives")
            .expect("the subscription is open")
    }

    async fn until(
        events: &mut BoxStream<'static, SessionEvent>,
        last: impl Fn(&Event) -> bool,
    ) -> Vec<Event> {
        let mut seen = Vec::new();
        loop {
            let event = next(events).await.event;
            let done = last(&event);
            seen.push(event);
            if done {
                return seen;
            }
        }
    }

    fn is_finished(event: &Event) -> bool {
        matches!(event, Event::RunFinished { .. })
    }

    fn is_partial(event: &Event) -> bool {
        matches!(event, Event::Message { message } if message.as_concat_text() == "partial ")
    }

    fn text(events: &[Event]) -> String {
        events
            .iter()
            .filter_map(|event| match event {
                Event::Message { message } => Some(message.as_concat_text()),
                _ => None,
            })
            .collect()
    }

    fn finished(run_id: &str, outcome: RunOutcome) -> impl Fn(&Event) -> bool + '_ {
        move |event| {
            matches!(
                event,
                Event::RunFinished { run_id: id, outcome: actual }
                    if id == run_id && *actual == outcome
            )
        }
    }

    #[tokio::test]
    async fn a_run_finishes_without_subscribers_and_is_replayed() {
        let fixture = Fixture::new().await;
        let before = next(&mut fixture.subscribe(None).await).await;
        assert!(matches!(before.event, Event::Reset { .. }));

        let run_id = fixture.start().await.unwrap();
        fixture.gate.add_permits(1);
        fixture.hub.runs.close();
        fixture.hub.runs.wait().await;

        let mut replay = fixture.subscribe(Some(before.id)).await;
        let events = until(&mut replay, is_finished).await;
        assert!(matches!(&events[0], Event::RunStarted { run_id: id, .. } if *id == run_id));
        assert_eq!(text(&events), "partial answer");
        assert!(finished(&run_id, RunOutcome::Completed)(
            events.last().unwrap()
        ));

        let reset = next(&mut fixture.subscribe(None).await).await.event;
        let Event::Reset {
            conversation,
            active_run_id: None,
        } = reset
        else {
            panic!("expected a reset without an active run, got {reset:?}");
        };
        let ids: Vec<_> = conversation
            .messages()
            .iter()
            .filter(|message| message.is_user_visible())
            .filter_map(|message| message.id.clone())
            .collect();
        assert!(ids.contains(&run_id));
    }

    #[tokio::test]
    async fn a_session_has_one_run_and_accepts_the_next_after_run_finished() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        let first = fixture.start().await.unwrap();

        let Err(DaemonError::Conflict(message)) = fixture.start().await else {
            panic!("a second run must be refused");
        };
        assert!(message.contains(&first));

        fixture.gate.add_permits(2);
        until(&mut events, is_finished).await;
        let second = fixture.start().await.unwrap();
        let rest = until(&mut events, is_finished).await;
        assert!(matches!(&rest[0], Event::RunStarted { run_id, .. } if *run_id == second));
        assert!(finished(&second, RunOutcome::Completed)(
            rest.last().unwrap()
        ));
    }

    #[tokio::test]
    async fn a_cancelled_run_finishes_once() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        let run_id = fixture.start().await.unwrap();
        until(&mut events, is_partial).await;

        let wrong_run = Command::Cancel {
            run_id: "run_other".to_string(),
        };
        assert!(matches!(
            fixture.send(wrong_run).await,
            Err(DaemonError::Conflict(_))
        ));
        let unknown_request = Command::Confirm {
            request_id: "unknown".to_string(),
            permission: Permission::AllowOnce,
        };
        assert!(matches!(
            fixture.send(unknown_request).await,
            Err(DaemonError::Conflict(_))
        ));

        fixture
            .send(Command::Cancel {
                run_id: run_id.clone(),
            })
            .await
            .unwrap();
        let cancelled = until(&mut events, is_finished).await;
        assert!(finished(&run_id, RunOutcome::Cancelled)(
            cancelled.last().unwrap()
        ));

        fixture.hub.shutdown().await;
        let rest: Vec<_> = events.collect().await;
        assert!(!rest.iter().any(|event| is_finished(&event.event)));
    }

    #[tokio::test]
    async fn a_reset_during_a_run_includes_the_message_being_written() {
        let fixture = Fixture::new().await;
        let mut first = fixture.subscribe(None).await;
        let run_id = fixture.start().await.unwrap();
        until(&mut first, is_partial).await;

        let mut late = fixture.subscribe(None).await;
        let Event::Reset {
            conversation,
            active_run_id,
        } = next(&mut late).await.event
        else {
            panic!("expected a reset");
        };
        assert_eq!(active_run_id.as_ref(), Some(&run_id));
        assert!(conversation
            .messages()
            .iter()
            .any(|message| message.id.as_ref() == Some(&run_id)));

        fixture.gate.add_permits(1);
        let events = until(&mut late, is_finished).await;
        assert!(!events
            .iter()
            .any(|event| matches!(event, Event::RunStarted { .. })));
        assert_eq!(text(&events), "partial answer");
    }

    #[tokio::test]
    async fn shutdown_cancels_runs_ends_subscriptions_and_refuses_commands() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        let run_id = fixture.start().await.unwrap();
        until(&mut events, is_partial).await;

        fixture.hub.shutdown().await;
        let rest: Vec<_> = events.map(|event| event.event).collect().await;
        assert!(finished(&run_id, RunOutcome::Cancelled)(
            rest.last().unwrap()
        ));
        assert!(matches!(
            fixture.start().await,
            Err(DaemonError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn requests_for_missing_sessions_and_directories_are_refused() {
        let fixture = Fixture::new().await;
        assert!(matches!(
            fixture.hub.session("missing").await,
            Err(DaemonError::NotFound(_))
        ));
        for working_dir in ["relative".into(), fixture.dir.path().join("missing")] {
            let request = CreateSession {
                working_dir,
                name: None,
            };
            assert!(matches!(
                fixture.hub.create_session(request).await,
                Err(DaemonError::Invalid(_))
            ));
        }
    }

    #[tokio::test]
    async fn only_idle_buffers_are_dropped() {
        let fixture = Fixture::new().await;
        let in_use = fixture.hub.buffer("in use", EventBuffer::new).unwrap();
        fixture.hub.buffer("idle", EventBuffer::new).unwrap();
        for index in 0..MAX_BUFFERS {
            fixture
                .hub
                .buffer(&index.to_string(), EventBuffer::new)
                .unwrap();
        }
        let buffers = fixture.hub.buffers.lock().unwrap();
        assert_eq!(buffers.len(), MAX_BUFFERS);
        assert!(!buffers.contains("idle"));
        assert!(Arc::ptr_eq(buffers.peek("in use").unwrap(), &in_use));
    }
}
