use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once, Weak};
use std::time::Duration;

use anyhow::{anyhow, Result};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use lru::LruCache;
use oi_kit_providers::model::ModelConfig;
use rmcp::model::ElicitationAction;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;
use uuid::Uuid;

use super::buffer::{EventBuffer, Request, RequestKind};
use super::protocol::{
    Command, CommandAccepted, CreateSession, DaemonError, Event, EventId, RunOutcome, SessionEvent,
    SessionInfo, SessionSettings, UpdateSettings,
};
use crate::acp::server_factory::AcpServer;
use crate::action_required_manager::InactiveElicitation;
use crate::agents::extension_manager::client_context;
use crate::agents::provider_manager::model_config_for;
use crate::agents::{AgentEvent, Attachment, SessionConfig, StartRunError, StateMachineServices};
use crate::config::{configured_model_for_provider, resolve_extensions_for_new_session, Config};
use crate::context_limit::get_context_limit;
use crate::conversation::message::{
    ActionRequiredData, Message, MessageContent, SystemNotificationType,
};
use crate::conversation::Conversation;
use crate::elicitation::pending_elicitation;
use crate::model_config::{model_config_from_user_config, resolve_provider_and_model_config};
use crate::plugins::mcp_servers::enabled_plugin_mcp_servers;
use crate::providers::inventory::ProviderInventoryService;
use crate::providers::{get_from_registry, is_acp_provider};
use crate::session::session_manager::SessionType;
use crate::session::Session;

/// Buffers in use are kept beyond this number; idle ones are dropped, least recently used
/// first, and their clients continue with a `Reset`.
const MAX_STORED_SESSIONS: usize = 200;
const MAX_BUFFERS: usize = 32;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
/// Far more than can wait to be read; the ids of read ones are in the conversation.
const MAX_STEER_IDS: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// Runs agent sessions for clients that come and go: a run belongs to the hub and ends when
/// it is done or cancelled, not when a client disconnects.
pub struct DaemonHub {
    this: Weak<Self>,
    server: Arc<AcpServer>,
    buffers: Mutex<LruCache<String, Arc<EventBuffer>>>,
    /// Run id and message id of the steers accepted last.
    steers: Mutex<LruCache<(String, String), ()>>,
    runs: TaskTracker,
    /// The ids of the hub's own runs; the buffers have the events of these only.
    own_runs: Arc<Mutex<HashSet<String>>>,
    observe_runs: Once,
    shutdown: CancellationToken,
    next_connection: AtomicU64,
}

impl DaemonHub {
    pub fn new(server: Arc<AcpServer>) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            server,
            buffers: Mutex::new(LruCache::unbounded()),
            steers: Mutex::new(LruCache::new(MAX_STEER_IDS)),
            runs: TaskTracker::new(),
            own_runs: Arc::default(),
            observe_runs: Once::new(),
            shutdown: CancellationToken::new(),
            // Counts down, away from the ids of the ACP connections, which count up from 0.
            next_connection: AtomicU64::new(u64::MAX),
        })
    }

    /// Every buffer is created after a call of this, so no run of another client is missed.
    async fn services(&self) -> Result<Arc<StateMachineServices>> {
        let services = self.server.services().await?;
        self.observe_runs.call_once(|| {
            let hub = Weak::clone(&self.this);
            services.runtime.runs.observe(move |session_id, run_id| {
                if let Some(hub) = hub.upgrade() {
                    hub.run_changed(session_id, run_id);
                }
            });
        });
        Ok(services)
    }

    /// A run of another client changes the conversation without passing its events here.
    fn run_changed(&self, session_id: &str, run_id: Option<&str>) {
        // Checked first: `finish_run` removes an own run while it holds the buffer's lock.
        let own = run_id.is_some_and(|run_id| {
            self.own_runs
                .lock()
                .expect("own runs poisoned")
                .contains(run_id)
        });
        if own {
            return;
        }
        if let Some(buffer) = self.existing_buffer(session_id) {
            buffer.invalidate();
        }
    }

    fn existing_buffer(&self, session_id: &str) -> Option<Arc<EventBuffer>> {
        self.buffers
            .lock()
            .expect("event buffers poisoned")
            .peek(session_id)
            .cloned()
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

    /// The sessions saved on this machine, latest first.
    pub async fn stored_sessions(&self) -> Result<Vec<SessionInfo>, DaemonError> {
        let services = self.services().await?;
        let sessions = services
            .session_manager
            .list_sessions_with_limit(MAX_STORED_SESSIONS)
            .await?;
        Ok(sessions
            .into_iter()
            .map(|session| SessionInfo {
                active_run_id: services.runtime.runs.agent_run_id(&session.id),
                id: session.id,
                name: session.name,
                working_dir: session.working_dir,
            })
            .collect())
    }

    pub async fn session(&self, session_id: &str) -> Result<SessionInfo, DaemonError> {
        let services = self.services().await?;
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

    pub async fn settings(&self, session_id: &str) -> Result<SessionSettings, DaemonError> {
        let services = self.services().await?;
        let session_id = session_id.to_string();
        run_to_completion(async move {
            let session = find_session(&services, &session_id).await?;
            // Its provider is released together with the session.
            services.touch_session(&session_id).await;
            let provider = services.providers.provider_for(&session).await?;
            let model = model_config_for(&session)?.model_name;
            let context_limit = get_context_limit(provider.as_ref(), &model).await?;
            Ok(SessionSettings {
                provider: provider.get_name().to_string(),
                model,
                mode: session.goose_mode,
                context_used: session.usage.total_tokens.unwrap_or(0).max(0) as usize,
                context_limit,
            })
        })
        .await
    }

    pub async fn update_settings(
        self: &Arc<Self>,
        session_id: &str,
        update: UpdateSettings,
    ) -> Result<SessionSettings, DaemonError> {
        let hub = Arc::clone(self);
        let session_id = session_id.to_string();
        run_to_completion(async move {
            hub.change_settings(&session_id, update).await?;
            hub.settings(&session_id).await
        })
        .await
    }

    /// The events after `after`, then the live ones. When that position is not available,
    /// and for a session older than its buffer, the stream starts with `Event::Reset`.
    pub async fn subscribe(
        self: &Arc<Self>,
        session_id: &str,
        after: Option<EventId>,
    ) -> Result<BoxStream<'static, SessionEvent>, DaemonError> {
        let services = self.services().await?;
        find_session(&services, session_id).await?;
        let buffer = self.buffer(session_id, EventBuffer::with_history)?;
        let session_manager = Arc::clone(&services.session_manager);
        let session_id = session_id.to_string();
        let loading = Arc::clone(&buffer);
        Ok(buffer.subscribe(after, move || {
            let session_manager = Arc::clone(&session_manager);
            let session_id = session_id.clone();
            let buffer = Arc::clone(&loading);
            async move {
                let session = session_manager.get_session(&session_id, true).await?;
                // Nothing announces that a form was answered elsewhere or timed out, or that
                // the subagent that asked has ended.
                for request in buffer.unanswered() {
                    let waiting = match request.kind {
                        RequestKind::Approval => true,
                        RequestKind::SubagentApproval => {
                            session_manager.action_required().is_forwarded(&request.id)
                        }
                        RequestKind::Form => {
                            pending_elicitation(&session_manager, &session_id, &request.id)
                                .await
                                .is_some()
                        }
                    };
                    if !waiting {
                        buffer.settle(&request.id);
                    }
                }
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
        // Not closed under the map's lock: a run that ends holds its buffer's lock while it
        // waits for the run registry, which holds its own while `run_changed` uses the map.
        let buffers: Vec<_> = self
            .buffers
            .lock()
            .expect("event buffers poisoned")
            .iter()
            .map(|(_, buffer)| Arc::clone(buffer))
            .collect();
        for buffer in buffers {
            buffer.close();
        }
    }

    async fn create(&self, request: CreateSession) -> Result<SessionInfo, DaemonError> {
        self.refuse_during_shutdown()?;
        let CreateSession { working_dir, name } = request;
        // A client on another machine does not know the home directory of this one.
        let working_dir = match (working_dir.strip_prefix("~"), dirs::home_dir()) {
            (Ok(inside_home), Some(home)) => home.join(inside_home),
            _ => working_dir,
        };
        if !working_dir.is_absolute() || !working_dir.is_dir() {
            return Err(DaemonError::Invalid(format!(
                "working_dir must be the absolute path of an existing directory: {}",
                working_dir.display()
            )));
        }

        let services = self.services().await?;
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
        let services = self.services().await?;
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
            Command::Steer {
                run_id,
                message_id,
                text,
            } => {
                require_text(&text)?;
                if message_id.trim().is_empty() {
                    return Err(DaemonError::Invalid("the message_id is empty".to_string()));
                }
                require_active_run(&services, &session_id, &run_id)?;
                self.claim_steer_id(&services, &session_id, &run_id, &message_id)
                    .await?;
                let message = Message::user().with_text(text).with_id(message_id);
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
                let result = services
                    .submit_tool_confirmation(&session_id, &request_id, permission)
                    .await
                    .map_err(|error| match error.is::<sqlx::Error>() {
                        true => DaemonError::Internal(error),
                        false => DaemonError::Conflict(error.to_string()),
                    });
                self.settle_request(&session_id, &request_id, &result);
                result?;
                run_id
            }
            Command::Answer {
                request_id,
                action,
                data,
            } => {
                if action == ElicitationAction::Accept && !data.is_object() {
                    return Err(DaemonError::Invalid(
                        "the data of an accepted form must be an object".to_string(),
                    ));
                }
                let run_id = runs
                    .agent_run_id(&session_id)
                    .ok_or_else(|| DaemonError::Conflict("no active run".to_string()))?;
                let result = answer_elicitation(
                    &services,
                    session_id.clone(),
                    request_id.clone(),
                    action,
                    data,
                )
                .await;
                self.settle_request(&session_id, &request_id, &result);
                result?;
                run_id
            }
        };
        Ok(CommandAccepted { run_id })
    }

    /// A conflict means that the request was answered elsewhere or that nothing waits for it.
    fn settle_request(&self, session_id: &str, request_id: &str, result: &Result<(), DaemonError>) {
        if !matches!(result, Ok(()) | Err(DaemonError::Conflict(_))) {
            return;
        }
        if let Some(buffer) = self.existing_buffer(session_id) {
            buffer.settle(request_id);
        }
    }

    async fn change_settings(
        &self,
        session_id: &str,
        update: UpdateSettings,
    ) -> Result<(), DaemonError> {
        self.refuse_during_shutdown()?;
        let services = self.services().await?;
        let _change = SettingsChange::begin(Arc::clone(&services), session_id)?;
        let session = find_session(&services, session_id).await?;
        let UpdateSettings {
            mode,
            provider,
            model,
            name,
        } = update;
        if name.as_ref().is_some_and(|name| name.trim().is_empty()) {
            return Err(DaemonError::Invalid("the name is empty".to_string()));
        }
        services.touch_session(session_id).await;
        let switch = if provider.is_some() || model.is_some() {
            resolve_model_switch(&services, session, provider.as_deref(), model.as_deref()).await?
        } else {
            None
        };

        if let Some((provider, model_config)) = switch {
            services
                .switch_provider(session_id, &provider, model_config)
                .await?;
        }
        if let Some(mode) = mode {
            services.update_goose_mode(mode, session_id).await?;
        }
        if let Some(name) = name {
            services
                .session_manager
                .update(session_id)
                .user_provided_name(name)
                .apply()
                .await?;
        }
        Ok(())
    }

    /// Refuses an id that a saved message or a steer still waiting to be read has.
    async fn claim_steer_id(
        &self,
        services: &StateMachineServices,
        session_id: &str,
        run_id: &str,
        message_id: &str,
    ) -> Result<(), DaemonError> {
        let saved = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE message_id = ? AND session_id = ?)",
        )
        .bind(message_id)
        .bind(session_id)
        .fetch_one(services.session_manager.storage().pool().await?)
        .await
        .map_err(|error| DaemonError::Internal(error.into()))?;
        let claimed = saved
            || self
                .steers
                .lock()
                .expect("steer ids poisoned")
                .put((run_id.to_string(), message_id.to_string()), ())
                .is_some();
        if claimed {
            return Err(DaemonError::Conflict(format!(
                "the session already has a message '{message_id}'"
            )));
        }
        Ok(())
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
            _own: OwnRun::new(&self.own_runs, &run_id),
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

/// Keeps every client from starting a run while the settings of a session change. No client
/// sees it as a run.
struct SettingsChange {
    services: Arc<StateMachineServices>,
    session_id: String,
}

impl SettingsChange {
    fn begin(services: Arc<StateMachineServices>, session_id: &str) -> Result<Self, DaemonError> {
        let runs = &services.runtime.runs;
        if !runs.reserve(session_id) {
            return Err(DaemonError::Conflict(match runs.agent_run_id(session_id) {
                Some(run_id) => format!("the session has the active run '{run_id}'"),
                None => "the session has an active Live conversation or its settings are changing"
                    .to_string(),
            }));
        }
        Ok(Self {
            services,
            session_id: session_id.to_string(),
        })
    }
}

impl Drop for SettingsChange {
    fn drop(&mut self) {
        self.services.runtime.runs.release(&self.session_id);
    }
}

/// The provider and model configuration to switch to, or `None` when the session already
/// uses them.
async fn resolve_model_switch(
    services: &StateMachineServices,
    mut session: Session,
    provider: Option<&str>,
    model: Option<&str>,
) -> Result<Option<(String, ModelConfig)>, DaemonError> {
    let config = Config::global();
    let current_provider = services.providers.provider_for(&session).await?;
    let current_name = current_provider.get_name();
    let current_config = model_config_for(&session)?;

    let target = provider.map_or(current_name, str::trim);
    if target.is_empty() {
        return Err(DaemonError::Invalid("the provider is empty".to_string()));
    }
    if get_from_registry(target).await.is_err() {
        return Err(DaemonError::Invalid(format!("unknown provider '{target}'")));
    }
    if is_acp_provider(target) {
        return Err(DaemonError::Invalid(format!(
            "switching the model is not supported for the ACP provider '{target}'"
        )));
    }
    if current_provider.manages_own_context() {
        return Err(manages_own_context(current_name));
    }

    let model = model.map(str::trim).filter(|model| !model.is_empty());
    if model.is_some_and(|model| model.contains(char::is_whitespace)) {
        return Err(DaemonError::Invalid(
            "the model must not contain spaces".to_string(),
        ));
    }
    let model = match model {
        Some(model) => model.to_string(),
        None if target == current_name => current_config.model_name.clone(),
        None => match configured_model_for_provider(config, target) {
            Some(model) => model,
            None => {
                let inventory =
                    ProviderInventoryService::new(services.session_manager.storage().clone());
                inventory
                    .find_entry_for_provider(target)
                    .await
                    .is_some_and(|entry| {
                        entry
                            .models
                            .iter()
                            .any(|model| model.id == current_config.model_name)
                    })
                    .then(|| current_config.model_name.clone())
                    .ok_or_else(|| {
                        DaemonError::Invalid(format!(
                            "specify a model to switch to the provider '{target}'"
                        ))
                    })?
            }
        },
    };

    let model_config = model_config_from_user_config(target, &model)
        .map_err(|error| DaemonError::Invalid(format!("invalid model configuration: {error}")))?
        .with_temperature(current_config.temperature)
        .with_toolshim(current_config.toolshim)
        .with_toolshim_model(current_config.toolshim_model.clone());
    let configured_effort = config.get_goose_thinking_effort();
    if target == current_name
        && model_config.model_name == current_config.model_name
        && model_config.thinking_effort().or(configured_effort)
            == current_config.thinking_effort().or(configured_effort)
    {
        return Ok(None);
    }

    session.provider_name = Some(target.to_string());
    let new_provider = services
        .providers
        .provider_for(&session)
        .await
        .map_err(|error| {
            DaemonError::Invalid(format!(
                "cannot switch to the provider '{target}': {error:#}"
            ))
        })?;
    if new_provider.manages_own_context() {
        return Err(manages_own_context(target));
    }
    Ok(Some((target.to_string(), model_config)))
}

fn manages_own_context(provider: &str) -> DaemonError {
    DaemonError::Invalid(format!(
        "switching the model or provider is not supported for '{provider}' because it manages its own conversation context"
    ))
}

async fn answer_elicitation(
    services: &Arc<StateMachineServices>,
    session_id: String,
    request_id: String,
    action: ElicitationAction,
    data: serde_json::Value,
) -> Result<(), DaemonError> {
    let inactive = format!("the request '{request_id}' is not active");
    // Also refuses the request of another session, which `reply` reports as a general error.
    if pending_elicitation(&services.session_manager, &session_id, &request_id)
        .await
        .is_none()
    {
        return Err(DaemonError::Conflict(inactive));
    }
    let response = Message::user()
        .with_content(MessageContent::action_required_elicitation_response(
            request_id, data, action,
        ))
        .with_visibility(false, true);
    let session_config = SessionConfig {
        id: session_id,
        schedule_id: None,
        max_turns: None,
    };
    // An answer goes to the waiting tool call without starting a turn, so its stream is empty.
    match services.reply(response, session_config, None).await {
        Ok(_) => Ok(()),
        Err(error) if error.is::<InactiveElicitation>() => Err(DaemonError::Conflict(inactive)),
        Err(error) => Err(DaemonError::Internal(error)),
    }
}

/// Marks a run as the hub's own from before it is registered until after it is removed.
struct OwnRun {
    own_runs: Arc<Mutex<HashSet<String>>>,
    run_id: String,
}

impl OwnRun {
    fn new(own_runs: &Arc<Mutex<HashSet<String>>>, run_id: &str) -> Self {
        own_runs
            .lock()
            .expect("own runs poisoned")
            .insert(run_id.to_string());
        Self {
            own_runs: Arc::clone(own_runs),
            run_id: run_id.to_string(),
        }
    }
}

impl Drop for OwnRun {
    fn drop(&mut self) {
        self.own_runs
            .lock()
            .expect("own runs poisoned")
            .remove(&self.run_id);
    }
}

struct Run {
    run_id: String,
    session_id: String,
    connection: u64,
    cancel: CancellationToken,
    services: Arc<StateMachineServices>,
    buffer: Arc<EventBuffer>,
    _own: OwnRun,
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
                        "the session has an active Live conversation or its settings are changing"
                            .to_string()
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
        let mut saw_error = false;
        while let Some(event) = events.next().await {
            let event = match event? {
                AgentEvent::Message(message) => {
                    saw_error |= message.error_kind().is_some();
                    let requests = self.requests(&message);
                    self.buffer.append_message(message, requests);
                    continue;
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
        if !saw_error {
            return Ok(None);
        }
        // It may have been a subagent's, or the agent recovered from it.
        let session = self
            .services
            .session_manager
            .get_session(&self.session_id, true)
            .await?;
        Ok(session.conversation.as_ref().and_then(final_error))
    }

    fn requests(&self, message: &Message) -> Vec<Request> {
        message
            .content
            .iter()
            .filter_map(|content| {
                let MessageContent::ActionRequired(action) = content else {
                    return None;
                };
                let (id, kind) = match &action.data {
                    ActionRequiredData::Elicitation { id, .. } => (id, RequestKind::Form),
                    ActionRequiredData::ToolConfirmation { id, .. } => {
                        let manager = self.services.session_manager.action_required();
                        match manager.is_forwarded(id) {
                            true => (id, RequestKind::SubagentApproval),
                            false => (id, RequestKind::Approval),
                        }
                    }
                    _ => return None,
                };
                Some(Request {
                    id: id.clone(),
                    kind,
                })
            })
            .collect()
    }
}

/// The error the conversation ends with. Hidden notes, for instance about subagents that were
/// stopped with the run, may follow it.
fn final_error(conversation: &Conversation) -> Option<String> {
    conversation
        .messages()
        .iter()
        .rev()
        .find(|message| message.is_user_visible())
        .and_then(error_text)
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
    use crate::action_required_manager::ElicitationOutcome;
    use crate::agents::GoosePlatform;
    use crate::config::GooseMode;
    use crate::conversation::message::MessageErrorKind;
    use crate::permission::Permission;
    use crate::providers::base::{MessageStream, Provider};
    use oi_kit_providers::conversation::token_usage::{ProviderUsage, Usage};
    use oi_kit_providers::errors::ProviderError;
    use tokio::sync::Semaphore;

    /// Answers "partial answer", waiting for a permit in the middle.
    struct GatedProvider {
        name: &'static str,
        gate: Arc<Semaphore>,
    }

    #[async_trait::async_trait]
    impl Provider for GatedProvider {
        fn get_name(&self) -> &str {
            self.name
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
                        name: "gated",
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

        async fn services(&self) -> Arc<StateMachineServices> {
            self.hub.server.services().await.unwrap()
        }

        async fn settings(&self) -> SessionSettings {
            self.hub.settings(&self.session_id).await.unwrap()
        }

        async fn update(&self, update: UpdateSettings) -> Result<SessionSettings, DaemonError> {
            self.hub.update_settings(&self.session_id, update).await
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
    async fn a_client_elsewhere_can_use_the_home_directory_and_find_saved_sessions() {
        let fixture = Fixture::new().await;
        let request = CreateSession {
            working_dir: "~".into(),
            name: Some("remote".to_string()),
        };
        let created = fixture.hub.create_session(request).await.unwrap();
        assert_eq!(created.working_dir, dirs::home_dir().unwrap());

        let stored = fixture.hub.stored_sessions().await.unwrap();
        let found = stored.iter().find(|session| session.id == created.id);
        assert_eq!(found.unwrap().name, "remote");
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

    #[tokio::test]
    async fn settings_are_changed_and_read_back() {
        let fixture = Fixture::new().await;
        let before = fixture.settings().await;
        assert_eq!(
            (before.provider.as_str(), before.model.as_str()),
            ("gated", "model")
        );
        assert_eq!(before.mode, GooseMode::Auto);
        assert_eq!((before.context_used, before.context_limit), (0, 100_000));

        let services = fixture.services().await;
        // Switching needs a registered provider name.
        services
            .session_manager
            .update(&fixture.session_id)
            .provider_name("openai")
            .apply()
            .await
            .unwrap();
        services
            .providers
            .set_provider(
                &fixture.session_id,
                Arc::new(GatedProvider {
                    name: "openai",
                    gate: Arc::clone(&fixture.gate),
                }),
            )
            .await;
        let update = UpdateSettings {
            mode: Some(GooseMode::Approve),
            provider: None,
            model: Some("gpt-4o".to_string()),
            name: Some("renamed".to_string()),
        };
        let updated = fixture.update(update).await.unwrap();
        assert_eq!(updated.mode, GooseMode::Approve);

        let after = fixture.settings().await;
        assert_eq!(
            (after.provider.as_str(), after.model.as_str()),
            ("openai", "gpt-4o")
        );
        assert_eq!(after.mode, GooseMode::Approve);
        let session = fixture.hub.session(&fixture.session_id).await.unwrap();
        assert_eq!(session.name, "renamed");
    }

    #[tokio::test]
    async fn an_invalid_update_changes_nothing() {
        let fixture = Fixture::new().await;
        for (provider, name) in [
            (Some("no-such-provider"), None),
            (Some(" "), None),
            (
                Some(crate::providers::claude_acp::CLAUDE_ACP_PROVIDER_NAME),
                None,
            ),
            (None, Some(" ")),
        ] {
            let update = UpdateSettings {
                mode: Some(GooseMode::Approve),
                provider: provider.map(str::to_string),
                model: None,
                name: name.map(str::to_string),
            };
            assert!(matches!(
                fixture.update(update).await,
                Err(DaemonError::Invalid(_))
            ));
        }
        assert_eq!(fixture.settings().await.mode, GooseMode::Auto);
    }

    #[tokio::test]
    async fn settings_and_runs_exclude_each_other() {
        let fixture = Fixture::new().await;
        let approve = UpdateSettings {
            mode: Some(GooseMode::Approve),
            ..Default::default()
        };

        let change = SettingsChange::begin(fixture.services().await, &fixture.session_id).unwrap();
        assert!(matches!(
            fixture.start().await,
            Err(DaemonError::Conflict(_))
        ));
        drop(change);

        let run_id = fixture.start().await.unwrap();
        let Err(DaemonError::Conflict(message)) = fixture.update(approve).await else {
            panic!("an update during a run must be refused");
        };
        assert!(message.contains(&run_id));
        assert_eq!(fixture.settings().await.mode, GooseMode::Auto);
    }

    #[tokio::test]
    async fn a_steer_is_emitted_with_the_id_of_the_client() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        let run_id = fixture.start().await.unwrap();
        until(&mut events, is_partial).await;
        let steer = |message_id: &str| Command::Steer {
            run_id: run_id.clone(),
            message_id: message_id.to_string(),
            text: "look again".to_string(),
        };

        assert!(matches!(
            fixture.send(steer(" ")).await,
            Err(DaemonError::Invalid(_))
        ));
        fixture.send(steer("mine")).await.unwrap();
        // The first is still waiting to be read; the second, the prompt, is already saved.
        for used in ["mine", run_id.as_str()] {
            assert!(matches!(
                fixture.send(steer(used)).await,
                Err(DaemonError::Conflict(_))
            ));
        }

        fixture.gate.add_permits(2);
        let events = until(&mut events, is_finished).await;
        let steered: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Event::Message { message } if message.as_concat_text() == "look again" => {
                    message.id.as_deref()
                }
                _ => None,
            })
            .collect();
        assert_eq!(steered, ["mine"]);
    }

    #[tokio::test]
    async fn an_elicitation_is_answered_once() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        fixture.start().await.unwrap();
        until(&mut events, is_partial).await;
        let data = serde_json::json!({ "name": "goose" });
        let answer = |request_id: &str| Command::Answer {
            request_id: request_id.to_string(),
            action: ElicitationAction::Accept,
            data: data.clone(),
        };
        assert!(matches!(
            fixture.send(answer("unknown")).await,
            Err(DaemonError::Conflict(_))
        ));

        let manager = fixture.services().await.session_manager.action_required();
        let mut requests = manager
            .register_action_required_stream(fixture.session_id.clone(), "call".to_string())
            .await;
        let request = manager.request_and_wait(
            fixture.session_id.clone(),
            "call".to_string(),
            "Your name?".to_string(),
            serde_json::json!({ "type": "object" }),
            Duration::from_secs(20),
        );
        let respond = async {
            let message = requests.recv().await.unwrap();
            let MessageContent::ActionRequired(action) = &message.content[0] else {
                panic!("expected a request, got {message:?}");
            };
            let ActionRequiredData::Elicitation { id, .. } = &action.data else {
                panic!("expected an elicitation, got {message:?}");
            };
            fixture.send(answer(id)).await.unwrap();
            id.clone()
        };
        let (outcome, request_id) = tokio::join!(request, respond);
        assert_eq!(outcome.unwrap(), ElicitationOutcome::Accept(data.clone()));
        assert!(matches!(
            fixture.send(answer(&request_id)).await,
            Err(DaemonError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn a_reset_repeats_a_subagent_request_only_while_the_subagent_waits() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        fixture.start().await.unwrap();
        until(&mut events, is_partial).await;

        let manager = fixture.services().await.session_manager.action_required();
        let id = manager.forward(&fixture.session_id, "subagent", "call");
        let buffer = fixture.hub.existing_buffer(&fixture.session_id).unwrap();
        buffer.append_message(
            Message::assistant()
                .with_id("request")
                .with_action_required(&id, "shell".to_string(), Default::default(), None),
            vec![Request {
                id: id.clone(),
                kind: RequestKind::SubagentApproval,
            }],
        );
        buffer.append(Event::HistoryReplaced {
            conversation: Conversation::default(),
        });

        let mut waiting = fixture.subscribe(None).await;
        assert_eq!(next(&mut waiting).await.event.name(), "reset");
        assert!(matches!(
            next(&mut waiting).await.event,
            Event::Message { message } if message.id.as_deref() == Some("request")
        ));

        manager.forget_forwarded_from("subagent");
        let mut ended = fixture.subscribe(None).await;
        assert_eq!(next(&mut ended).await.event.name(), "reset");
        assert!(buffer.unanswered().is_empty());
    }

    #[tokio::test]
    async fn runs_of_other_clients_reset_the_subscribers() {
        let fixture = Fixture::new().await;
        let mut events = fixture.subscribe(None).await;
        assert_eq!(next(&mut events).await.event.name(), "reset");
        let services = fixture.services().await;
        let runs = &services.runtime.runs;

        assert!(runs
            .start_prompt_run(
                &fixture.session_id,
                "run_acp".to_string(),
                CancellationToken::new()
            )
            .is_ok());
        assert_eq!(next(&mut events).await.event.name(), "reset");
        assert!(runs.remove_agent_run(&fixture.session_id, "run_acp"));
        assert_eq!(next(&mut events).await.event.name(), "reset");

        // Neither a settings change nor the hub's own run does.
        let update = UpdateSettings {
            mode: Some(GooseMode::Approve),
            ..Default::default()
        };
        fixture.update(update).await.unwrap();
        fixture.gate.add_permits(1);
        fixture.start().await.unwrap();
        let run = until(&mut events, is_finished).await;
        assert!(matches!(run[0], Event::RunStarted { .. }));
        assert!(!run.iter().any(|event| matches!(event, Event::Reset { .. })));
    }

    #[test]
    fn a_hidden_note_does_not_cover_the_final_error() {
        let error = Message::assistant().with_error(MessageErrorKind::Other, "no network");
        let note = Message::user()
            .with_text("Subagent 1 was cancelled before it finished.")
            .with_visibility(false, true);
        let answer = Message::assistant().with_text("done");

        let failed = Conversation::new_unvalidated([error.clone(), note.clone()]);
        assert_eq!(final_error(&failed).as_deref(), Some("no network"));
        let recovered = Conversation::new_unvalidated([error, answer, note]);
        assert_eq!(final_error(&recovered), None);
    }
}
