//! The TUI as a client of the daemon: runs belong to the daemon, also those that another
//! client started, and this process only shows and controls them.

mod approvals;
mod shown;

use anyhow::{anyhow, Result};
use console::style;
use crossterm::event::{Event as TerminalEvent, KeyCode, KeyEventKind, KeyModifiers};
use futures::future::OptionFuture;
use futures::FutureExt;
use goose::config::GooseMode;
use goose::conversation::message::{
    Message, MessageContent, SystemNotificationType, ToolConfirmationRequest,
};
use goose::conversation::Conversation;
use goose::daemon::protocol::{
    Command, CommandAccepted, CreateSession, Event, RunOutcome, SessionInfo, SessionSettings,
    UpdateSettings,
};
use goose::permission::Permission;
use goose::session::SessionManager;
use rmcp::model::{ElicitationAction, Role};
use serde_json::Value;
use std::io;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use strum::VariantNames;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use self::approvals::{Approvals, Request};
use self::shown::Shown;
use super::app::{
    help_lines, next_mode, skill_lines, slash_commands, welcome_lines, App, PermissionInput,
    Status, Turn, NOT_WHILE_WORKING, TICK, TYPE_AHEAD_PAUSE,
};
use super::composer::{Command as SlashCommand, ComposerAction};
use super::dialog::{Dialog, DialogOutcome};
use super::text::{dim, Line};
use super::transcript::user_lines;
use crate::commands::daemon::client::{is_conflict, DaemonClient, EventSource, Received};
use crate::commands::daemon::quote;
use crate::session::elicitation::{collect_elicitation_input, ElicitationInput};
use crate::session::input::{handle_slash_command, InputResult, ModelCommandOptions};
use crate::session::output::{self, Theme};
use crate::session::program_status::{self, BlockedKind, ProgramStatus};

/// Events handled between two redraws, so a long replay does not redraw for each.
const EVENT_BATCH: usize = 256;
/// How long after a reset the outcome of a run that is no longer active can still follow.
const OUTCOME_TIMEOUT: Duration = Duration::from_secs(2);
const DETACH_TIMEOUT: Duration = Duration::from_secs(3);
/// The session can be busy without a run that this client sees, for instance with Live.
const START_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_START_REFUSALS: usize = 6;

/// Commands this client carries out. The daemon's agent handles all others.
const LOCAL_COMMANDS: [&str; 16] = [
    "help",
    "?",
    "exit",
    "quit",
    "t",
    "r",
    "skills",
    "edit",
    "mode",
    "model",
    "rename",
    "new",
    "extension",
    "builtin",
    "prompt",
    "prompts",
];
/// Those that do not have to wait for the active run.
const IMMEDIATE_COMMANDS: [&str; 7] = ["help", "?", "exit", "quit", "t", "r", "skills"];
const UNAVAILABLE_COMMANDS: [&str; 4] = ["extension", "builtin", "prompt", "prompts"];

pub async fn run_remote(client: DaemonClient, session: SessionInfo) -> Result<()> {
    let settings = client.settings(&session.id).await?;
    let version_notice = client.version_notice();
    let connected = client
        .remote_name()
        .map(|name| format!("Connected to goose on {name}"));
    let events = EventSource::connect(client, session.id.clone(), String::new()).await?;

    let mut remote = Remote::new(session, settings, events)?;
    for notice in connected.into_iter().chain(version_notice) {
        remote.app.show_notice(&notice);
    }
    program_status::enable(true);
    let result = remote.run().await;
    remote.withdraw_form().await;
    if result.is_ok() {
        remote.flush().await;
    } else {
        remote.app.finish_transcript();
    }

    let session_id = remote.session_id.clone();
    let running = remote.run.is_some() || remote.awaited_run.is_some();
    let unsent: Vec<String> = remote.app.queue.unsent().map(str::to_string).collect();
    // Restores the terminal.
    drop(remote);

    if result.is_ok() {
        program_status::report(ProgramStatus::Clear, None);
        println!(
            "\n  {} {}",
            style("●").red(),
            style(format!("Detached · {session_id}")).dim()
        );
        if running {
            println!("  goose continues to work in the background.");
        }
        println!("  Return with: {}", return_command(&session_id));
    } else {
        program_status::report(ProgramStatus::Error, None);
    }
    for text in unsent {
        println!("  Not sent: {}", text.lines().next().unwrap_or_default());
    }
    program_status::disable();
    result
}

struct Run {
    id: String,
    /// When this client learned of the run.
    noticed: Instant,
    /// Creation times of its first and latest message in Unix seconds.
    messages: Option<(i64, i64)>,
    tool_cancelled: bool,
    /// The error its latest message told the user.
    shown_error: Option<String>,
}

impl Run {
    fn new(id: String) -> Self {
        Self {
            id,
            noticed: Instant::now(),
            messages: None,
            tool_cancelled: false,
            shown_error: None,
        }
    }

    /// A run that is replayed took longer than its replay.
    fn duration(&self) -> Duration {
        let recorded = self.messages.map_or(0, |(first, latest)| latest - first);
        self.noticed
            .elapsed()
            .max(Duration::from_secs(recorded.max(0) as u64))
    }
}

enum Prompt {
    Permission {
        request: ToolConfirmationRequest,
        dialog: Dialog,
        typing: bool,
        last_input: Instant,
    },
    Mode(Dialog),
}

impl Prompt {
    fn dialog(&self) -> &Dialog {
        match self {
            Prompt::Permission { dialog, .. } | Prompt::Mode(dialog) => dialog,
        }
    }
}

/// A form being filled in while the screen is suspended.
struct Form {
    request: Request,
    cancel: CancellationToken,
    input: JoinHandle<io::Result<ElicitationInput>>,
    /// Raw mode delivers Ctrl+C as a key, but it is off between the questions.
    _signal_handler: AbortOnDropHandle<()>,
}

struct NewSession {
    info: SessionInfo,
    settings: SessionSettings,
    events: EventSource,
}

/// What became of a request that was sent to the daemon.
enum Reply {
    Started(Result<CommandAccepted>),
    Steered(Result<CommandAccepted>),
    Cancelled(Result<CommandAccepted>),
    Answered(Request, Result<CommandAccepted>),
    /// The new settings and what to tell the user about them.
    Updated(Result<(SessionSettings, Option<String>)>),
    Refreshed(String, Result<SessionSettings>),
    Created(Result<Box<NewSession>>),
}

enum Wake {
    Terminal(TerminalEvent),
    Daemon(Received),
    Reply(Reply),
    Form(io::Result<ElicitationInput>),
    Tick,
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Idle,
    Working,
}

struct Remote {
    app: App,
    session_id: String,
    working_dir: PathBuf,
    events: EventSource,
    connected: bool,
    /// The connection was re-established since the last reset.
    reconnected: bool,
    /// The session's history is on the screen.
    attached: bool,
    replies: JoinSet<Reply>,
    run: Option<Run>,
    /// A run the daemon accepted from this client, but whose start it has not reported yet.
    awaited_run: Option<String>,
    /// Set by a reset without the run that was expected to be active.
    outcome_deadline: Option<Instant>,
    /// A request is under way that must be the only one that starts a run or changes settings.
    busy: bool,
    /// One at a time, which keeps the messages in order.
    steering: bool,
    start_refusals: usize,
    retry_start_at: Option<Instant>,
    shown: Shown,
    approvals: Approvals,
    prompt: Option<Prompt>,
    form: Option<Form>,
    form_was_shown: bool,
    /// What the terminal and the status hook were told last.
    announced: Option<Phase>,
}

impl Remote {
    fn new(session: SessionInfo, settings: SessionSettings, events: EventSource) -> Result<Self> {
        let mut app = App::new(
            settings.into(),
            session.working_dir.clone(),
            available_commands(),
        )?;
        let welcome = welcome_lines(&app.status, &session.working_dir, app.screen.width());
        app.screen.commit(welcome);
        Ok(Self {
            app,
            session_id: session.id,
            working_dir: session.working_dir,
            events,
            connected: true,
            reconnected: false,
            attached: false,
            replies: JoinSet::new(),
            run: None,
            awaited_run: None,
            outcome_deadline: None,
            busy: false,
            steering: false,
            start_refusals: 0,
            retry_start_at: None,
            shown: Shown::default(),
            approvals: Approvals::default(),
            prompt: None,
            form: None,
            form_was_shown: false,
            announced: None,
        })
    }

    /// Returns when the user leaves.
    async fn run(&mut self) -> Result<()> {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            if self.deliver().await?.is_break() {
                return Ok(());
            }
            self.close_answered();
            if self.form.is_none() {
                self.app.draw(self.prompt.as_ref().map(Prompt::dialog))?;
            }

            let ticking = self.needs_tick();
            let wake = tokio::select! {
                event = self.app.next_event(), if self.form.is_none() => Wake::Terminal(event?),
                received = self.events.next() => Wake::Daemon(received?),
                Some(reply) = self.replies.join_next() => Wake::Reply(reply?),
                Some(input) = OptionFuture::from(self.form.as_mut().map(|form| &mut form.input)) => {
                    Wake::Form(input?)
                }
                _ = tick.tick(), if ticking => Wake::Tick,
            };
            match wake {
                Wake::Terminal(event) => {
                    if self.handle_terminal(event).await?.is_break() {
                        return Ok(());
                    }
                }
                Wake::Daemon(received) => {
                    self.handle_received(received)?;
                    for _ in 0..EVENT_BATCH {
                        let Some(received) = self.events.next().now_or_never() else {
                            break;
                        };
                        self.handle_received(received?)?;
                    }
                }
                Wake::Reply(reply) => self.handle_reply(reply),
                Wake::Form(input) => self.finish_form(input)?,
                Wake::Tick => self.handle_tick()?,
            }
        }
    }

    fn needs_tick(&self) -> bool {
        self.run.is_some()
            || self.prompt.is_some()
            || self.outcome_deadline.is_some()
            || self.retry_start_at.is_some()
            || self.announced != Some(Phase::Idle)
            || self.app.needs_tick()
    }

    fn handle_tick(&mut self) -> Result<()> {
        self.app.expire_notice();
        self.announce();
        if self
            .outcome_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            self.give_up_on_run();
        }
        if let Some(Prompt::Permission {
            typing, last_input, ..
        }) = &mut self.prompt
        {
            if self.app.composer.text().is_empty() && last_input.elapsed() >= TYPE_AHEAD_PAUSE {
                *typing = false;
            }
        }
        self.ask_next()
    }

    fn announce(&mut self) {
        let phase = if self.run.is_some() {
            Phase::Working
        } else {
            Phase::Idle
        };
        if self.announced == Some(phase) {
            return;
        }
        self.announced = Some(phase);
        match phase {
            Phase::Working => {
                program_status::report(ProgramStatus::Working, None);
                output::run_status_hook("thinking");
            }
            Phase::Idle => {
                output::run_status_hook("waiting");
                program_status::report_idle();
            }
        }
    }

    fn is_stopping(&self) -> bool {
        self.app.turn.as_ref().is_some_and(|turn| turn.stopping)
    }

    fn set_stopping(&mut self, stopping: bool) {
        if let Some(turn) = &mut self.app.turn {
            turn.stopping = stopping;
        }
    }

    // Requests to the daemon

    fn client(&self) -> DaemonClient {
        self.events.client().clone()
    }

    fn send(
        &mut self,
        command: Command,
        reply: impl FnOnce(Result<CommandAccepted>) -> Reply + Send + 'static,
    ) {
        let client = self.client();
        let session_id = self.session_id.clone();
        self.replies
            .spawn(async move { reply(client.command(&session_id, &command).await) });
    }

    /// Hands queued messages to the active run, or starts runs with them when there is none.
    async fn deliver(&mut self) -> Result<ControlFlow<()>> {
        if self.run.is_some() {
            self.steer_next();
            return Ok(ControlFlow::Continue(()));
        }
        while self.can_start() {
            let Some(text) = self.app.queue.pop_front() else {
                break;
            };
            let command = local_command(&text).map(|(name, arguments)| {
                let lines = user_lines(&text, self.app.screen.width());
                self.app.screen.commit(lines);
                (name, arguments)
            });
            let flow = match command {
                Some((name, arguments)) => self.run_command(name, arguments).await?,
                None => {
                    self.start(text);
                    ControlFlow::Continue(())
                }
            };
            if flow.is_break() {
                return Ok(flow);
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn can_start(&self) -> bool {
        self.connected
            && self.run.is_none()
            && self.awaited_run.is_none()
            && self.outcome_deadline.is_none()
            && !self.busy
            && self.prompt.is_none()
            && self
                .retry_start_at
                .is_none_or(|retry_at| Instant::now() >= retry_at)
    }

    fn steer_next(&mut self) {
        let Some(run) = &self.run else {
            return;
        };
        if !self.connected
            || self.busy
            || self.steering
            || self.is_stopping()
            || self.outcome_deadline.is_some()
        {
            return;
        }
        let run_id = run.id.clone();
        let Some(message) = self.app.queue.next_steer() else {
            return;
        };
        let text = message.as_concat_text();
        let Some(message_id) = message.id else {
            return;
        };
        self.steering = true;
        self.send(
            Command::Steer {
                run_id,
                message_id,
                text,
            },
            Reply::Steered,
        );
    }

    /// The prompt is shown once the daemon reports the run, like those of other clients.
    fn start(&mut self, prompt: String) {
        self.busy = true;
        self.retry_start_at = None;
        self.app.queue.start(prompt.clone());
        self.send(Command::Start { prompt }, Reply::Started);
    }

    fn interrupt(&mut self) {
        let Some(run) = &self.run else {
            return;
        };
        if self.is_stopping() {
            return;
        }
        let run_id = run.id.clone();
        self.set_stopping(true);
        self.send(Command::Cancel { run_id }, Reply::Cancelled);
    }

    fn answer_permission(&mut self, request: ToolConfirmationRequest, permission: Permission) {
        self.approvals.answered(&request.id);
        self.app.agents.answered(&request.id);
        program_status::report(ProgramStatus::Working, None);

        let mut cancel = None;
        if permission == Permission::Cancel {
            if let Some(run) = &mut self.run {
                run.tool_cancelled = true;
                cancel = Some(Command::Cancel {
                    run_id: run.id.clone(),
                });
            }
            self.set_stopping(true);
        }
        let confirm = Command::Confirm {
            request_id: request.id.clone(),
            permission,
        };
        let client = self.client();
        let session_id = self.session_id.clone();
        self.replies.spawn(async move {
            let mut result = client.command(&session_id, &confirm).await;
            if let Some(cancel) = cancel {
                let cancelled = client.command(&session_id, &cancel).await;
                result = result.and(cancelled);
            }
            Reply::Answered(Request::Permission(request), result)
        });
    }

    fn update_settings(
        &mut self,
        update: UpdateSettings,
        describe: impl FnOnce(&SessionSettings) -> Option<String> + Send + 'static,
    ) {
        self.busy = true;
        let client = self.client();
        let session_id = self.session_id.clone();
        self.replies.spawn(async move {
            let settings = client.update_settings(&session_id, &update).await;
            Reply::Updated(settings.map(|settings| {
                let notice = describe(&settings);
                (settings, notice)
            }))
        });
    }

    fn refresh_status(&mut self) {
        let client = self.client();
        let session_id = self.session_id.clone();
        self.replies.spawn(async move {
            let settings = client.settings(&session_id).await;
            Reply::Refreshed(session_id, settings)
        });
    }

    fn create_session(&mut self) {
        self.busy = true;
        let client = self.client();
        let request = CreateSession {
            working_dir: self.working_dir.clone(),
            name: None,
        };
        let provider = self.app.status.provider.clone();
        let model = self.app.status.model.clone();
        let mode = self.app.status.mode;
        self.replies.spawn(async move {
            let create = async {
                let info = client.create_session(&request).await?;
                let mut settings = client.settings(&info.id).await?;
                let same_model = settings.provider == provider && settings.model == model;
                if !same_model || settings.mode != mode {
                    let update = UpdateSettings {
                        mode: Some(mode),
                        provider: (!same_model).then_some(provider),
                        model: (!same_model).then_some(model),
                        name: None,
                    };
                    settings = client.update_settings(&info.id, &update).await?;
                }
                let events = EventSource::connect(client, info.id.clone(), String::new()).await?;
                anyhow::Ok(Box::new(NewSession {
                    info,
                    settings,
                    events,
                }))
            };
            Reply::Created(create.await)
        });
    }

    fn handle_reply(&mut self, reply: Reply) {
        match reply {
            Reply::Started(result) => {
                self.busy = false;
                self.finish_start(result);
            }
            Reply::Steered(result) => {
                self.steering = false;
                match result {
                    // After a conflict the run just ended. The message is sent again once the
                    // daemon reports that.
                    Err(error) if !is_conflict(&error) => {
                        self.app.show_error(&format!("{error:#}"));
                    }
                    _ => {}
                }
            }
            Reply::Cancelled(Err(error)) if !is_conflict(&error) => {
                self.set_stopping(false);
                self.app.show_error(&format!("{error:#}"));
            }
            Reply::Cancelled(_) => {}
            Reply::Answered(_, Ok(_)) => {}
            Reply::Answered(_, Err(error)) if is_conflict(&error) => {
                self.app.show_notice("This request was already answered");
            }
            Reply::Answered(request, Err(error)) => {
                self.app.show_error(&format!("{error:#}"));
                self.set_stopping(false);
                if let Some(run) = &mut self.run {
                    run.tool_cancelled = false;
                    self.approvals.reopen(request);
                }
            }
            Reply::Updated(result) => {
                self.busy = false;
                match result {
                    Ok((settings, notice)) => {
                        self.app.status = settings.into();
                        if let Some(notice) = notice {
                            self.app.show_notice(&notice);
                        }
                    }
                    Err(error) => self.app.show_error(&format!("{error:#}")),
                }
            }
            Reply::Refreshed(session_id, result) => match result {
                Ok(settings) if session_id == self.session_id => {
                    self.app.status = settings.into();
                }
                Err(error) if self.connected => self.app.show_error(&format!("{error:#}")),
                _ => {}
            },
            Reply::Created(result) => {
                self.busy = false;
                match result {
                    Ok(session) => self.follow(*session),
                    Err(error) => self.app.show_error(&format!("{error:#}")),
                }
            }
        }
    }

    fn finish_start(&mut self, result: Result<CommandAccepted>) {
        match result {
            Ok(CommandAccepted { run_id }) => {
                self.start_refusals = 0;
                if self.shown.contains(&run_id) {
                    self.app.queue.started();
                } else {
                    self.awaited_run = Some(run_id);
                }
            }
            // Another client was faster; its run gets the message.
            Err(error) if is_conflict(&error) => {
                self.app.queue.start_refused();
                if self.run.is_some() {
                    return;
                }
                self.start_refusals += 1;
                if self.start_refusals < MAX_START_REFUSALS {
                    self.retry_start_at = Some(Instant::now() + START_RETRY_DELAY);
                } else {
                    self.start_refusals = 0;
                    self.app.show_error(&format!("{error:#}"));
                    self.app.restore_queue();
                }
            }
            Err(error) => {
                self.app.queue.start_refused();
                self.app.show_error(&format!("{error:#}"));
                self.app.restore_queue();
            }
        }
    }

    fn follow(&mut self, session: NewSession) {
        let NewSession {
            info,
            settings,
            events,
        } = session;
        self.end_run();
        self.session_id = info.id;
        self.working_dir = info.working_dir;
        self.events = events;
        self.connected = true;
        self.reconnected = false;
        self.attached = false;
        self.shown = Shown::default();
        self.app.activity = None;
        self.app.status = settings.into();
        let notice = format!("Started a new session · {}", self.session_id);
        self.app.show_notice(&notice);
    }

    // What the daemon reports

    fn handle_received(&mut self, received: Received) -> Result<()> {
        match received {
            Received::Event(event) => self.handle_event(*event),
            Received::Disconnected => {
                self.connected = false;
                self.outcome_deadline = None;
                self.app.activity = Some("reconnecting…");
            }
            Received::Reconnected => {
                self.connected = true;
                self.reconnected = true;
                self.app.activity = None;
                self.refresh_status();
            }
            Received::DaemonGone => {
                return Err(anyhow!(
                    "The goose daemon has stopped. Start it with `goose daemon start`, then return with: {}",
                    return_command(&self.session_id)
                ))
            }
        }
        Ok(())
    }

    fn handle_event(&mut self, event: Event) {
        match event {
            Event::RunStarted { run_id, prompt } => self.handle_run_started(run_id, prompt),
            Event::Message { message } => self.handle_message(message),
            Event::HistoryReplaced { conversation } => {
                self.approvals.main_agent_continued();
                // The user has seen what was replaced, so nothing in it is news.
                self.shown.rewind();
                for message in conversation {
                    self.shown.unseen(message);
                }
            }
            Event::Usage { output_tokens, .. } => {
                self.app.end_response(output_tokens.unwrap_or(0));
            }
            Event::RunFinished { run_id, outcome } => self.handle_run_finished(&run_id, outcome),
            Event::Reset {
                conversation,
                active_run_id,
            } => self.handle_reset(conversation, active_run_id),
        }
    }

    fn handle_run_started(&mut self, run_id: String, prompt: String) {
        self.attached = true;
        let message = Message::user().with_id(&run_id).with_text(prompt);
        // A reset repeats this when the prompt was not saved yet.
        if self.run.as_ref().is_some_and(|run| run.id == run_id) {
            self.approvals.main_agent_continued();
            self.show(message);
            return;
        }
        self.end_run();
        self.show(message);
        self.begin_run(run_id);
    }

    fn begin_run(&mut self, run_id: String) {
        if self.awaited_run.as_ref() == Some(&run_id) {
            self.awaited_run = None;
            self.app.queue.started();
        }
        self.start_refusals = 0;
        self.retry_start_at = None;
        self.form_was_shown = false;
        self.app.turn = Some(Turn::begin());
        self.run = Some(Run::new(run_id));
    }

    /// Also right without a run: then it only completes what is still in the live region.
    fn end_run(&mut self) -> Option<Run> {
        self.outcome_deadline = None;
        self.approvals.clear();
        self.app.agents.clear();
        self.app.queue.end_turn();
        self.app.finish_transcript();
        self.app.turn = None;
        if let Some(Prompt::Permission { .. }) = self.prompt {
            self.prompt = None;
        }
        self.run.take()
    }

    fn handle_run_finished(&mut self, run_id: &str, outcome: RunOutcome) {
        if self.awaited_run.as_deref() == Some(run_id) {
            self.awaited_run = None;
            self.app.queue.started();
        }
        if self.run.as_ref().is_none_or(|run| run.id != run_id) {
            return;
        }
        let Some(run) = self.end_run() else {
            return;
        };
        let status = match outcome {
            RunOutcome::Completed => {
                self.app.show_worked_for(run.duration());
                ProgramStatus::Done
            }
            RunOutcome::Cancelled => {
                self.app.show_notice(if run.tool_cancelled {
                    "Tool call cancelled · What should goose do instead?"
                } else {
                    "Interrupted · What should goose do instead?"
                });
                self.app.restore_queue();
                ProgramStatus::Idle
            }
            RunOutcome::Failed { error } => {
                if run.shown_error.as_ref() != Some(&error) {
                    self.app.show_error(&error);
                }
                self.app.restore_queue();
                ProgramStatus::Error
            }
        };
        self.announce_end(status);
        self.refresh_status();
    }

    /// Silent for runs that ended before this client could show them as active.
    fn announce_end(&mut self, status: ProgramStatus) {
        if self.announced == Some(Phase::Working) {
            output::emit_attention_bell();
            program_status::report(status, None);
            // The next run can begin before a tick.
            self.announced = None;
        }
    }

    fn give_up_on_run(&mut self) {
        self.outcome_deadline = None;
        if self.end_run().is_some() {
            self.app
                .show_notice("The run is over, but its outcome is no longer available");
            self.app.restore_queue();
            self.announce_end(ProgramStatus::Idle);
        }
        if self.awaited_run.take().is_some() {
            self.app.queue.start_refused();
            self.app
                .show_error("The daemon stopped before goose read your message");
            self.app.restore_queue();
        }
    }

    fn handle_message(&mut self, message: Message) {
        self.approvals.observe(&message);
        if self.app.agents.track(&message) {
            return;
        }
        self.count_time(message.created);
        self.show(message);
    }

    fn count_time(&mut self, created: i64) {
        let Some(run) = &mut self.run else {
            return;
        };
        if let Some((_, latest)) = &mut run.messages {
            *latest = created.max(*latest);
            return;
        }
        run.messages = Some((created, created));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is past 1970")
            .as_secs() as i64;
        let age = Duration::from_secs((now - created).max(0) as u64);
        if let (Some(turn), Some(started)) = (&mut self.app.turn, Instant::now().checked_sub(age)) {
            turn.started = turn.started.min(started);
        }
    }

    fn show(&mut self, message: Message) {
        if message.role == Role::User {
            if let Some(id) = &message.id {
                self.app.queue.delivered(id);
            }
        }
        if let Some(run) = &mut self.run {
            run.shown_error = error_text(&message);
        }
        if let Some(message) = self.shown.unseen(message) {
            self.app.push_message(&message);
        }
    }

    fn handle_reset(&mut self, conversation: Conversation, active_run: Option<String>) {
        if std::mem::take(&mut self.reconnected) && self.attached {
            self.app
                .screen
                .commit(vec![Line::default(), Line::new("· reconnected", dim())]);
        }
        self.attached = true;
        self.outcome_deadline = None;
        self.shown.rewind();
        self.approvals.rewind();
        self.app.agents.clear();
        // The usage of the active run is repeated.
        if let Some(turn) = &mut self.app.turn {
            turn.output_tokens = 0;
        }

        let known_run = self.run.as_ref().map(|run| run.id.clone());
        let continues = active_run.is_some() && active_run == known_run;
        if let Some(run_id) = active_run.clone().filter(|_| !continues) {
            self.end_run();
            self.begin_run(run_id);
        }
        for message in conversation {
            if active_run.is_some() {
                self.approvals.observe(&message);
                if message.id == active_run {
                    self.count_time(message.created);
                    if !continues {
                        // Earlier tool calls without a result were interrupted.
                        self.app.finish_transcript();
                    }
                }
            }
            self.show(message);
        }

        if let Some(run_id) = &self.awaited_run {
            if self.shown.contains(run_id) {
                self.awaited_run = None;
                self.app.queue.started();
            }
        }
        if active_run.is_none() {
            if self.run.is_some() || self.awaited_run.is_some() {
                self.outcome_deadline = Some(Instant::now() + OUTCOME_TIMEOUT);
            } else {
                self.app.finish_transcript();
            }
        }
        self.refresh_status();
    }

    // Questions to the user

    /// Another client can answer too.
    fn close_answered(&mut self) {
        if let Some(Prompt::Permission { request, .. }) = &self.prompt {
            if !self.approvals.is_open(&request.id) {
                self.prompt = None;
                program_status::report(ProgramStatus::Working, None);
            }
        }
        if let Some(form) = &self.form {
            if !self.approvals.is_open(form.request.id()) {
                form.cancel.cancel();
            }
        }
    }

    /// Called on a tick, so that a replay runs past the requests that were answered.
    fn ask_next(&mut self) -> Result<()> {
        if self.prompt.is_some()
            || self.form.is_some()
            || self.run.is_none()
            || self.outcome_deadline.is_some()
            || self.is_stopping()
        {
            return Ok(());
        }
        match self.approvals.first().cloned() {
            Some(Request::Permission(request)) => {
                let dialog = self.app.permission_dialog(&request);
                self.prompt = Some(Prompt::Permission {
                    request,
                    dialog,
                    typing: true,
                    last_input: Instant::now(),
                });
            }
            Some(Request::Question {
                id,
                message,
                schema,
            }) => self.open_form(id, message, schema)?,
            None => {}
        }
        Ok(())
    }

    fn open_form(&mut self, id: String, message: String, schema: Value) -> Result<()> {
        let agent = self.app.agents.asking(&id).map(str::to_string);
        if let Some(agent) = &agent {
            self.app
                .show_notice(&format!("{agent} asks for your input"));
        }
        program_status::report(
            ProgramStatus::Blocked(BlockedKind::Question),
            Some(&message),
        );
        self.app.suspend()?;

        let cancel = CancellationToken::new();
        let signal_handler = AbortOnDropHandle::new(tokio::spawn({
            let cancel = cancel.clone();
            async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    cancel.cancel();
                }
            }
        }));
        let request = Request::Question {
            id,
            message: message.clone(),
            schema: schema.clone(),
        };
        let require_fresh_input = std::mem::replace(&mut self.form_was_shown, true);
        let input = tokio::task::spawn_blocking({
            let cancel = cancel.clone();
            move || {
                collect_elicitation_input(
                    agent.as_deref().unwrap_or("An extension"),
                    &message,
                    &schema,
                    &cancel,
                    require_fresh_input,
                )
            }
        });
        self.form = Some(Form {
            request,
            cancel,
            input,
            _signal_handler: signal_handler,
        });
        Ok(())
    }

    fn finish_form(&mut self, input: io::Result<ElicitationInput>) -> Result<()> {
        let Some(form) = self.form.take() else {
            return Ok(());
        };
        self.app.resume()?;
        let request_id = form.request.id().to_string();
        if !self.approvals.is_open(&request_id) {
            self.app
                .show_notice("The information request is no longer active");
            return Ok(());
        }
        program_status::report(ProgramStatus::Working, None);

        let (action, data) = match input {
            Ok(input) => (input.action, serde_json::to_value(input.user_data)?),
            Err(error) => {
                self.app
                    .show_error(&format!("Failed to collect input: {error}"));
                (ElicitationAction::Cancel, serde_json::json!({}))
            }
        };
        self.approvals.answered(&request_id);
        self.app.agents.answered(&request_id);
        let request = form.request;
        self.send(
            Command::Answer {
                request_id,
                action,
                data,
            },
            move |result| Reply::Answered(request, result),
        );
        Ok(())
    }

    /// The form reads the terminal until it ends, also when nobody waits for it.
    async fn withdraw_form(&mut self) {
        if let Some(form) = self.form.take() {
            form.cancel.cancel();
            let _ = form.input.await;
        }
    }

    // What the user does

    async fn handle_terminal(&mut self, event: TerminalEvent) -> Result<ControlFlow<()>> {
        if is_ctrl_d(&event) && self.app.composer.text().is_empty() {
            return Ok(ControlFlow::Break(()));
        }
        match self.prompt.take() {
            Some(Prompt::Permission {
                request,
                mut dialog,
                mut typing,
                ..
            }) => {
                let input = self
                    .app
                    .handle_permission_event(&mut dialog, &mut typing, event);
                let submitted = match input {
                    PermissionInput::Answer(permission) => {
                        self.answer_permission(request, permission);
                        return Ok(ControlFlow::Continue(()));
                    }
                    PermissionInput::Submit(text) => Some(text),
                    PermissionInput::Pending => None,
                };
                self.prompt = Some(Prompt::Permission {
                    request,
                    dialog,
                    typing,
                    last_input: Instant::now(),
                });
                if let Some(text) = submitted {
                    return self.submit(text).await;
                }
            }
            Some(Prompt::Mode(mut dialog)) => match event {
                TerminalEvent::Key(key) => match dialog.handle_key(key) {
                    DialogOutcome::Pending => self.prompt = Some(Prompt::Mode(dialog)),
                    DialogOutcome::Selected(index) => self.set_mode(GooseMode::VARIANTS[index]),
                    DialogOutcome::Cancelled => {}
                },
                event => {
                    if let TerminalEvent::Resize(columns, rows) = event {
                        self.app.screen.resize(columns, rows);
                    }
                    self.prompt = Some(Prompt::Mode(dialog));
                }
            },
            None => match self.app.handle_event(event) {
                ComposerAction::Submit(text) => return self.submit(text).await,
                ComposerAction::Exit => return Ok(ControlFlow::Break(())),
                ComposerAction::Interrupt => self.interrupt(),
                ComposerAction::CycleMode | ComposerAction::OpenEditor if self.run.is_some() => {
                    self.app.flash(NOT_WHILE_WORKING);
                }
                ComposerAction::CycleMode if self.busy => {}
                ComposerAction::CycleMode => {
                    let update = UpdateSettings {
                        mode: Some(next_mode(self.app.status.mode)),
                        ..Default::default()
                    };
                    self.update_settings(update, |_| None);
                }
                ComposerAction::OpenEditor => {
                    let draft = self.app.composer.text();
                    if let Some(text) = self.edit(Some(&draft)).await? {
                        self.app.composer.set_text(&text);
                    }
                }
                ComposerAction::None | ComposerAction::ToggleVerbose => {}
            },
        }
        Ok(ControlFlow::Continue(()))
    }

    async fn submit(&mut self, text: String) -> Result<ControlFlow<()>> {
        if let Some((name, arguments)) = local_command(&text) {
            // Loading a skill takes a run.
            let loads_skills = name == "skills" && !arguments.is_empty();
            if IMMEDIATE_COMMANDS.contains(&name) && !loads_skills {
                let lines = user_lines(&text, self.app.screen.width());
                self.app.screen.commit(lines);
                return self.run_command(name, arguments).await;
            }
        }
        self.app.queue.push(text);
        Ok(ControlFlow::Continue(()))
    }

    async fn run_command(&mut self, name: &str, arguments: &str) -> Result<ControlFlow<()>> {
        let width = self.app.screen.width();
        match name {
            "exit" | "quit" => return Ok(ControlFlow::Break(())),
            "help" | "?" => {
                let lines = help_lines(&available_commands(), width);
                self.app.screen.commit(lines);
            }
            "skills" if !arguments.is_empty() => {
                let names: Vec<String> = arguments
                    .split_whitespace()
                    .map(|name| format!("\"{name}\""))
                    .collect();
                self.start(format!(
                    "Use the load_skill tool to load the following skills: {}.",
                    names.join(", ")
                ));
            }
            "skills" if self.client().remote_name().is_some() => self
                .app
                .show_error("Skills are on the other machine. Ask goose which ones it has."),
            "skills" => {
                let lines = skill_lines(&self.working_dir, width);
                self.app.screen.commit(lines);
            }
            "t" => self.set_theme(arguments),
            "r" => self.app.toggle_verbose(),
            "edit" => {
                let prefill = (!arguments.is_empty()).then_some(arguments);
                if let Some(text) = self.edit(prefill).await? {
                    self.start(text);
                }
            }
            "mode" if arguments.is_empty() => {
                self.prompt = Some(Prompt::Mode(self.app.mode_dialog()));
            }
            "mode" => self.set_mode(arguments),
            "model" => self.set_model(arguments),
            "rename" if arguments.is_empty() => self.app.show_error("Usage: /rename <name>"),
            "rename" => {
                let name = arguments.to_string();
                let update = UpdateSettings {
                    name: Some(name.clone()),
                    ..Default::default()
                };
                self.update_settings(update, move |_| {
                    Some(format!("Session renamed to '{name}'"))
                });
            }
            "new" => self.create_session(),
            _ => self
                .app
                .show_error(&format!("/{name} is not available with the daemon")),
        }
        Ok(ControlFlow::Continue(()))
    }

    fn set_mode(&mut self, name: &str) {
        let Ok(mode) = GooseMode::from_str(&name.to_lowercase()) else {
            self.app.show_error(&format!(
                "Invalid mode '{name}'. Mode must be one of: {}",
                GooseMode::VARIANTS.join(", ")
            ));
            return;
        };
        let update = UpdateSettings {
            mode: Some(mode),
            ..Default::default()
        };
        self.update_settings(update, |settings| {
            Some(format!("Goose mode set to '{}'", settings.mode))
        });
    }

    fn set_model(&mut self, arguments: &str) {
        let options = match handle_slash_command(&format!("/model {arguments}")) {
            Some(InputResult::Model(options)) => options,
            _ => ModelCommandOptions::default(),
        };
        let ModelCommandOptions { provider, model } = options;
        if provider.is_none() && model.is_none() {
            let status = &self.app.status;
            let notice = format!(
                "Model: {} · {}\nSwitch with /model <name> or /model --provider <name> [model]",
                status.model, status.provider
            );
            self.app.show_notice(&notice);
            return;
        }
        if provider.as_deref() == Some("") {
            self.app
                .show_error("Provider name is required after '--provider'.");
            return;
        }
        let update = UpdateSettings {
            provider,
            model,
            ..Default::default()
        };
        self.update_settings(update, |settings| {
            Some(format!("Model: {} · {}", settings.model, settings.provider))
        });
    }

    fn set_theme(&mut self, name: &str) {
        let theme = match name.to_lowercase().as_str() {
            "" => match output::get_theme() {
                Theme::Ansi => Theme::Light,
                Theme::Light => Theme::Dark,
                Theme::Dark => Theme::Ansi,
            },
            "light" => Theme::Light,
            "dark" => Theme::Dark,
            "ansi" => Theme::Ansi,
            _ => {
                self.app.show_error(&format!(
                    "Unknown theme '{name}'. Available themes are: light, dark, ansi"
                ));
                return;
            }
        };
        output::set_theme(theme);
        self.app.show_notice(match theme {
            Theme::Light => "Switched to the light theme",
            Theme::Dark => "Switched to the dark theme",
            Theme::Ansi => "Switched to the ansi theme",
        });
    }

    async fn edit(&mut self, prefill: Option<&str>) -> Result<Option<String>> {
        // The session store of this machine does not have the session of another one.
        if self.client().remote_name().is_some() {
            return self.app.edit(&[], prefill);
        }
        let session = SessionManager::instance()
            .get_session(&self.session_id, true)
            .await;
        let session = match session {
            Ok(session) => session,
            Err(error) => {
                self.app.show_error(&error.to_string());
                return Ok(None);
            }
        };
        let conversation: Vec<String> = session
            .conversation
            .unwrap_or_default()
            .user_visible_messages()
            .iter()
            .map(|message| {
                let role = match message.role {
                    Role::User => "User",
                    Role::Assistant => "Assistant",
                };
                format!("## {role}: {}", message.as_concat_text())
            })
            .collect();
        self.app.edit(&conversation, prefill)
    }

    /// Requests that are under way, and messages for the active run, must not get lost
    /// because the user leaves right after sending them.
    async fn flush(&mut self) {
        let flush = async {
            loop {
                self.steer_next();
                match self.replies.join_next().await {
                    Some(Ok(reply)) => self.handle_reply(reply),
                    Some(Err(_)) => {}
                    None => break,
                }
            }
        };
        // The daemon does not answer; the user still wants to leave.
        let _ = tokio::time::timeout(DETACH_TIMEOUT, flush).await;
    }
}

impl From<SessionSettings> for Status {
    fn from(settings: SessionSettings) -> Self {
        Self {
            provider: settings.provider,
            model: settings.model,
            mode: settings.mode,
            context_used: settings.context_used,
            context_limit: settings.context_limit,
        }
    }
}

fn return_command(session_id: &str) -> String {
    format!(
        "goose session --daemon --resume --session-id {}",
        quote(session_id)
    )
}

fn available_commands() -> Vec<SlashCommand> {
    let mut commands = slash_commands();
    commands.retain(|command| !UNAVAILABLE_COMMANDS.contains(&command.name.as_str()));
    commands
}

/// The name and arguments of a command that this client carries out itself.
fn local_command(text: &str) -> Option<(&str, &str)> {
    let command = text.trim().strip_prefix('/')?;
    let (name, arguments) = command
        .split_once(char::is_whitespace)
        .unwrap_or((command, ""));
    LOCAL_COMMANDS
        .contains(&name)
        .then_some((name, arguments.trim()))
}

fn is_ctrl_d(event: &TerminalEvent) -> bool {
    matches!(
        event,
        TerminalEvent::Key(key)
            if key.code == KeyCode::Char('d')
                && key.modifiers.contains(KeyModifiers::CONTROL)
                && key.kind != KeyEventKind::Release
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_commands_of_the_client_stay_local() {
        assert_eq!(local_command("/exit"), Some(("exit", "")));
        assert_eq!(
            local_command(" /rename  my task "),
            Some(("rename", "my task"))
        );
        assert_eq!(local_command("/model\tgpt"), Some(("model", "gpt")));
        for prompt in ["/compact", "/status", "/tests", "/editor x", "exit", "!ls"] {
            assert_eq!(local_command(prompt), None, "{prompt}");
        }
        for name in IMMEDIATE_COMMANDS.iter().chain(&UNAVAILABLE_COMMANDS) {
            assert!(LOCAL_COMMANDS.contains(name));
        }
    }

    #[test]
    fn a_replayed_run_took_as_long_as_its_messages_tell() {
        let mut run = Run::new("run_1".to_string());
        assert!(run.duration() < Duration::from_secs(5));
        run.messages = Some((1_000, 1_090));
        assert!(run.duration() >= Duration::from_secs(90));
    }
}
