pub(crate) mod client;
mod remote;

use std::borrow::Cow;
use std::fmt::Display;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anstream::adapter::strip_str;
use anyhow::{bail, Context, Result};
use clap::Subcommand;
use console::style;
use goose::conversation::message::{
    ActionRequiredData, Message, MessageContent, SystemNotificationType, ToolNameParts,
};
use goose::conversation::Conversation;
use goose::daemon::protocol::{Command, CreateSession, Event, EventId, RunOutcome, SessionInfo};
use goose::permission::Permission;
use reqwest::Method;
use rmcp::model::{JsonObject, Role};
use tokio::time::{sleep, timeout_at};

use client::{
    inspect, launch, process_is_alive, unresponsive_message, Daemon, DaemonClient, DaemonState,
    EventSource, Launch, Received, StateDir, DEFAULT_PORT, POLL_INTERVAL,
};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const KILL_TIMEOUT: Duration = Duration::from_secs(5);
const OUTCOME_TIMEOUT: Duration = Duration::from_secs(2);
const RESET_MESSAGES: usize = 6;
const MAX_ARGUMENT_CHARS: usize = 160;

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Start the daemon in the background
    Start {
        #[arg(long, default_value_t = DEFAULT_PORT)]
        port: u16,
    },

    /// Stop the daemon on this machine and every run in it
    Stop,

    /// Use the daemon of another machine from now on
    #[command(
        long_about = "Use the daemon of another machine from now on, with `goose session --daemon` and the run, attach, cancel, approve, sessions and status commands. TARGET is an SSH destination such as `me@server`, where goose must be installed and which must accept your SSH key, or the https:// URL of a `goose serve`, whose secret is read from GOOSE_DAEMON_SECRET or asked for."
    )]
    Connect { target: String },

    /// Use the daemon of this machine again
    Disconnect,

    /// List the saved sessions on the daemon's machine
    Sessions,

    /// Print what another machine needs to connect
    #[command(hide = true)]
    Connection {
        #[arg(long, help = "Start the daemon if it is not running")]
        start: bool,
    },

    /// Show whether the daemon is running, and its sessions
    Status {
        #[arg(long, help = "Print the status as JSON")]
        json: bool,
    },

    /// Print the end of the daemon's log
    Logs {
        #[arg(short = 'n', long, default_value = "100", help = "Number of lines")]
        lines: usize,
    },

    /// Run a prompt in the daemon and follow it
    Run {
        prompt: String,

        #[arg(
            long,
            value_name = "ID",
            help = "Continue this session instead of creating one in the current directory"
        )]
        session: Option<String>,

        #[arg(
            long,
            value_name = "PATH",
            conflicts_with = "session",
            help = "Directory for the new session, on the daemon's machine"
        )]
        dir: Option<PathBuf>,

        #[arg(long, help = "Return at once instead of following the run")]
        detach: bool,
    },

    /// Follow a session's events; ctrl-c detaches without cancelling the run
    Attach {
        session: String,

        #[arg(
            long,
            value_name = "EVENT_ID",
            help = "Only show what happened after this event"
        )]
        after: Option<EventId>,
    },

    /// Cancel a session's active run
    Cancel { session: String },

    /// Answer a tool approval request
    Approve {
        session: String,
        request_id: String,

        #[arg(long, conflicts_with = "always", help = "Deny the tool call")]
        deny: bool,

        #[arg(long, help = "Allow this tool from now on")]
        always: bool,
    },
}

pub async fn handle_daemon_command(command: DaemonCommand) -> Result<()> {
    let dir = StateDir::current();
    match command {
        DaemonCommand::Start { port } => start(&dir, port).await,
        DaemonCommand::Stop => stop(&dir).await,
        DaemonCommand::Connect { target } => remote::connect(&dir, &target).await,
        DaemonCommand::Disconnect => remote::disconnect(&dir),
        DaemonCommand::Sessions => sessions(&dir).await,
        DaemonCommand::Connection { start } => connection(&dir, start).await,
        DaemonCommand::Status { json } => status(&dir, json).await,
        DaemonCommand::Logs { lines } => logs(&dir, lines),
        DaemonCommand::Run {
            prompt,
            session,
            dir: working_dir,
            detach,
        } => run(&dir, prompt, session, working_dir, detach).await,
        DaemonCommand::Attach { session, after } => attach(&dir, session, after).await,
        DaemonCommand::Cancel { session } => cancel(&dir, &session).await,
        DaemonCommand::Approve {
            session,
            request_id,
            deny,
            always,
        } => {
            let permission = if deny {
                Permission::DenyOnce
            } else if always {
                Permission::AlwaysAllow
            } else {
                Permission::AllowOnce
            };
            let client = connect(&dir).await?;
            let confirm = Command::Confirm {
                request_id,
                permission,
            };
            client.command(&session, &confirm).await?;
            println!("{}", if deny { "Denied." } else { "Approved." });
            Ok(())
        }
    }
}

async fn start(dir: &StateDir, port: u16) -> Result<()> {
    match launch(dir, port).await? {
        Launch::AlreadyRunning(client, state) => {
            println!(
                "The goose daemon is already running (pid {}, port {}).",
                state.pid, state.port
            );
            if let Some(notice) = client.version_notice() {
                println!("{notice}");
            }
        }
        Launch::Started(_, state) => println!(
            "The goose daemon is running (pid {}, port {}).",
            state.pid, state.port
        ),
    }
    Ok(())
}

async fn stop(dir: &StateDir) -> Result<()> {
    if dir.load()?.is_none() {
        println!("The goose daemon is not running.");
        return Ok(());
    }
    let _lock = dir.lock()?;
    match inspect(dir).await? {
        Daemon::Absent => {
            dir.remove()?;
            println!("The goose daemon is not running.");
        }
        Daemon::Unresponsive(state) => bail!(unresponsive_message(&state)),
        Daemon::Running(client, DaemonState { pid, .. }) => {
            let accepted = client
                .request(Method::POST, "/v1/shutdown")
                .timeout(SHUTDOWN_TIMEOUT)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success());
            let exited = accepted && wait_for_exit(pid, SHUTDOWN_TIMEOUT).await;
            if !exited && process_is_alive(pid) {
                eprintln!("The goose daemon did not shut down by itself; killing pid {pid}.");
                kill_process(pid)?;
                wait_for_exit(pid, KILL_TIMEOUT).await;
            }
            dir.remove()?;
            println!("The goose daemon has stopped.");
        }
    }
    Ok(())
}

async fn wait_for_exit(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while process_is_alive(pid) {
        if Instant::now() >= deadline {
            return false;
        }
        sleep(POLL_INTERVAL).await;
    }
    true
}

/// Also starts nothing twice: `launch` finds a daemon that runs already.
async fn connection(dir: &StateDir, start: bool) -> Result<()> {
    let state = if start {
        match launch(dir, DEFAULT_PORT).await? {
            Launch::AlreadyRunning(_, state) | Launch::Started(_, state) => state,
        }
    } else {
        match inspect(dir).await? {
            Daemon::Running(_, state) => state,
            Daemon::Unresponsive(state) => bail!(unresponsive_message(&state)),
            Daemon::Absent => bail!("The goose daemon is not running."),
        }
    };
    println!("{}", serde_json::to_string(&state)?);
    Ok(())
}

async fn sessions(dir: &StateDir) -> Result<()> {
    let sessions = connect(dir).await?.stored_sessions().await?;
    if sessions.is_empty() {
        println!("No sessions.");
    }
    print_sessions(&sessions);
    Ok(())
}

fn print_sessions(sessions: &[SessionInfo]) {
    for session in sessions {
        let run = match &session.active_run_id {
            Some(run_id) => format!("running {run_id}"),
            None => "idle".to_string(),
        };
        println!(
            "  {}  {}  {}  {}",
            session.id,
            run,
            sanitize_line(&session.name),
            session.working_dir.display()
        );
    }
}

async fn remote_status(client: &DaemonClient, name: &str, json: bool) -> Result<()> {
    let sessions = client.sessions().await?;
    if json {
        let status = serde_json::json!({
            "running": true,
            "responding": true,
            "remote": name,
            "sessions": sessions,
        });
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }
    println!("Connected to the goose daemon on {name}.");
    print_sessions(&sessions);
    Ok(())
}

async fn status(dir: &StateDir, json: bool) -> Result<()> {
    if dir.remote()?.is_some() {
        let client = connect(dir).await?;
        let name = client.remote_name().unwrap_or_default();
        return remote_status(&client, &name, json).await;
    }
    let mut daemon = inspect(dir).await?;
    if matches!(daemon, Daemon::Absent) && dir.load()?.is_some() {
        // A concurrent start may have replaced the state since it was inspected.
        let _lock = dir.lock()?;
        daemon = inspect(dir).await?;
        if matches!(daemon, Daemon::Absent) {
            dir.remove()?;
        }
    }

    if json {
        let status = match &daemon {
            Daemon::Absent => serde_json::json!({ "running": false }),
            Daemon::Unresponsive(state) => serde_json::json!({
                "running": true,
                "responding": false,
                "pid": state.pid,
                "port": state.port,
                "version": state.version,
            }),
            Daemon::Running(client, state) => {
                let mut status = serde_json::json!({
                    "running": true,
                    "responding": true,
                    "pid": state.pid,
                    "port": state.port,
                    "version": state.version,
                });
                match client.sessions().await {
                    Ok(sessions) => status["sessions"] = serde_json::to_value(sessions)?,
                    Err(error) => status["sessions_error"] = format!("{error:#}").into(),
                }
                status
            }
        };
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }

    match daemon {
        Daemon::Absent => println!("The goose daemon is not running."),
        Daemon::Unresponsive(state) => println!("{}", unresponsive_message(&state)),
        Daemon::Running(
            client,
            DaemonState {
                pid, port, version, ..
            },
        ) => {
            println!("The goose daemon is running (pid {pid}, port {port}, version {version}).");
            let sessions = match client.sessions().await {
                Ok(sessions) => sessions,
                Err(error) => {
                    println!("Its sessions are not available: {error:#}");
                    return Ok(());
                }
            };
            if sessions.is_empty() {
                println!("No sessions.");
            }
            print_sessions(&sessions);
        }
    }
    Ok(())
}

fn logs(dir: &StateDir, lines: usize) -> Result<()> {
    let path = dir.log_path();
    if !path.exists() {
        println!("The goose daemon has no log yet.");
        return Ok(());
    }
    println!("{}", sanitize(&tail(&path, lines)?));
    Ok(())
}

async fn run(
    dir: &StateDir,
    prompt: String,
    session: Option<String>,
    working_dir: Option<PathBuf>,
    detach: bool,
) -> Result<()> {
    let client = connect(dir).await?;
    let session_id = match session {
        Some(session_id) => session_id,
        None => {
            let request = CreateSession {
                working_dir: client.working_dir(working_dir)?,
                name: None,
            };
            client.create_session(&request).await?.id
        }
    };
    eprintln!("session: {session_id}");

    let start = Command::Start { prompt };
    if detach {
        let accepted = client.command(&session_id, &start).await?;
        eprintln!("run: {}", accepted.run_id);
        eprintln!("follow it with: goose daemon attach {}", quote(&session_id));
        return Ok(());
    }

    // Subscribed before the run exists, so that none of its events can be missed.
    let mut source =
        EventSource::connect(client.clone(), session_id.clone(), String::new()).await?;
    let accepted = client.command(&session_id, &start).await?;
    eprintln!("run: {}", accepted.run_id);

    let mut follower = Follower::new(session_id, Some(accepted.run_id));
    match follower.follow_until_interrupted(&mut source).await? {
        FollowEnd::Detached | FollowEnd::RunFinished(RunOutcome::Completed) => Ok(()),
        FollowEnd::RunFinished(RunOutcome::Cancelled) => bail!("The run was cancelled"),
        FollowEnd::RunFinished(RunOutcome::Failed { error }) => {
            bail!("The run failed: {}", sanitize(&error))
        }
        FollowEnd::RunLost => {
            bail!("The run is over, but its outcome is no longer available")
        }
        FollowEnd::DaemonGone => bail!("The goose daemon stopped before the run finished"),
    }
}

async fn attach(dir: &StateDir, session_id: String, after: Option<EventId>) -> Result<()> {
    let client = connect(dir).await?;
    let last_id = after.map(|id| id.to_string()).unwrap_or_default();
    let mut source = EventSource::connect(client, session_id.clone(), last_id).await?;
    eprintln!("Attached; ctrl-c detaches and does not cancel the run.");
    let mut follower = Follower::new(session_id, None);
    if let FollowEnd::DaemonGone = follower.follow_until_interrupted(&mut source).await? {
        eprintln!("The goose daemon has stopped.");
    }
    Ok(())
}

async fn cancel(dir: &StateDir, session_id: &str) -> Result<()> {
    let client = connect(dir).await?;
    let Some(run_id) = client.session(session_id).await?.active_run_id else {
        println!("Session {session_id} has no active run.");
        return Ok(());
    };
    let accepted = client
        .command(session_id, &Command::Cancel { run_id })
        .await?;
    println!("Cancelling run {}.", accepted.run_id);
    Ok(())
}

async fn connect(dir: &StateDir) -> Result<DaemonClient> {
    if let Some(target) = dir.remote()? {
        return remote::open(&target).await;
    }
    match inspect(dir).await? {
        Daemon::Running(client, _) => Ok(client),
        Daemon::Unresponsive(state) => bail!(unresponsive_message(&state)),
        Daemon::Absent => {
            bail!("The goose daemon is not running. Start it with `goose daemon start`.")
        }
    }
}

fn tail(path: &Path, lines: usize) -> Result<String> {
    const BLOCK: u64 = 64 * 1024;
    let mut file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    let mut position = file.metadata()?.len();
    let mut bytes = Vec::new();
    while position > 0 && bytes.iter().filter(|byte| **byte == b'\n').count() <= lines {
        let size = position.min(BLOCK);
        position -= size;
        file.seek(SeekFrom::Start(position))?;
        let mut block = vec![0; size as usize];
        file.read_exact(&mut block)?;
        block.extend_from_slice(&bytes);
        bytes = block;
    }
    let text = String::from_utf8_lossy(&bytes);
    let all: Vec<&str> = text.lines().collect();
    Ok(all[all.len().saturating_sub(lines)..].join("\n"))
}

#[cfg(unix)]
fn kill_process(pid: u32) -> Result<()> {
    // SAFETY: plain syscall; the caller verified that the pid is the daemon's.
    if unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) } != 0 {
        return Err(io::Error::last_os_error()).with_context(|| format!("cannot kill pid {pid}"));
    }
    Ok(())
}

#[cfg(windows)]
fn kill_process(pid: u32) -> Result<()> {
    let output = std::process::Command::new("taskkill")
        .args(["/F", "/PID", &pid.to_string()])
        .output()?;
    if !output.status.success() {
        bail!(
            "cannot kill pid {pid}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
enum FollowEnd {
    RunFinished(RunOutcome),
    /// The run ended while its events were unavailable.
    RunLost,
    DaemonGone,
    Detached,
}

struct Follower<W> {
    session_id: String,
    /// The only run to show, and the end of following; every run when `None`.
    run_id: Option<String>,
    run_seen: bool,
    reconnected: bool,
    /// Set by a reset after the run ended. Its `RunFinished` still follows, unless the daemon
    /// no longer has it.
    outcome_deadline: Option<tokio::time::Instant>,
    renderer: Renderer<W>,
}

impl Follower<io::Stdout> {
    fn new(session_id: String, run_id: Option<String>) -> Self {
        Self {
            renderer: Renderer::new(io::stdout(), session_id.clone()),
            session_id,
            run_id,
            run_seen: false,
            reconnected: false,
            outcome_deadline: None,
        }
    }
}

impl<W: Write> Follower<W> {
    async fn follow_until_interrupted(&mut self, source: &mut EventSource) -> Result<FollowEnd> {
        let end = tokio::select! {
            end = self.follow(source) => Some(end),
            signal = tokio::signal::ctrl_c() => {
                signal?;
                None
            }
        };
        self.renderer.end_line()?;
        if let Some(end) = end {
            return end;
        }

        let session = quote(&self.session_id);
        let after = if source.last_id().is_empty() {
            String::new()
        } else {
            format!(" --after {}", source.last_id())
        };
        eprintln!("Detached. An active run continues in the daemon.");
        eprintln!("  reattach: goose daemon attach {session}{after}");
        eprintln!("  cancel:   goose daemon cancel {session}");
        Ok(FollowEnd::Detached)
    }

    async fn follow(&mut self, source: &mut EventSource) -> Result<FollowEnd> {
        loop {
            let received = match self.outcome_deadline {
                Some(deadline) => match timeout_at(deadline, source.next()).await {
                    Ok(received) => received,
                    Err(_) => return Ok(FollowEnd::RunLost),
                },
                None => source.next().await,
            };
            match received? {
                Received::Event(event) => {
                    if let Some(end) = self.handle(&event)? {
                        return Ok(end);
                    }
                }
                Received::Disconnected => {
                    self.outcome_deadline = None;
                    self.renderer
                        .notice("connection to the daemon lost, reconnecting")?;
                }
                Received::Reconnected => self.reconnected = true,
                Received::DaemonGone => return Ok(FollowEnd::DaemonGone),
            }
        }
    }

    fn handle(&mut self, event: &Event) -> Result<Option<FollowEnd>> {
        if let Some(followed) = &self.run_id {
            match event {
                Event::RunStarted { run_id, .. } if run_id == followed => self.run_seen = true,
                Event::Reset {
                    conversation,
                    active_run_id,
                } => {
                    let is_active = active_run_id.as_ref() == Some(followed);
                    // The prompt is saved under the run's id, and then `RunStarted` is not repeated.
                    self.run_seen |= is_active
                        || conversation
                            .messages()
                            .iter()
                            .any(|message| message.id.as_ref() == Some(followed));
                    self.outcome_deadline = (!is_active && (self.run_seen || self.reconnected))
                        .then(|| tokio::time::Instant::now() + OUTCOME_TIMEOUT);
                }
                Event::RunFinished { run_id, outcome } if run_id == followed => {
                    self.renderer.event(event)?;
                    return Ok(Some(FollowEnd::RunFinished(outcome.clone())));
                }
                _ => {}
            }
            // What the session did before this run.
            if !self.run_seen {
                return Ok(None);
            }
        }
        self.renderer.event(event)?;
        Ok(None)
    }
}

struct Renderer<W> {
    out: W,
    session_id: String,
    message_id: Option<String>,
    mid_line: bool,
}

impl<W: Write> Renderer<W> {
    fn new(out: W, session_id: String) -> Self {
        Self {
            out,
            session_id,
            message_id: None,
            mid_line: false,
        }
    }

    fn end_line(&mut self) -> io::Result<()> {
        if std::mem::replace(&mut self.mid_line, false) {
            writeln!(self.out)?;
        }
        Ok(())
    }

    fn line(&mut self, text: impl Display) -> io::Result<()> {
        self.end_line()?;
        writeln!(self.out, "{text}")
    }

    fn notice(&mut self, text: &str) -> io::Result<()> {
        self.line(style(format!("· {}", sanitize(text))).dim())
    }

    fn event(&mut self, event: &Event) -> io::Result<()> {
        match event {
            Event::RunStarted { prompt, .. } => self.prompt(prompt)?,
            Event::Message { message } => self.message(message)?,
            Event::HistoryReplaced { .. } => {
                self.notice("the conversation history was replaced")?
            }
            Event::Usage { .. } => {}
            Event::RunFinished { run_id, outcome } => match outcome {
                RunOutcome::Completed => self.notice(&format!("run {run_id} completed"))?,
                RunOutcome::Cancelled => self.notice(&format!("run {run_id} cancelled"))?,
                RunOutcome::Failed { error } => {
                    self.notice(&format!("run {run_id} failed: {error}"))?
                }
            },
            Event::Reset {
                conversation,
                active_run_id,
            } => self.reset(conversation, active_run_id.as_deref())?,
        }
        self.out.flush()
    }

    fn reset(&mut self, conversation: &Conversation, active_run: Option<&str>) -> io::Result<()> {
        self.notice("some events are no longer available; the latest messages are:")?;
        let visible: Vec<&Message> = conversation
            .messages()
            .iter()
            .filter(|message| message.is_user_visible())
            .collect();
        for message in &visible[visible.len().saturating_sub(RESET_MESSAGES)..] {
            if message.role == Role::User {
                let text = message.user_visible_content().as_concat_text();
                if !text.is_empty() {
                    self.prompt(&text)?;
                }
            } else {
                self.message(message)?;
                self.end_line()?;
            }
        }
        if let Some(run_id) = active_run {
            self.notice(&format!("run {run_id} is in progress"))?;
        }
        Ok(())
    }

    fn prompt(&mut self, text: &str) -> io::Result<()> {
        self.line(style(format!("> {}", sanitize(text))).bold())
    }

    fn message(&mut self, message: &Message) -> io::Result<()> {
        if !message.is_user_visible() {
            return Ok(());
        }
        if self.message_id != message.id {
            self.end_line()?;
            self.message_id.clone_from(&message.id);
        }
        for content in &message.user_visible_content().content {
            match content {
                // User text is the prompt, which `RunStarted` already showed.
                MessageContent::Text(text) if message.role == Role::Assistant => {
                    let text = sanitize(&text.text);
                    if !text.is_empty() {
                        write!(self.out, "{text}")?;
                        self.mid_line = !text.ends_with('\n');
                    }
                }
                MessageContent::ToolRequest(request) => match &request.tool_call {
                    Ok(call) => self.tool_call(&call.name, call.arguments.as_ref())?,
                    Err(error) => self.notice(&format!("invalid tool call: {error}"))?,
                },
                MessageContent::ActionRequired(action) => match &action.data {
                    ActionRequiredData::ToolConfirmation {
                        id,
                        tool_name,
                        arguments,
                        prompt,
                    } => self.approval_request(id, tool_name, arguments, prompt.as_deref())?,
                    ActionRequiredData::Elicitation { message, .. } => self.notice(&format!(
                        "input requested, which `goose daemon` cannot answer: {message}"
                    ))?,
                    _ => {}
                },
                MessageContent::SystemNotification(notification) => {
                    match notification.notification_type {
                        SystemNotificationType::InlineMessage
                        | SystemNotificationType::CreditsExhausted => {
                            self.notice(&notification.msg)?
                        }
                        SystemNotificationType::ThinkingMessage
                        | SystemNotificationType::ProgressMessage => {}
                    }
                }
                MessageContent::Error(error) => {
                    self.line(style(format!("error: {}", sanitize(&error.message))).red())?
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn tool_call(&mut self, name: &str, arguments: Option<&JsonObject>) -> io::Result<()> {
        let parts = ToolNameParts::from(name);
        let mut line = format!("▸ {}", parts.tool_name);
        if let Some(extension) = parts.extension_name {
            line.push_str(&format!(" ({extension})"));
        }
        if let Some(arguments) = arguments.filter(|arguments| !arguments.is_empty()) {
            let json = serde_json::to_string(arguments)?;
            line.push(' ');
            line.extend(json.chars().take(MAX_ARGUMENT_CHARS));
            if json.chars().nth(MAX_ARGUMENT_CHARS).is_some() {
                line.push('…');
            }
        }
        self.line(style(sanitize_line(&line)).dim())
    }

    fn approval_request(
        &mut self,
        request_id: &str,
        tool_name: &str,
        arguments: &JsonObject,
        prompt: Option<&str>,
    ) -> io::Result<()> {
        self.line(style(format!("Approval needed: {}", sanitize_line(tool_name))).yellow())?;
        for line in prompt.unwrap_or_default().lines() {
            self.line(format!("    {}", sanitize_line(line)))?;
        }
        for line in serde_json::to_string_pretty(arguments)?.lines() {
            self.line(format!("    {}", sanitize_line(line)))?;
        }
        let command = format!(
            "goose daemon approve {} {}",
            quote(&self.session_id),
            quote(request_id)
        );
        self.line(format!("  allow once:   {command}"))?;
        self.line(format!("  always allow: {command} --always"))?;
        self.line(format!("  deny:         {command} --deny"))
    }
}

fn sanitize(text: &str) -> String {
    strip_str(text)
        .flat_map(str::chars)
        .filter(|character| matches!(*character, '\n' | '\t') || !character.is_control())
        .collect()
}

/// For text that must stay on its line and must not be able to look like something else, such
/// as the tool call a user is about to approve.
fn sanitize_line(text: &str) -> String {
    let mut line = String::with_capacity(text.len());
    for character in sanitize(text).chars() {
        match character {
            '\n' | '\t' => line.push(' '),
            '\u{061c}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => {
                line.push_str(&format!("\\u{:04x}", character as u32));
            }
            _ => line.push(character),
        }
    }
    line
}

/// Ids can come from a model provider, and the user pastes them into a shell.
pub(crate) fn quote(argument: &str) -> String {
    let argument = sanitize_line(argument);
    shlex::try_quote(&argument)
        .map(Cow::into_owned)
        .expect("control characters were removed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_returns_the_last_lines_across_blocks() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("daemon.log");
        let long = "x".repeat(50_000);
        std::fs::write(&path, format!("first\n{long}\n{long}\nlast\n")).unwrap();
        assert_eq!(tail(&path, 1).unwrap(), "last");
        assert_eq!(tail(&path, 2).unwrap(), format!("{long}\nlast"));
        assert_eq!(tail(&path, 9).unwrap().lines().count(), 4);
    }

    fn follower(run_id: Option<&str>) -> Follower<Vec<u8>> {
        Follower {
            session_id: "s1".to_string(),
            run_id: run_id.map(str::to_string),
            run_seen: false,
            reconnected: false,
            outcome_deadline: None,
            renderer: Renderer::new(Vec::new(), "s1".to_string()),
        }
    }

    fn output(follower: &Follower<Vec<u8>>) -> String {
        let text = std::str::from_utf8(&follower.renderer.out).unwrap();
        console::strip_ansi_codes(text).into_owned()
    }

    fn text(text: &str) -> Event {
        Event::Message {
            message: Message::assistant().with_text(text),
        }
    }

    fn started(run_id: &str) -> Event {
        Event::RunStarted {
            run_id: run_id.to_string(),
            prompt: format!("prompt of {run_id}"),
        }
    }

    fn finished(run_id: &str, outcome: RunOutcome) -> Event {
        Event::RunFinished {
            run_id: run_id.to_string(),
            outcome,
        }
    }

    fn reset(active_run_id: Option<&str>) -> Event {
        Event::Reset {
            conversation: Conversation::empty(),
            active_run_id: active_run_id.map(str::to_string),
        }
    }

    #[test]
    fn following_a_run_skips_earlier_ones_and_ends_with_it() {
        let mut follower = follower(Some("r2"));
        for event in [
            reset(None),
            started("r1"),
            text("old"),
            finished("r1", RunOutcome::Completed),
            started("r2"),
            text("ne"),
            text("w"),
        ] {
            assert_eq!(follower.handle(&event).unwrap(), None);
        }
        let failed = RunOutcome::Failed {
            error: "boom".to_string(),
        };
        assert_eq!(
            follower.handle(&finished("r2", failed.clone())).unwrap(),
            Some(FollowEnd::RunFinished(failed))
        );
        assert_eq!(
            output(&follower),
            "> prompt of r2\nnew\n· run r2 failed: boom\n"
        );
    }

    #[test]
    fn a_reset_after_the_run_ended_waits_for_its_outcome() {
        let mut follower = follower(Some("r1"));
        follower.handle(&reset(None)).unwrap();
        assert!(follower.outcome_deadline.is_none());

        let saved = Event::Reset {
            conversation: Conversation::new_unvalidated([Message::user()
                .with_id("r1")
                .with_text("prompt")]),
            active_run_id: None,
        };
        assert_eq!(follower.handle(&saved).unwrap(), None);
        assert!(follower.outcome_deadline.is_some());
        assert_eq!(
            follower
                .handle(&finished("r0", RunOutcome::Completed))
                .unwrap(),
            None
        );
        assert_eq!(
            follower
                .handle(&finished("r1", RunOutcome::Completed))
                .unwrap(),
            Some(FollowEnd::RunFinished(RunOutcome::Completed))
        );
    }

    #[test]
    fn a_reset_while_the_run_is_active_continues_it() {
        let mut follower = follower(Some("r1"));
        follower.handle(&reset(Some("r1"))).unwrap();
        assert!(follower.run_seen);
        assert!(follower.outcome_deadline.is_none());
    }

    #[test]
    fn model_output_cannot_control_the_terminal() {
        let mut follower = follower(None);
        follower
            .handle(&text("a\x1b]52;c;VEVTVA==\x07b\x1b[2Jc\r\n"))
            .unwrap();
        assert_eq!(follower.renderer.out, b"abc\n");
    }

    #[test]
    fn approval_request_prints_a_command_that_is_safe_to_paste() {
        let mut follower = follower(None);
        let arguments = serde_json::json!({ "command": "ls \u{202e}x" });
        let message = Message::assistant().with_action_required(
            "call;rm -rf",
            "shell".to_string(),
            arguments.as_object().unwrap().clone(),
            None,
        );
        follower.handle(&Event::Message { message }).unwrap();

        let output = output(&follower);
        assert!(output.contains("ls \\u202ex"), "{output}");
        let command = output
            .lines()
            .find_map(|line| line.trim().strip_prefix("deny:"))
            .unwrap();
        assert_eq!(
            shlex::split(command).unwrap(),
            ["goose", "daemon", "approve", "s1", "call;rm -rf", "--deny"]
        );
    }
}
