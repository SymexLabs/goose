use std::borrow::Cow;
use std::fmt::Display;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use anstream::adapter::strip_str;
use anyhow::{bail, Context, Result};
use clap::Subcommand;
use console::style;
use goose::config::paths::Paths;
use goose::config::Config;
use goose::conversation::message::{
    ActionRequiredData, Message, MessageContent, SystemNotificationType, ToolNameParts,
};
use goose::conversation::Conversation;
use goose::daemon::protocol::{
    Command, CommandAccepted, CreateSession, Event, EventId, RunOutcome, SessionInfo,
};
use goose::permission::Permission;
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use rmcp::model::{JsonObject, Role};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout_at};

use crate::cli::{generate_serve_secret_key, GOOSE_SERVER_SECRET_KEY_ENV};

const START_TIMEOUT: Duration = Duration::from_secs(20);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const KILL_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const MIN_RECONNECT_DELAY: Duration = Duration::from_millis(250);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(5);
const OUTCOME_TIMEOUT: Duration = Duration::from_secs(2);
const STARTUP_LOG_LINES: usize = 30;
const RESET_MESSAGES: usize = 6;
const MAX_ARGUMENT_CHARS: usize = 160;

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Start the daemon in the background
    Start {
        #[arg(long, default_value = "3284")]
        port: u16,
    },

    /// Stop the daemon and every run in it
    Stop,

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
    let dir = StateDir(Paths::state_dir());
    match command {
        DaemonCommand::Start { port } => start(&dir, port).await,
        DaemonCommand::Stop => stop(&dir).await,
        DaemonCommand::Status { json } => status(&dir, json).await,
        DaemonCommand::Logs { lines } => logs(&dir, lines),
        DaemonCommand::Run {
            prompt,
            session,
            detach,
        } => run(dir, prompt, session, detach).await,
        DaemonCommand::Attach { session, after } => attach(dir, session, after).await,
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
    ensure_plain_http()?;
    std::fs::create_dir_all(&dir.0)
        .with_context(|| format!("cannot create {}", dir.0.display()))?;
    let _lock = dir.lock()?;

    match inspect(dir).await? {
        Daemon::Running(client, _) => {
            println!(
                "The goose daemon is already running (pid {}, port {}).",
                client.state.pid, client.state.port
            );
            if client.state.version != env!("CARGO_PKG_VERSION") {
                println!(
                    "It runs version {}; restart it with `goose daemon stop` and `goose daemon start` to use {}.",
                    client.state.version,
                    env!("CARGO_PKG_VERSION")
                );
            }
            return Ok(());
        }
        Daemon::Unresponsive(state) => bail!(unresponsive_message(&state)),
        Daemon::Absent => {}
    }

    let secret = generate_serve_secret_key();
    let mut child = spawn_server(dir, port, &secret)?;
    let state = DaemonState {
        pid: child.id(),
        port,
        secret,
        version: env!("CARGO_PKG_VERSION").to_string(),
    };

    let started = match dir.save(&state) {
        Ok(()) => wait_until_ready(state, &mut child).await,
        Err(error) => Err(error),
    };
    if let Err(error) = started {
        child.kill()?;
        child.wait()?;
        dir.remove()?;
        let log = tail(&dir.log_path(), STARTUP_LOG_LINES)?;
        bail!(
            "{error:#}. End of {}:\n{}",
            dir.log_path().display(),
            sanitize(&log)
        );
    }
    println!(
        "The goose daemon is running (pid {}, port {port}).",
        child.id()
    );
    Ok(())
}

/// `serve` turns TLS on from the configuration, which the plain HTTP client here cannot use.
fn ensure_plain_http() -> Result<()> {
    let config = Config::global();
    if config.get_param::<bool>("GOOSE_TLS").unwrap_or(false)
        || config.get_param::<String>("GOOSE_TLS_CERT_PATH").is_ok()
        || config.get_param::<String>("GOOSE_TLS_KEY_PATH").is_ok()
    {
        bail!("The goose daemon only listens on this machine over plain HTTP, but TLS is configured. Unset GOOSE_TLS, GOOSE_TLS_CERT_PATH and GOOSE_TLS_KEY_PATH to start it.");
    }
    Ok(())
}

fn spawn_server(dir: &StateDir, port: u16, secret: &str) -> Result<Child> {
    let log = dir.create_log()?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .args(["serve", "--host", "127.0.0.1", "--port", &port.to_string()])
        .env(GOOSE_SERVER_SECRET_KEY_ENV, secret)
        // The daemon outlives the directory it was started from.
        .current_dir(&dir.0)
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: setsid is async-signal-safe and touches no memory of the parent.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    command.spawn().context("cannot start the goose daemon")
}

async fn wait_until_ready(state: DaemonState, child: &mut Child) -> Result<()> {
    let client = DaemonClient::new(state)?;
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            bail!("The goose daemon exited during startup ({status})");
        }
        if client.is_healthy().await && matches!(client.probe().await, Probe::Ours(_)) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!(
                "The goose daemon did not answer within {} seconds",
                START_TIMEOUT.as_secs()
            );
        }
        sleep(POLL_INTERVAL).await;
    }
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
        Daemon::Running(client, _) => {
            let pid = client.state.pid;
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

async fn status(dir: &StateDir, json: bool) -> Result<()> {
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
            Daemon::Running(client, sessions) => serde_json::json!({
                "running": true,
                "responding": true,
                "pid": client.state.pid,
                "port": client.state.port,
                "version": client.state.version,
                "sessions": sessions,
            }),
        };
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }

    match daemon {
        Daemon::Absent => println!("The goose daemon is not running."),
        Daemon::Unresponsive(state) => println!("{}", unresponsive_message(&state)),
        Daemon::Running(client, sessions) => {
            let DaemonState {
                pid, port, version, ..
            } = &client.state;
            println!("The goose daemon is running (pid {pid}, port {port}, version {version}).");
            if sessions.is_empty() {
                println!("No sessions.");
            }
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

async fn run(dir: StateDir, prompt: String, session: Option<String>, detach: bool) -> Result<()> {
    let client = connect(&dir).await?;
    let session_id = match session {
        Some(session_id) => session_id,
        None => {
            let request = CreateSession {
                working_dir: std::env::current_dir()?,
                name: None,
            };
            let info: SessionInfo =
                read_json(client.request(Method::POST, "/v1/sessions").json(&request)).await?;
            info.id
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
    let events = client.events(&session_id, "").await?;
    let accepted = client.command(&session_id, &start).await?;
    eprintln!("run: {}", accepted.run_id);

    let mut follower = Follower::new(dir, session_id, String::new(), Some(accepted.run_id));
    match follower.follow_until_interrupted(events).await? {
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

async fn attach(dir: StateDir, session_id: String, after: Option<EventId>) -> Result<()> {
    let client = connect(&dir).await?;
    let last_id = after.map(|id| id.to_string()).unwrap_or_default();
    let events = client.events(&session_id, &last_id).await?;
    eprintln!("Attached; ctrl-c detaches and does not cancel the run.");
    let mut follower = Follower::new(dir, session_id, last_id, None);
    if let FollowEnd::DaemonGone = follower.follow_until_interrupted(events).await? {
        eprintln!("The goose daemon has stopped.");
    }
    Ok(())
}

async fn cancel(dir: &StateDir, session_id: &str) -> Result<()> {
    let client = connect(dir).await?;
    let path = session_path(session_id);
    let info: SessionInfo = read_json(client.request(Method::GET, &path)).await?;
    let Some(run_id) = info.active_run_id else {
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
    match inspect(dir).await? {
        Daemon::Running(client, _) => Ok(client),
        Daemon::Unresponsive(state) => bail!(unresponsive_message(&state)),
        Daemon::Absent => {
            bail!("The goose daemon is not running. Start it with `goose daemon start`.")
        }
    }
}

fn unresponsive_message(state: &DaemonState) -> String {
    format!(
        "The goose daemon (pid {}, port {}) does not answer. It may still be starting; if it stays like this, check `goose daemon logs` and end the process yourself.",
        state.pid, state.port
    )
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct DaemonState {
    pid: u32,
    port: u16,
    secret: String,
    version: String,
}

struct StateDir(PathBuf);

impl StateDir {
    fn state_path(&self) -> PathBuf {
        self.0.join("daemon.json")
    }

    fn log_path(&self) -> PathBuf {
        self.0.join("daemon.log")
    }

    /// Serializes everything that starts or stops a daemon or removes its state. The OS
    /// releases the lock when its holder dies.
    fn lock(&self) -> Result<File> {
        let path = self.0.join("daemon.lock");
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("cannot open {}", path.display()))?;
        file.lock()
            .with_context(|| format!("cannot lock {}", path.display()))?;
        Ok(file)
    }

    fn load(&self) -> Result<Option<DaemonState>> {
        let path = self.state_path();
        let json = match std::fs::read(&path) {
            Ok(json) => json,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(error).with_context(|| format!("cannot read {}", path.display()))
            }
        };
        serde_json::from_slice(&json)
            .map(Some)
            .with_context(|| format!("{} is damaged", path.display()))
    }

    fn save(&self, state: &DaemonState) -> Result<()> {
        // Temporary files are created with mode 0600, and the rename keeps it.
        let mut file = tempfile::NamedTempFile::new_in(&self.0)?;
        serde_json::to_writer_pretty(&mut file, state)?;
        file.persist(self.state_path())?;
        Ok(())
    }

    fn remove(&self) -> Result<()> {
        match std::fs::remove_file(self.state_path()) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        }
    }

    fn was_just_started(&self) -> bool {
        std::fs::metadata(self.state_path())
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| {
                modified
                    .elapsed()
                    .is_ok_and(|elapsed| elapsed < START_TIMEOUT)
            })
    }

    /// Starts a new log and keeps the previous daemon's as `daemon.log.old`.
    fn create_log(&self) -> Result<File> {
        let path = self.log_path();
        if path.exists() {
            std::fs::rename(&path, self.0.join("daemon.log.old"))?;
        }
        let mut options = File::options();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options
            .open(&path)
            .with_context(|| format!("cannot create {}", path.display()))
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
fn process_is_alive(pid: u32) -> bool {
    // SAFETY: signal 0 only checks that the process exists and may be signalled.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(windows)]
fn process_is_alive(pid: u32) -> bool {
    std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).contains(&format!("\"{pid}\"")))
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

enum Daemon {
    Running(DaemonClient, Vec<SessionInfo>),
    /// The process exists, but nothing proves or disproves that it is the daemon.
    Unresponsive(DaemonState),
    Absent,
}

async fn inspect(dir: &StateDir) -> Result<Daemon> {
    let Some(state) = dir.load()? else {
        return Ok(Daemon::Absent);
    };
    if !process_is_alive(state.pid) {
        return Ok(Daemon::Absent);
    }
    let client = DaemonClient::new(state)?;
    Ok(match client.probe().await {
        Probe::Ours(sessions) => Daemon::Running(client, sessions),
        Probe::NoAnswer => Daemon::Unresponsive(client.state),
        // A daemon that is still loading does not listen yet.
        Probe::NotOurs if dir.was_just_started() => Daemon::Unresponsive(client.state),
        Probe::NotOurs => Daemon::Absent,
    })
}

enum Probe {
    Ours(Vec<SessionInfo>),
    NotOurs,
    NoAnswer,
}

struct DaemonClient {
    http: reqwest::Client,
    state: DaemonState,
}

impl DaemonClient {
    fn new(state: DaemonState) -> Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(PROBE_TIMEOUT)
            .build()?;
        Ok(Self { http, state })
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.state.port)
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, self.url(path))
            .header("X-Secret-Key", &self.state.secret)
    }

    async fn is_healthy(&self) -> bool {
        self.http
            .get(self.url("/health"))
            .timeout(PROBE_TIMEOUT)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
    }

    async fn probe(&self) -> Probe {
        // A server that does not check the secret would accept ours too.
        let anonymous = self
            .http
            .get(self.url("/v1/sessions"))
            .timeout(PROBE_TIMEOUT)
            .send()
            .await;
        match anonymous {
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => {}
            Ok(_) => return Probe::NotOurs,
            Err(error) if error.is_connect() && !error.is_timeout() => return Probe::NotOurs,
            Err(_) => return Probe::NoAnswer,
        }

        let request = self
            .request(Method::GET, "/v1/sessions")
            .timeout(PROBE_TIMEOUT);
        match request.send().await {
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => Probe::NotOurs,
            Ok(response) if response.status().is_success() => match response.json().await {
                Ok(sessions) => Probe::Ours(sessions),
                Err(_) => Probe::NoAnswer,
            },
            _ => Probe::NoAnswer,
        }
    }

    async fn command(&self, session_id: &str, command: &Command) -> Result<CommandAccepted> {
        let path = format!("{}/commands", session_path(session_id));
        read_json(self.request(Method::POST, &path).json(command)).await
    }

    /// `None` when the daemon cannot be reached or is shutting down; an error when it refuses.
    async fn events(&self, session_id: &str, last_id: &str) -> Result<Option<Response>> {
        let path = format!("{}/events", session_path(session_id));
        let mut request = self
            .request(Method::GET, &path)
            .header("Accept", "text/event-stream");
        if !last_id.is_empty() {
            request = request.header("Last-Event-ID", last_id);
        }
        match request.send().await {
            Ok(response) if response.status() == StatusCode::CONFLICT => Ok(None),
            Ok(response) => check_status(response).await.map(Some),
            Err(_) => Ok(None),
        }
    }
}

fn session_path(session_id: &str) -> String {
    format!("/v1/sessions/{}", urlencoding::encode(session_id))
}

async fn read_json<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    let response = request.send().await.context("cannot reach the daemon")?;
    Ok(check_status(response).await?.json().await?)
}

async fn check_status(response: Response) -> Result<Response> {
    #[derive(Deserialize)]
    struct ErrorBody {
        error: String,
    }

    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    match response.json::<ErrorBody>().await {
        Ok(body) => bail!("{}", sanitize(&body.error)),
        Err(_) => bail!("the daemon answered {status}"),
    }
}

#[derive(Debug, PartialEq)]
struct SseEvent {
    /// Position to resume from after this event; empty when the server sent none.
    id: String,
    data: String,
}

/// Incremental parser for `text/event-stream`. The event name is not kept: the daemon repeats
/// it as `type` in the data.
struct SseParser {
    line: Vec<u8>,
    after_cr: bool,
    at_start: bool,
    id: String,
    data: String,
}

impl SseParser {
    fn new(last_id: String) -> Self {
        Self {
            line: Vec::new(),
            after_cr: false,
            at_start: true,
            id: last_id,
            data: String::new(),
        }
    }

    fn push(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        let mut events = Vec::new();
        for &byte in chunk {
            let after_cr = std::mem::replace(&mut self.after_cr, byte == b'\r');
            match byte {
                b'\n' if after_cr => {}
                b'\n' | b'\r' => events.extend(self.end_line()),
                _ => self.line.push(byte),
            }
        }
        events
    }

    fn end_line(&mut self) -> Option<SseEvent> {
        let bytes = std::mem::take(&mut self.line);
        let text = String::from_utf8_lossy(&bytes);
        let mut line = text.as_ref();
        if std::mem::replace(&mut self.at_start, false) {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }

        if line.is_empty() {
            let mut data = std::mem::take(&mut self.data);
            // Every data line added a newline; the last one is not part of the data.
            data.pop()?;
            return Some(SseEvent {
                id: self.id.clone(),
                data,
            });
        }

        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "data" => {
                self.data.push_str(value);
                self.data.push('\n');
            }
            "id" if !value.contains('\0') => self.id = value.to_string(),
            _ => {}
        }
        None
    }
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
    dir: StateDir,
    session_id: String,
    last_id: String,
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
    fn new(dir: StateDir, session_id: String, last_id: String, run_id: Option<String>) -> Self {
        Self {
            renderer: Renderer::new(io::stdout(), session_id.clone()),
            dir,
            session_id,
            last_id,
            run_id,
            run_seen: false,
            reconnected: false,
            outcome_deadline: None,
        }
    }
}

impl<W: Write> Follower<W> {
    async fn follow_until_interrupted(&mut self, events: Option<Response>) -> Result<FollowEnd> {
        let end = tokio::select! {
            end = self.follow(events) => Some(end),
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
        let after = if self.last_id.is_empty() {
            String::new()
        } else {
            format!(" --after {}", self.last_id)
        };
        eprintln!("Detached. An active run continues in the daemon.");
        eprintln!("  reattach: goose daemon attach {session}{after}");
        eprintln!("  cancel:   goose daemon cancel {session}");
        Ok(FollowEnd::Detached)
    }

    async fn follow(&mut self, mut events: Option<Response>) -> Result<FollowEnd> {
        let mut delay = MIN_RECONNECT_DELAY;
        loop {
            if let Some(mut response) = events.take() {
                let mut parser = SseParser::new(self.last_id.clone());
                loop {
                    let chunk = match self.outcome_deadline {
                        Some(deadline) => match timeout_at(deadline, response.chunk()).await {
                            Ok(chunk) => chunk,
                            Err(_) => return Ok(FollowEnd::RunLost),
                        },
                        None => response.chunk().await,
                    };
                    let Ok(Some(chunk)) = chunk else { break };
                    for SseEvent { id, data } in parser.push(&chunk) {
                        delay = MIN_RECONNECT_DELAY;
                        let event: Event =
                            serde_json::from_str(&data).context("invalid event from the daemon")?;
                        let end = self.handle(&event)?;
                        self.last_id = id;
                        if let Some(end) = end {
                            return Ok(end);
                        }
                    }
                }
                self.renderer
                    .notice("connection to the daemon lost, reconnecting")?;
            }
            self.reconnected = true;

            sleep(delay).await;
            delay = (delay * 2).min(MAX_RECONNECT_DELAY);
            // Read again each time: a restarted daemon has another port and secret.
            match inspect(&self.dir).await? {
                Daemon::Running(client, _) => {
                    events = client.events(&self.session_id, &self.last_id).await?;
                }
                Daemon::Unresponsive(_) => {}
                Daemon::Absent => return Ok(FollowEnd::DaemonGone),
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
fn quote(argument: &str) -> String {
    let argument = sanitize_line(argument);
    shlex::try_quote(&argument)
        .map(Cow::into_owned)
        .expect("control characters were removed")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(chunks: &[&[u8]]) -> Vec<SseEvent> {
        let mut parser = SseParser::new(String::new());
        chunks.iter().flat_map(|chunk| parser.push(chunk)).collect()
    }

    fn sse(id: &str, data: &str) -> SseEvent {
        SseEvent {
            id: id.to_string(),
            data: data.to_string(),
        }
    }

    #[test]
    fn sse_events_do_not_depend_on_chunk_boundaries() {
        let stream = "\u{feff}id: 7-1\r\nevent: message\r\ndata: grüße 🪿\r\n\r\n: ping\n\nid:7-2\ndata:a\ndata: b\n\n";
        let expected = [sse("7-1", "grüße 🪿"), sse("7-2", "a\nb")];

        assert_eq!(parse(&[stream.as_bytes()]), expected);
        for size in 1..8 {
            let chunks: Vec<&[u8]> = stream.as_bytes().chunks(size).collect();
            assert_eq!(parse(&chunks), expected, "chunks of {size} bytes");
        }
    }

    #[test]
    fn sse_line_endings_and_empty_data() {
        assert_eq!(
            parse(&[b"data: a\r\rdata: b\n\n"]),
            [sse("", "a"), sse("", "b")]
        );
        assert_eq!(parse(&[b"data\n\n"]), [sse("", "")]);
        assert_eq!(parse(&[b"data:  two spaces\n\n"]), [sse("", " two spaces")]);
        assert!(parse(&[b"event: message\n\n: comment\n\n"]).is_empty());
        assert!(parse(&[b"data: unfinished\n"]).is_empty());
    }

    #[test]
    fn sse_id_persists_until_it_is_replaced() {
        let mut parser = SseParser::new("1-4".to_string());
        assert_eq!(parser.push(b"data: a\n\n"), [sse("1-4", "a")]);
        assert_eq!(parser.push(b"id: 1-5\ndata: b\n\n"), [sse("1-5", "b")]);
        assert_eq!(parser.push(b"id: x\0y\ndata: c\n\n"), [sse("1-5", "c")]);
    }

    fn state(pid: u32, port: u16) -> DaemonState {
        DaemonState {
            pid,
            port,
            secret: "secret".to_string(),
            version: "1.2.3".to_string(),
        }
    }

    fn state_dir() -> (tempfile::TempDir, StateDir) {
        let temp = tempfile::tempdir().unwrap();
        let dir = StateDir(temp.path().to_path_buf());
        (temp, dir)
    }

    fn age_state(dir: &StateDir) {
        File::options()
            .write(true)
            .open(dir.state_path())
            .unwrap()
            .set_modified(std::time::SystemTime::now() - START_TIMEOUT * 2)
            .unwrap();
    }

    #[test]
    fn state_round_trips_and_is_private() {
        let (_temp, dir) = state_dir();
        assert!(dir.load().unwrap().is_none());

        dir.save(&state(1, 2)).unwrap();
        dir.save(&state(3, 4)).unwrap();
        assert!(dir.load().unwrap() == Some(state(3, 4)));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.state_path())
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        dir.remove().unwrap();
        dir.remove().unwrap();
        assert!(dir.load().unwrap().is_none());
    }

    async fn closed_port() -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn state_of_a_dead_process_is_stale_even_when_fresh() {
        let (_temp, dir) = state_dir();
        let mut child = std::process::Command::new("true").spawn().unwrap();
        child.wait().unwrap();
        dir.save(&state(child.id(), closed_port().await)).unwrap();
        assert!(matches!(inspect(&dir).await.unwrap(), Daemon::Absent));
    }

    #[tokio::test]
    async fn live_pid_that_does_not_listen_is_stale_after_the_start_timeout() {
        let (_temp, dir) = state_dir();
        dir.save(&state(std::process::id(), closed_port().await))
            .unwrap();
        assert!(matches!(
            inspect(&dir).await.unwrap(),
            Daemon::Unresponsive(_)
        ));

        age_state(&dir);
        assert!(matches!(inspect(&dir).await.unwrap(), Daemon::Absent));
    }

    async fn serve_sessions(required_secret: Option<&'static str>) -> u16 {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;

        let sessions = move |headers: HeaderMap| async move {
            let given = headers
                .get("X-Secret-Key")
                .and_then(|value| value.to_str().ok());
            if required_secret.is_some() && given != required_secret {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            axum::Json(Vec::<SessionInfo>::new()).into_response()
        };
        let router = axum::Router::new().route("/v1/sessions", axum::routing::get(sessions));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, router).await });
        port
    }

    #[tokio::test]
    async fn only_a_server_that_requires_our_secret_is_our_daemon() {
        let (_temp, dir) = state_dir();
        for (required_secret, is_ours) in [
            (Some("secret"), true),
            (Some("another secret"), false),
            (None, false),
        ] {
            let port = serve_sessions(required_secret).await;
            dir.save(&state(std::process::id(), port)).unwrap();
            age_state(&dir);
            let running = matches!(inspect(&dir).await.unwrap(), Daemon::Running(..));
            assert_eq!(running, is_ours, "server requiring {required_secret:?}");
        }
    }

    #[test]
    fn tail_returns_the_last_lines_across_blocks() {
        let (_temp, dir) = state_dir();
        let long = "x".repeat(50_000);
        std::fs::write(dir.log_path(), format!("first\n{long}\n{long}\nlast\n")).unwrap();
        assert_eq!(tail(&dir.log_path(), 1).unwrap(), "last");
        assert_eq!(tail(&dir.log_path(), 2).unwrap(), format!("{long}\nlast"));
        assert_eq!(tail(&dir.log_path(), 9).unwrap().lines().count(), 4);
    }

    fn follower(run_id: Option<&str>) -> Follower<Vec<u8>> {
        Follower {
            dir: StateDir(PathBuf::new()),
            session_id: "s1".to_string(),
            last_id: String::new(),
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
