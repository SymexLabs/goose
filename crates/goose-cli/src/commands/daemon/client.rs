//! Finds or starts the daemon and talks to it.

use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use futures::future::BoxFuture;
use goose::config::paths::Paths;
use goose::config::Config;
use goose::daemon::protocol::{
    Command, CommandAccepted, CreateSession, Event, SessionInfo, SessionSettings, UpdateSettings,
};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

use super::remote::{self, Remote, RemoteTarget};
use super::{sanitize, tail};
use crate::cli::{generate_serve_secret_key, GOOSE_SERVER_SECRET_KEY_ENV};

pub(super) const DEFAULT_PORT: u16 = 3284;
pub(super) const POLL_INTERVAL: Duration = Duration::from_millis(100);
const START_TIMEOUT: Duration = Duration::from_secs(20);
const LOCAL_TIMEOUT: Duration = Duration::from_secs(2);
const REMOTE_TIMEOUT: Duration = Duration::from_secs(10);
/// The daemon sends something at least every 15 seconds. A connection that went silent, for
/// instance while this machine slept, would otherwise never be noticed.
const READ_TIMEOUT: Duration = Duration::from_secs(45);
const MIN_RECONNECT_DELAY: Duration = Duration::from_millis(250);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(5);
const STARTUP_LOG_LINES: usize = 30;

pub(super) enum Launch {
    AlreadyRunning(DaemonClient, DaemonState),
    Started(DaemonClient, DaemonState),
}

pub(super) async fn launch(dir: &StateDir, port: u16) -> Result<Launch> {
    ensure_plain_http()?;
    std::fs::create_dir_all(&dir.0)
        .with_context(|| format!("cannot create {}", dir.0.display()))?;
    let _lock = dir.lock()?;

    match inspect(dir).await? {
        Daemon::Running(client, state) => return Ok(Launch::AlreadyRunning(client, state)),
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
        Ok(()) => wait_until_ready(dir, &state, &mut child).await,
        Err(error) => Err(error),
    };
    match started {
        Ok(client) => Ok(Launch::Started(client, state)),
        Err(error) => {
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
    }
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

async fn wait_until_ready(
    dir: &StateDir,
    state: &DaemonState,
    child: &mut Child,
) -> Result<DaemonClient> {
    let client = DaemonClient::local(dir, state)?;
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            bail!("The goose daemon exited during startup ({status})");
        }
        if client.is_healthy().await && matches!(client.probe().await, Probe::Ours) {
            return Ok(client);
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

pub(super) fn unresponsive_message(state: &DaemonState) -> String {
    format!(
        "The goose daemon (pid {}, port {}) does not answer. It may still be starting; if it stays like this, check `goose daemon logs` and end the process yourself.",
        state.pid, state.port
    )
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct DaemonState {
    pub(super) pid: u32,
    pub(super) port: u16,
    pub(super) secret: String,
    pub(super) version: String,
}

#[derive(Clone)]
pub(super) struct StateDir(PathBuf);

impl StateDir {
    pub(super) fn current() -> Self {
        Self(Paths::state_dir())
    }

    fn state_path(&self) -> PathBuf {
        self.0.join("daemon.json")
    }

    pub(super) fn log_path(&self) -> PathBuf {
        self.0.join("daemon.log")
    }

    /// Serializes everything that starts or stops a daemon or removes its state. The OS
    /// releases the lock when its holder dies.
    pub(super) fn lock(&self) -> Result<File> {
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

    pub(super) fn load(&self) -> Result<Option<DaemonState>> {
        read_json_file(self.state_path())
    }

    fn save(&self, state: &DaemonState) -> Result<()> {
        self.write_private(self.state_path(), state)
    }

    fn write_private(&self, path: PathBuf, value: &impl Serialize) -> Result<()> {
        // Temporary files are created with mode 0600, and the rename keeps it.
        let mut file = tempfile::NamedTempFile::new_in(&self.0)?;
        serde_json::to_writer_pretty(&mut file, value)?;
        file.persist(path)?;
        Ok(())
    }

    fn remote_path(&self) -> PathBuf {
        self.0.join("daemon-remote.json")
    }

    /// The daemon on another machine that this one is connected to.
    pub(super) fn remote(&self) -> Result<Option<RemoteTarget>> {
        read_json_file(self.remote_path())
    }

    pub(super) fn set_remote(&self, target: &RemoteTarget) -> Result<()> {
        std::fs::create_dir_all(&self.0)
            .with_context(|| format!("cannot create {}", self.0.display()))?;
        self.write_private(self.remote_path(), target)
    }

    pub(super) fn clear_remote(&self) -> Result<()> {
        remove_if_present(self.remote_path())
    }

    pub(super) fn remove(&self) -> Result<()> {
        remove_if_present(self.state_path())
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

fn read_json_file<T: DeserializeOwned>(path: PathBuf) -> Result<Option<T>> {
    let json = match std::fs::read(&path) {
        Ok(json) => json,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("cannot read {}", path.display())),
    };
    serde_json::from_slice(&json)
        .map(Some)
        .with_context(|| format!("{} is damaged", path.display()))
}

fn remove_if_present(path: PathBuf) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

#[cfg(unix)]
pub(super) fn process_is_alive(pid: u32) -> bool {
    // SAFETY: signal 0 only checks that the process exists and may be signalled.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(windows)]
pub(super) fn process_is_alive(pid: u32) -> bool {
    std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).contains(&format!("\"{pid}\"")))
}

pub(super) enum Daemon {
    Running(DaemonClient, DaemonState),
    /// The process exists, but nothing proves or disproves that it is the daemon.
    Unresponsive(DaemonState),
    Absent,
}

pub(super) async fn inspect(dir: &StateDir) -> Result<Daemon> {
    let Some(state) = dir.load()? else {
        return Ok(Daemon::Absent);
    };
    if !process_is_alive(state.pid) {
        return Ok(Daemon::Absent);
    }
    let client = DaemonClient::local(dir, &state)?;
    Ok(match client.probe().await {
        Probe::Ours => Daemon::Running(client, state),
        Probe::NoAnswer => Daemon::Unresponsive(state),
        // A daemon that is still loading does not listen yet.
        Probe::NotOurs if dir.was_just_started() => Daemon::Unresponsive(state),
        Probe::NotOurs => Daemon::Absent,
    })
}

pub(super) enum Probe {
    Ours,
    NotOurs,
    NoAnswer,
}

#[derive(Clone)]
pub struct DaemonClient {
    http: reqwest::Client,
    base_url: String,
    secret: String,
    /// Unknown for a daemon reached by its URL.
    version: Option<String>,
    timeout: Duration,
    origin: Origin,
}

/// Where to look for the daemon again after losing it.
#[derive(Clone)]
enum Origin {
    Local(StateDir),
    Remote(Arc<Remote>),
}

impl DaemonClient {
    fn local(dir: &StateDir, state: &DaemonState) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .no_proxy()
                .connect_timeout(LOCAL_TIMEOUT)
                .read_timeout(READ_TIMEOUT)
                .build()?,
            base_url: format!("http://127.0.0.1:{}", state.port),
            secret: state.secret.clone(),
            version: Some(state.version.clone()),
            timeout: LOCAL_TIMEOUT,
            origin: Origin::Local(dir.clone()),
        })
    }

    pub(super) fn remote(
        remote: Remote,
        base_url: String,
        secret: String,
        version: Option<String>,
    ) -> Result<Self> {
        let mut http = reqwest::Client::builder()
            .connect_timeout(REMOTE_TIMEOUT)
            .read_timeout(READ_TIMEOUT);
        if remote.uses_tunnel() {
            http = http.no_proxy();
        }
        Ok(Self {
            http: http.build()?,
            base_url,
            secret,
            version,
            timeout: REMOTE_TIMEOUT,
            origin: Origin::Remote(Arc::new(remote)),
        })
    }

    /// The daemon this machine is connected to, or else its own, started if necessary.
    pub async fn ensure_running() -> Result<Self> {
        let dir = StateDir::current();
        if let Some(target) = dir.remote()? {
            return remote::open(&target).await;
        }
        if let Daemon::Running(client, _) = inspect(&dir).await? {
            return Ok(client);
        }
        match launch(&dir, DEFAULT_PORT).await? {
            Launch::AlreadyRunning(client, _) | Launch::Started(client, _) => Ok(client),
        }
    }

    /// The name of the other machine, when the daemon is not on this one.
    pub fn remote_name(&self) -> Option<String> {
        match &self.origin {
            Origin::Local(_) => None,
            Origin::Remote(remote) => Some(remote.target.to_string()),
        }
    }

    /// The directory for a new session. Paths of this machine mean nothing to another one, so
    /// there the default is the home directory.
    pub fn working_dir(&self, requested: Option<PathBuf>) -> Result<PathBuf> {
        Ok(match (&self.origin, requested) {
            (Origin::Local(_), None) => std::env::current_dir()?,
            (Origin::Local(_), Some(dir)) => std::path::absolute(dir)?,
            (Origin::Remote(_), None) => PathBuf::from("~"),
            (Origin::Remote(_), Some(dir)) => dir,
        })
    }

    /// What to tell the user when the daemon is not of this program's version.
    pub fn version_notice(&self) -> Option<String> {
        let version = env!("CARGO_PKG_VERSION");
        let running = self
            .version
            .as_ref()
            .filter(|running| *running != version)?;
        Some(match self.remote_name() {
            Some(name) => format!(
                "goose on {name} is version {running}, and this one is {version}. Update the older one if something does not work."
            ),
            None => format!(
                "The goose daemon runs version {running}; restart it with `goose daemon stop` and `goose daemon start` to use {version}."
            ),
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    pub(super) fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, self.url(path))
            .header("X-Secret-Key", &self.secret)
    }

    async fn is_healthy(&self) -> bool {
        self.http
            .get(self.url("/health"))
            .timeout(self.timeout)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
    }

    pub(super) async fn probe(&self) -> Probe {
        // A server that does not check the secret would accept ours too.
        let anonymous = self
            .http
            .get(self.url("/v1/sessions"))
            .timeout(self.timeout)
            .send()
            .await;
        match anonymous {
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => {}
            Ok(_) => return Probe::NotOurs,
            Err(error) if error.is_connect() && !error.is_timeout() => return Probe::NotOurs,
            Err(_) => return Probe::NoAnswer,
        }

        // No handler answers this method, so a slow or broken session store cannot fail it,
        // but the secret is checked first.
        let request = self
            .request(Method::PUT, "/v1/sessions")
            .timeout(self.timeout);
        match request.send().await {
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => Probe::NotOurs,
            Ok(_) => Probe::Ours,
            Err(_) => Probe::NoAnswer,
        }
    }

    pub(super) async fn sessions(&self) -> Result<Vec<SessionInfo>> {
        read_json(
            self.request(Method::GET, "/v1/sessions")
                .timeout(self.timeout),
        )
        .await
    }

    /// The sessions saved on the daemon's machine, latest first.
    pub async fn stored_sessions(&self) -> Result<Vec<SessionInfo>> {
        read_json(self.request(Method::GET, "/v1/sessions?stored=true")).await
    }

    /// The session with that id or name, or the latest one.
    pub async fn find_session(
        &self,
        session_id: Option<&str>,
        name: Option<&str>,
    ) -> Result<SessionInfo> {
        if let Some(session_id) = session_id {
            return self.session(session_id).await;
        }
        self.stored_sessions()
            .await?
            .into_iter()
            .find(|session| name.is_none_or(|name| session.name == name))
            .ok_or_else(|| match name {
                Some(name) => anyhow::anyhow!("No session named '{name}' found"),
                None => anyhow::anyhow!("No sessions to resume"),
            })
    }

    pub async fn create_session(&self, request: &CreateSession) -> Result<SessionInfo> {
        read_json(self.request(Method::POST, "/v1/sessions").json(request)).await
    }

    pub async fn session(&self, session_id: &str) -> Result<SessionInfo> {
        read_json(self.request(Method::GET, &session_path(session_id))).await
    }

    pub async fn settings(&self, session_id: &str) -> Result<SessionSettings> {
        let path = format!("{}/settings", session_path(session_id));
        read_json(self.request(Method::GET, &path)).await
    }

    pub async fn update_settings(
        &self,
        session_id: &str,
        update: &UpdateSettings,
    ) -> Result<SessionSettings> {
        let path = format!("{}/settings", session_path(session_id));
        read_json(self.request(Method::PATCH, &path).json(update)).await
    }

    pub async fn command(&self, session_id: &str, command: &Command) -> Result<CommandAccepted> {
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

/// The daemon's answer to a request it did not carry out.
#[derive(Debug)]
struct Refused {
    status: StatusCode,
    message: String,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Refused {}

/// Whether the daemon refused because of what the session is doing right now.
pub fn is_conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Refused>()
        .is_some_and(|refused| refused.status == StatusCode::CONFLICT)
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
    let message = match response.json::<ErrorBody>().await {
        Ok(body) => sanitize(&body.error),
        Err(_) => format!("the daemon answered {status}"),
    };
    Err(Refused { status, message }.into())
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

pub enum Received {
    Event(Box<Event>),
    /// The connection broke. The next call to [`EventSource::next`] reconnects.
    Disconnected,
    Reconnected,
    DaemonGone,
}

enum Connection {
    Open {
        response: Response,
        parser: SseParser,
    },
    /// Kept between calls, so an attempt that takes long is not started over each time a
    /// caller stops waiting for it.
    Lost(BoxFuture<'static, Result<Attempt>>),
}

enum Attempt {
    Connected(DaemonClient, Box<Response>),
    Failed,
    DaemonGone,
}

/// A session's events across reconnects.
pub struct EventSource {
    client: DaemonClient,
    session_id: String,
    /// Position of the last event returned; empty before the first.
    last_id: String,
    connection: Connection,
    unread: VecDeque<SseEvent>,
    delay: Duration,
}

impl EventSource {
    /// Subscribes to what follows `last_id`, or to everything available when it is empty.
    pub async fn connect(
        client: DaemonClient,
        session_id: String,
        last_id: String,
    ) -> Result<Self> {
        let response = client.events(&session_id, &last_id).await?;
        let mut delay = MIN_RECONNECT_DELAY;
        let connection = match response {
            Some(response) => Connection::Open {
                response,
                parser: SseParser::new(last_id.clone()),
            },
            None => reconnect(&client, &session_id, &last_id, &mut delay),
        };
        Ok(Self {
            client,
            session_id,
            last_id,
            connection,
            unread: VecDeque::new(),
            delay,
        })
    }

    /// For the daemon as it was last reached: a restarted one has another port and secret.
    pub fn client(&self) -> &DaemonClient {
        &self.client
    }

    pub fn last_id(&self) -> &str {
        &self.last_id
    }

    /// Nothing is lost when the returned future is dropped before it is ready.
    pub async fn next(&mut self) -> Result<Received> {
        loop {
            if let Some(SseEvent { id, data }) = self.unread.pop_front() {
                let event = serde_json::from_str(&data).context("invalid event from the daemon")?;
                self.last_id = id;
                self.delay = MIN_RECONNECT_DELAY;
                return Ok(Received::Event(Box::new(event)));
            }

            let attempt = match &mut self.connection {
                Connection::Open { response, parser } => match response.chunk().await {
                    Ok(Some(chunk)) => {
                        self.unread.extend(parser.push(&chunk));
                        continue;
                    }
                    Ok(None) | Err(_) => {
                        self.reconnect();
                        return Ok(Received::Disconnected);
                    }
                },
                Connection::Lost(attempt) => attempt.await,
            };
            match attempt {
                Ok(Attempt::Connected(client, response)) => {
                    self.client = client;
                    self.connection = Connection::Open {
                        response: *response,
                        parser: SseParser::new(self.last_id.clone()),
                    };
                    return Ok(Received::Reconnected);
                }
                Ok(Attempt::Failed) => self.reconnect(),
                // A finished attempt must not be polled again.
                Ok(Attempt::DaemonGone) => {
                    self.reconnect();
                    return Ok(Received::DaemonGone);
                }
                Err(error) => {
                    self.reconnect();
                    return Err(error);
                }
            }
        }
    }

    fn reconnect(&mut self) {
        self.connection = reconnect(
            &self.client,
            &self.session_id,
            &self.last_id,
            &mut self.delay,
        );
    }
}

fn reconnect(
    client: &DaemonClient,
    session_id: &str,
    last_id: &str,
    delay: &mut Duration,
) -> Connection {
    let wait = *delay;
    *delay = (wait * 2).min(MAX_RECONNECT_DELAY);
    let client = client.clone();
    let session_id = session_id.to_string();
    let last_id = last_id.to_string();
    Connection::Lost(Box::pin(async move {
        sleep(wait).await;
        let client = match &client.origin {
            // Read again each time: a restarted daemon has another port and secret.
            Origin::Local(dir) => match inspect(dir).await? {
                Daemon::Running(client, _) => client,
                Daemon::Unresponsive(_) => return Ok(Attempt::Failed),
                Daemon::Absent => return Ok(Attempt::DaemonGone),
            },
            Origin::Remote(remote) => match client.probe().await {
                Probe::Ours => client,
                _ => match remote::reopen(&remote.target).await? {
                    remote::Reopened::Client(client) => client,
                    remote::Reopened::Unreachable => return Ok(Attempt::Failed),
                    remote::Reopened::DaemonGone => return Ok(Attempt::DaemonGone),
                },
            },
        };
        Ok(match client.events(&session_id, &last_id).await? {
            Some(response) => Attempt::Connected(client, Box::new(response)),
            None => Attempt::Failed,
        })
    }))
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
        use axum::extract::Request;
        use axum::middleware::{from_fn, Next};
        use axum::response::IntoResponse;

        let check_secret = move |request: Request, next: Next| async move {
            let given = request
                .headers()
                .get("X-Secret-Key")
                .and_then(|value| value.to_str().ok());
            if required_secret.is_some() && given != required_secret {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            next.run(request).await
        };
        let broken_store = || async { StatusCode::INTERNAL_SERVER_ERROR };
        let router = axum::Router::new()
            .route("/v1/sessions", axum::routing::get(broken_store))
            .layer(from_fn(check_secret));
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

    #[tokio::test]
    async fn an_abandoned_next_loses_nothing() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (_temp, dir) = state_dir();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let client = DaemonClient::local(&dir, &state(std::process::id(), port)).unwrap();

        let connecting = tokio::spawn(EventSource::connect(
            client,
            "s1".to_string(),
            String::new(),
        ));
        let (mut server, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(server.read_u8().await.unwrap());
        }
        let events = "id: 7-1\ndata: {\"type\":\"run_started\",\"run_id\":\"r1\",\"prompt\":\"grüße\"}\n\n\
                      id: 7-2\ndata: {\"type\":\"usage\",\"input_tokens\":1,\"output_tokens\":2}\n\n";
        let (first, rest) = events.as_bytes().split_at(events.find('ü').unwrap() + 1);
        server
            .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        server.write_all(first).await.unwrap();

        let mut source = connecting.await.unwrap().unwrap();
        for _ in 0..3 {
            let abandoned = tokio::time::timeout(Duration::from_millis(30), source.next()).await;
            assert!(abandoned.is_err());
        }
        assert_eq!(source.last_id(), "");

        server.write_all(rest).await.unwrap();
        let Received::Event(event) = source.next().await.unwrap() else {
            panic!("expected the split event");
        };
        assert!(matches!(*event, Event::RunStarted { prompt, .. } if prompt == "grüße"));
        assert_eq!(source.last_id(), "7-1");
        let Received::Event(event) = source.next().await.unwrap() else {
            panic!("expected the event after it");
        };
        assert!(matches!(*event, Event::Usage { .. }));
        assert_eq!(source.last_id(), "7-2");

        drop(server);
        assert!(matches!(
            source.next().await.unwrap(),
            Received::Disconnected
        ));
        for _ in 0..3 {
            let abandoned = tokio::time::timeout(Duration::from_millis(10), source.next()).await;
            assert!(abandoned.is_err());
        }
        assert!(matches!(source.next().await.unwrap(), Received::DaemonGone));
    }
}
