//! Reaches the daemon of another machine: through an SSH tunnel, or by its URL.

use std::fmt;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tokio::time::sleep;

use super::client::{DaemonClient, DaemonState, Probe, StateDir, POLL_INTERVAL};
use super::sanitize;

const SECRET_ENV: &str = "GOOSE_DAEMON_SECRET";
const TUNNEL_TIMEOUT: Duration = Duration::from_secs(20);
/// What `ssh` exits with when it fails itself, instead of the remote command.
const SSH_FAILED: i32 = 255;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum RemoteTarget {
    Ssh { destination: String },
    Url { url: String, secret: String },
}

impl fmt::Display for RemoteTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            RemoteTarget::Ssh { destination } => destination,
            RemoteTarget::Url { url, .. } => url,
        })
    }
}

pub(super) struct Remote {
    pub(super) target: RemoteTarget,
    /// Closes when dropped.
    tunnel: Option<Child>,
}

impl Remote {
    pub(super) fn uses_tunnel(&self) -> bool {
        self.tunnel.is_some()
    }
}

pub(super) async fn connect(dir: &StateDir, target: &str) -> Result<()> {
    let target = parse_target(target, || {
        if let Ok(secret) = std::env::var(SECRET_ENV) {
            return Ok(secret);
        }
        Ok(cliclack::password("Secret key of the server").interact()?)
    })?;
    if let RemoteTarget::Url { url, .. } = &target {
        if url.starts_with("http://") {
            eprintln!("Warning: without https, others on the network can read the secret and everything goose does.");
        }
    }
    println!("Connecting to {target}…");
    let client = open(&target).await?;
    dir.set_remote(&target)?;
    println!("Connected. goose on this machine now uses the daemon on {target}.");
    if let Some(notice) = client.version_notice() {
        println!("{notice}");
    }
    println!("  open a session:  goose session --daemon --dir <path on that machine>");
    println!("  continue one:    goose session --daemon --resume");
    println!("  run a task:      goose daemon run --detach \"<prompt>\"");
    println!("  go back:         goose daemon disconnect");
    Ok(())
}

pub(super) fn disconnect(dir: &StateDir) -> Result<()> {
    match dir.remote()? {
        Some(target) => {
            dir.clear_remote()?;
            println!("Disconnected from {target}. Its daemon keeps running.");
        }
        None => println!("Not connected to another machine."),
    }
    Ok(())
}

fn parse_target(target: &str, ask_secret: impl FnOnce() -> Result<String>) -> Result<RemoteTarget> {
    if target.starts_with("http://") || target.starts_with("https://") {
        let url = url::Url::parse(target).with_context(|| format!("invalid URL '{target}'"))?;
        let secret = ask_secret()?.trim().to_string();
        if secret.is_empty() {
            bail!("The secret key is empty");
        }
        return Ok(RemoteTarget::Url {
            url: url.as_str().trim_end_matches('/').to_string(),
            secret,
        });
    }
    // `ssh` would take it for an option.
    if target.is_empty() || target.starts_with('-') || target.contains(char::is_whitespace) {
        bail!("'{target}' is neither an SSH destination like me@server nor a URL");
    }
    Ok(RemoteTarget::Ssh {
        destination: target.to_string(),
    })
}

/// Connects, starting the daemon over SSH if necessary. `ssh` may ask questions.
pub(super) async fn open(target: &RemoteTarget) -> Result<DaemonClient> {
    match target {
        RemoteTarget::Url { url, secret } => {
            let client = url_client(target, url, secret)?;
            match client.probe().await {
                Probe::Ours => Ok(client),
                Probe::NotOurs => {
                    bail!("{url} is not a goose daemon that accepts this secret key")
                }
                Probe::NoAnswer => bail!("{url} does not answer"),
            }
        }
        RemoteTarget::Ssh { destination } => {
            let output = remote_goose(destination, "daemon connection --start", &[])
                .stdin(Stdio::inherit())
                .output()
                .await
                .context("cannot run ssh")?;
            let reason = sanitize(String::from_utf8_lossy(&output.stderr).trim());
            match output.status.code() {
                Some(0) => {}
                Some(SSH_FAILED) => bail!("cannot connect to {destination} with ssh: {reason}"),
                Some(127) => bail!(
                    "goose is not installed on {destination}, or not in its PATH or ~/.local/bin"
                ),
                // The exit code clap uses for a command it does not know.
                Some(2) => bail!("goose on {destination} is too old for this; update it"),
                _ => bail!("cannot start the goose daemon on {destination}:\n{reason}"),
            }
            open_tunnel(target, destination, &parse_connection(&output.stdout)?).await
        }
    }
}

pub(super) enum Reopened {
    Client(DaemonClient),
    Unreachable,
    DaemonGone,
}

/// Connects again without asking anything or starting a daemon that somebody stopped.
pub(super) async fn reopen(target: &RemoteTarget) -> Result<Reopened> {
    let RemoteTarget::Ssh { destination } = target else {
        // The client for a URL is as good as a new one.
        return Ok(Reopened::Unreachable);
    };
    let output = remote_goose(destination, "daemon connection", &["-o", "BatchMode=yes"])
        .stdin(Stdio::null())
        .output()
        .await?;
    match output.status.code() {
        Some(0) => {}
        Some(SSH_FAILED) | None => return Ok(Reopened::Unreachable),
        Some(_) => return Ok(Reopened::DaemonGone),
    }
    let state = parse_connection(&output.stdout)?;
    Ok(match open_tunnel(target, destination, &state).await {
        Ok(client) => Reopened::Client(client),
        Err(_) => Reopened::Unreachable,
    })
}

fn url_client(target: &RemoteTarget, url: &str, secret: &str) -> Result<DaemonClient> {
    let remote = Remote {
        target: target.clone(),
        tunnel: None,
    };
    DaemonClient::remote(remote, url.to_string(), secret.to_string(), None)
}

/// `arguments` must not need quoting. The login shell of the other machine may be any, and
/// does not read the profile that puts `~/.local/bin` in the PATH.
fn remote_goose(destination: &str, arguments: &str, options: &[&str]) -> Command {
    let mut command = Command::new("ssh");
    command
        .args(["-T", "-o", "ConnectTimeout=10"])
        .args(options)
        .arg(destination)
        .arg(format!(
            "sh -c 'PATH=\"$HOME/.local/bin:$PATH\"; export PATH; exec goose {arguments}'"
        ))
        .kill_on_drop(true);
    command
}

/// Shells may print greetings before it.
fn parse_connection(output: &[u8]) -> Result<DaemonState> {
    String::from_utf8_lossy(output)
        .lines()
        .rev()
        .find(|line| line.starts_with('{'))
        .and_then(|line| serde_json::from_str(line).ok())
        .context("goose on the other machine gave an unexpected answer; is it up to date?")
}

async fn open_tunnel(
    target: &RemoteTarget,
    destination: &str,
    state: &DaemonState,
) -> Result<DaemonClient> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let mut command = Command::new("ssh");
    command
        .args(["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"])
        .args(["-o", "ExitOnForwardFailure=yes"])
        .args([
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=3",
        ])
        .arg("-L")
        .arg(format!("127.0.0.1:{port}:127.0.0.1:{}", state.port))
        .arg(destination)
        // Ends when this process does, however that happens, and the tunnel with it.
        .arg("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Ctrl-c in the terminal is for goose, not for its tunnel.
    #[cfg(unix)]
    command.process_group(0);
    let mut tunnel = command.spawn().context("cannot run ssh")?;

    let base_url = format!("http://127.0.0.1:{port}");
    let deadline = Instant::now() + TUNNEL_TIMEOUT;
    loop {
        if tunnel.try_wait()?.is_some() {
            let mut reason = String::new();
            if let Some(stderr) = &mut tunnel.stderr {
                stderr.read_to_string(&mut reason).await?;
            }
            bail!(
                "cannot open an SSH tunnel to {destination}: {}. It needs an SSH key that works without a password (`ssh-copy-id {destination}`).",
                sanitize(reason.trim())
            );
        }
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            break;
        }
        if Instant::now() >= deadline {
            bail!("the SSH tunnel to {destination} did not open");
        }
        sleep(POLL_INTERVAL).await;
    }

    let remote = Remote {
        target: target.clone(),
        tunnel: Some(tunnel),
    };
    let client = DaemonClient::remote(
        remote,
        base_url,
        state.secret.clone(),
        Some(state.version.clone()),
    )?;
    match client.probe().await {
        Probe::Ours => Ok(client),
        _ => bail!("the goose daemon on {destination} does not answer through the SSH tunnel"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(target: &str) -> Result<RemoteTarget> {
        parse_target(target, || Ok(" key\n".to_string()))
    }

    #[test]
    fn targets_are_ssh_destinations_or_urls() {
        assert_eq!(
            parse("me@server").unwrap(),
            RemoteTarget::Ssh {
                destination: "me@server".to_string()
            }
        );
        assert_eq!(
            parse("https://goose.example:3284/").unwrap(),
            RemoteTarget::Url {
                url: "https://goose.example:3284".to_string(),
                secret: "key".to_string()
            }
        );
        assert!(parse_target("https://goose.example", || Ok(" ".to_string())).is_err());
    }

    #[test]
    fn a_target_cannot_be_an_ssh_option() {
        for target in ["", "-oProxyCommand=evil", "me@server rm"] {
            assert!(parse(target).is_err(), "{target}");
        }
    }

    #[test]
    fn greetings_before_the_connection_are_skipped() {
        let output = b"Welcome!\n{\"pid\":1,\"port\":2,\"secret\":\"s\",\"version\":\"1\"}\n";
        assert_eq!(parse_connection(output).unwrap().port, 2);
        assert!(parse_connection(b"Welcome!\n").is_err());
    }
}
