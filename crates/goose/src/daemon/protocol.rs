use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use rmcp::model::ElicitationAction;
use serde::{Deserialize, Serialize};

use crate::config::GooseMode;
use crate::conversation::message::Message;
use crate::conversation::Conversation;
use crate::permission::Permission;

/// Position of an event in a session's buffer. `epoch` changes when the buffer is created
/// anew, so a position from before a daemon restart is never mistaken for a current one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventId {
    pub epoch: u64,
    pub seq: u64,
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.epoch, self.seq)
    }
}

impl FromStr for EventId {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (epoch, seq) = value
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!("invalid event id '{value}'"))?;
        Ok(Self {
            epoch: epoch.parse()?,
            seq: seq.parse()?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct SessionEvent {
    pub id: EventId,
    pub event: Event,
}

/// The JSON `data` of an SSE event; `type` is also its SSE event name.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    RunStarted {
        run_id: String,
        prompt: String,
    },
    /// A streamed delta or a complete message, as the agent loop emits it. Approval requests
    /// are messages with an `actionRequired` block.
    Message {
        message: Message,
    },
    HistoryReplaced {
        conversation: Conversation,
    },
    Usage {
        input_tokens: Option<i64>,
        output_tokens: Option<i64>,
    },
    RunFinished {
        run_id: String,
        outcome: RunOutcome,
    },
    /// The requested position is no longer available. The client drops what it has, shows
    /// `conversation`, and continues with the events that follow.
    Reset {
        conversation: Conversation,
        active_run_id: Option<String>,
    },
}

impl Event {
    pub fn name(&self) -> &'static str {
        match self {
            Event::RunStarted { .. } => "run_started",
            Event::Message { .. } => "message",
            Event::HistoryReplaced { .. } => "history_replaced",
            Event::Usage { .. } => "usage",
            Event::RunFinished { .. } => "run_finished",
            Event::Reset { .. } => "reset",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RunOutcome {
    Completed,
    Cancelled,
    Failed { error: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSession {
    pub working_dir: PathBuf,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub name: String,
    pub working_dir: PathBuf,
    pub active_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    Start {
        prompt: String,
    },
    /// Stops the session's run and its subagents. `run_id` guards against stopping a newer one.
    Cancel {
        run_id: String,
    },
    /// Adds guidance to the running turn, read at the agent's next step.
    ///
    /// `message_id` is chosen by the client. The `Message` event with that id tells it that the
    /// agent has read the text; without one when the run finishes, it was not read.
    Steer {
        run_id: String,
        message_id: String,
        text: String,
    },
    Confirm {
        request_id: String,
        permission: Permission,
    },
    /// Answers the form of an elicitation request.
    Answer {
        request_id: String,
        action: ElicitationAction,
        data: serde_json::Value,
    },
}

/// What a client shows about a session besides its events.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSettings {
    pub provider: String,
    pub model: String,
    pub mode: GooseMode,
    pub context_used: usize,
    pub context_limit: usize,
}

/// Changes only what is set. Refused while the session has an active run.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateSettings {
    pub mode: Option<GooseMode>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandAccepted {
    pub run_id: String,
}

#[derive(Debug)]
pub enum DaemonError {
    NotFound(String),
    Invalid(String),
    Conflict(String),
    Internal(anyhow::Error),
}

impl fmt::Display for DaemonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DaemonError::NotFound(message)
            | DaemonError::Invalid(message)
            | DaemonError::Conflict(message) => f.write_str(message),
            DaemonError::Internal(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for DaemonError {}

impl From<anyhow::Error> for DaemonError {
    fn from(error: anyhow::Error) -> Self {
        DaemonError::Internal(error)
    }
}
