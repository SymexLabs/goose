use crossterm::style::Stylize;
use goose::conversation::message::{Message, MessageContent, SystemNotificationType};
use serde::Deserialize;
use std::time::{Duration, Instant};

use super::text::{accent, dim, plain, warning, Line};

const MAX_ROWS: usize = 5;

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Running,
    Waiting,
    Finished,
}

#[derive(Deserialize)]
struct Update {
    id: String,
    name: String,
    state: State,
    activity: String,
    background: bool,
    /// The forwarded approval or question that a waiting agent needs an answer to.
    request_id: Option<String>,
}

struct Agent {
    latest: Update,
    started: Instant,
}

/// The subagents running in the current turn, in the order they started.
#[derive(Default)]
pub struct Agents {
    running: Vec<Agent>,
}

impl Agents {
    /// Returns whether `message` was a progress notice, which is not part of the transcript.
    pub fn track(&mut self, message: &Message) -> bool {
        let Some(update) = progress(message) else {
            return false;
        };
        let known = self
            .running
            .iter()
            .position(|agent| agent.latest.id == update.id);
        match (known, update.state) {
            (Some(index), State::Finished) => {
                self.running.remove(index);
            }
            (None, State::Finished) => {}
            (Some(index), _) => self.running[index].latest = update,
            (None, _) => self.running.push(Agent {
                latest: update,
                started: Instant::now(),
            }),
        }
        true
    }

    /// The name of the agent that waits for an answer to `request_id`.
    pub fn asking(&self, request_id: &str) -> Option<&str> {
        self.running
            .iter()
            .map(|agent| &agent.latest)
            .find(|agent| agent.request_id.as_deref() == Some(request_id))
            .map(|agent| agent.name.as_str())
    }

    /// The agent only reports its next step, which can be long after the answer.
    pub fn answered(&mut self, request_id: &str) {
        for agent in &mut self.running {
            if agent.latest.request_id.as_deref() == Some(request_id) {
                agent.latest.state = State::Running;
                agent.latest.activity = "Running…".to_string();
                agent.latest.request_id = None;
            }
        }
    }

    pub fn clear(&mut self) {
        self.running.clear();
    }

    /// Like every cell, starts with a blank row.
    pub fn rows(&self, width: usize) -> Vec<Line> {
        let count = self.running.len();
        if count == 0 {
            return Vec::new();
        }
        let noun = if count == 1 { "agent" } else { "agents" };
        let mut rows = vec![
            Line::default(),
            Line::new("⏺ ", accent())
                .span(format!("{count} {noun} running"), plain().bold())
                .truncate(width),
        ];
        for (index, agent) in self.running.iter().take(MAX_ROWS).enumerate() {
            let branch = if index + 1 == count { "└" } else { "├" };
            rows.push(agent.row(branch, width));
        }
        if count > MAX_ROWS {
            let more = format!("  └ +{} more", count - MAX_ROWS);
            rows.push(Line::new(more, dim()).truncate(width));
        }
        rows
    }
}

impl Agent {
    fn row(&self, branch: &str, width: usize) -> Line {
        let mut row = Line::new(format!("  {branch} "), dim())
            .span(&self.latest.name, plain())
            .span("  ", plain());
        let mut end = Line::new(format!(" · {}", elapsed(self.started.elapsed())), dim());
        if self.latest.background {
            end.push(" (background)", dim());
        }
        let activity = match self.latest.state {
            State::Waiting => Line::new("needs approval", warning()),
            _ => Line::new(&self.latest.activity, dim()),
        };
        let room = width.saturating_sub(row.width() + end.width());
        row.spans.extend(activity.truncate(room).spans);
        row.spans.extend(end.spans);
        row.truncate(width)
    }
}

fn elapsed(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds < 60 {
        format!("{seconds}s")
    } else {
        format!("{}m {:02}s", seconds / 60, seconds % 60)
    }
}

fn progress(message: &Message) -> Option<Update> {
    let [MessageContent::SystemNotification(notification)] = message.content.as_slice() else {
        return None;
    };
    if notification.notification_type != SystemNotificationType::ProgressMessage {
        return None;
    }
    Update::deserialize(notification.data.as_ref()?.get("subagent")?).ok()
}

/// The id of the subagent that sent a progress notice, and the request it waits for.
#[cfg(feature = "acp-http")]
pub fn waiting(message: &Message) -> Option<(String, Option<String>)> {
    let update = progress(message)?;
    Some((update.id, update.request_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn notice(subagent: Value) -> Message {
        Message::assistant().with_system_notification_with_data(
            SystemNotificationType::ProgressMessage,
            "progress",
            json!({ "subagent": subagent }),
        )
    }

    fn update(name: &str, state: &str, activity: &str) -> Message {
        notice(json!({
            "id": format!("id-{name}"),
            "name": name,
            "state": state,
            "activity": activity,
            "background": false,
        }))
    }

    fn waiting(name: &str, request_id: &str) -> Message {
        notice(json!({
            "id": format!("id-{name}"),
            "name": name,
            "state": "waiting",
            "activity": "Shell",
            "background": true,
            "request_id": request_id,
        }))
    }

    fn text(rows: &[Line]) -> Vec<String> {
        rows.iter().map(Line::text).collect()
    }

    #[test]
    fn rows_follow_the_latest_update_in_start_order() {
        let mut agents = Agents::default();
        assert!(agents.track(&update("docs", "running", "Starting")));
        assert!(agents.track(&waiting("api", "r1")));
        assert!(agents.track(&update("docs", "running", "Shell(cargo test)")));
        assert_eq!(
            text(&agents.rows(80)),
            [
                "",
                "⏺ 2 agents running",
                "  ├ docs  Shell(cargo test) · 0s",
                "  └ api  needs approval · 0s (background)",
            ]
        );

        assert!(agents.track(&update("docs", "finished", "")));
        assert_eq!(text(&agents.rows(80))[1], "⏺ 1 agent running");
        assert!(agents.track(&update("api", "finished", "")));
        assert!(agents.rows(80).is_empty());
    }

    #[test]
    fn many_agents_overflow_and_fit_a_narrow_width() {
        let mut agents = Agents::default();
        for index in 0..7 {
            let name = format!("agent-{index}-日本語日本語日本語");
            agents.track(&update(&name, "running", "Shell(a very long command)"));
        }
        agents.track(&update("x", "running", "Shell(a very long command)"));
        for width in [1, 20, 80] {
            let rows = agents.rows(width);
            assert_eq!(rows.len(), 2 + MAX_ROWS + 1);
            for row in rows {
                assert!(row.width() <= width, "{:?}", row.text());
            }
        }
        assert_eq!(text(&agents.rows(20)).last().unwrap(), "  └ +3 more");
    }

    #[test]
    fn long_activity_leaves_room_for_the_elapsed_time() {
        let mut agents = Agents::default();
        agents.track(&update("docs", "running", "Shell(cargo test)"));
        assert_eq!(text(&agents.rows(20))[2], "  └ docs  Shel… · 0s");
    }

    #[test]
    fn requests_belong_to_the_agent_that_waits_for_them() {
        let mut agents = Agents::default();
        agents.track(&waiting("docs", "r1"));
        agents.track(&waiting("api", "r2"));
        assert_eq!(agents.asking("r1"), Some("docs"));
        assert_eq!(agents.asking("r2"), Some("api"));
        assert_eq!(agents.asking("from-main"), None);

        agents.track(&update("docs", "running", "Shell"));
        assert_eq!(agents.asking("r1"), None);
    }

    #[test]
    fn other_progress_stays_in_the_transcript() {
        let loading = Message::assistant()
            .with_system_notification(SystemNotificationType::ProgressMessage, "Loading...");
        assert!(!Agents::default().track(&loading));
    }
}
