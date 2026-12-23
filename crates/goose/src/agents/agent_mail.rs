//! Messages between a main agent and the subagents it runs.
//!
//! Any agent may message one other agent of its team; only the main agent may message
//! everyone. The log is kept out of the main agent's conversation and lives as long as its
//! session is loaded.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use oi_kit_agent::subagent::SubagentUpdate;
use tokio::sync::{mpsc, Notify};

use crate::conversation::message::{Message, SystemNotificationType};
use crate::session::Session;

pub(crate) const MAIN_AGENT: &str = "main";
pub(crate) const EVERYONE: &str = "all";
pub(crate) const MAX_MESSAGES_PER_RUN: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MailEntry {
    pub(crate) id: usize,
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) text: String,
}

impl MailEntry {
    pub(crate) fn to_message(&self) -> Message {
        Message::user()
            .with_text(format!(
                "Message from agent \"{}\" (not from the user):\n\n{}",
                self.from, self.text
            ))
            .with_visibility(false, true)
    }

    fn to_notice(&self) -> Message {
        Message::assistant().with_system_notification(
            SystemNotificationType::InlineMessage,
            format!("{} → {}: {}", self.from, self.to, self.text),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemberState {
    Waiting,
    Running,
    /// Its result has not reached the main agent yet.
    Reporting,
    Finished,
}

impl MemberState {
    fn is_reachable(self) -> bool {
        matches!(self, MemberState::Waiting | MemberState::Running)
    }
}

const LEGACY_SESSION_NAME: &str = "Delegated task";

/// The address of a subagent. Those saved before agents had names all share one.
pub(crate) fn agent_name(session: &Session) -> String {
    if session.name == LEGACY_SESSION_NAME {
        format!("agent-{}", session.id)
    } else {
        session.name.clone()
    }
}

struct Member {
    name: String,
    session_id: String,
    state: MemberState,
    inbox: VecDeque<MailEntry>,
    arrived: Arc<Notify>,
    /// Weak, so that the parent sees the subagent's update stream end.
    to_parent: Option<mpsc::WeakUnboundedSender<SubagentUpdate>>,
    sent: usize,
}

#[derive(Default)]
struct Team {
    members: Vec<Member>,
    log: Vec<MailEntry>,
}

impl Team {
    fn member_mut(&mut self, session_id: &str) -> Option<&mut Member> {
        self.members
            .iter_mut()
            .find(|member| member.session_id == session_id)
    }

    fn reachable_names(&self, except: &str) -> Vec<String> {
        std::iter::once(MAIN_AGENT)
            .chain(
                self.members
                    .iter()
                    .filter(|member| member.state.is_reachable())
                    .map(|member| member.name.as_str()),
            )
            .filter(|name| *name != except)
            .map(str::to_string)
            .collect()
    }
}

/// Teams by the session id of their main agent.
#[derive(Default)]
pub(crate) struct AgentMail {
    teams: Mutex<HashMap<String, Team>>,
}

impl AgentMail {
    /// Adds a subagent that has not started yet, so that others can already write to it.
    pub(crate) fn join(&self, main_id: &str, session_id: &str, name: &str) -> Result<(), String> {
        if name == MAIN_AGENT || name == EVERYONE {
            return Err(format!("'{name}' is a reserved agent name"));
        }
        let mut teams = self.teams.lock().expect("agent mail poisoned");
        let team = teams.entry(main_id.to_string()).or_default();
        if team.members.iter().any(|member| {
            member.name == name && member.session_id != session_id && member.state.is_reachable()
        }) {
            return Err(format!("An agent named '{name}' is already working"));
        }
        match team
            .members
            .iter()
            .find(|member| member.session_id == session_id)
            .map(|member| member.state)
        {
            Some(MemberState::Running) => {
                return Err(format!(
                    "Agent '{name}' is still working; use send_message to reach it"
                ))
            }
            Some(MemberState::Reporting) => {
                return Err(format!(
                    "Agent '{name}' has just finished. Resume it after you have read its result, which is about to arrive"
                ))
            }
            Some(MemberState::Waiting | MemberState::Finished) | None => {}
        }
        team.members
            .retain(|member| member.session_id != session_id);
        team.members.push(Member {
            name: name.to_string(),
            session_id: session_id.to_string(),
            state: MemberState::Waiting,
            inbox: VecDeque::new(),
            arrived: Arc::default(),
            to_parent: None,
            sent: 0,
        });
        Ok(())
    }

    pub(crate) fn start(
        &self,
        session_id: &str,
        to_parent: &mpsc::UnboundedSender<SubagentUpdate>,
    ) {
        self.with_member(session_id, |member| {
            member.state = MemberState::Running;
            member.to_parent = Some(to_parent.downgrade());
        });
    }

    pub(crate) fn finish(&self, session_id: &str) {
        self.with_member(session_id, |member| {
            if member.state.is_reachable() {
                member.state = match member.state {
                    MemberState::Running => MemberState::Reporting,
                    _ => MemberState::Finished,
                };
            }
            member.inbox.clear();
        });
    }

    /// The main agent knows how the subagent ended.
    pub(crate) fn reported(&self, session_id: &str) {
        self.with_member(session_id, |member| {
            member.state = MemberState::Finished;
            member.inbox.clear();
        });
    }

    pub(crate) fn name(&self, session_id: &str) -> Option<String> {
        self.with_member(session_id, |member| member.name.clone())
    }

    /// The other agents that `session_id` can write to.
    pub(crate) fn reachable(&self, session_id: &str) -> Vec<String> {
        let teams = self.teams.lock().expect("agent mail poisoned");
        if let Some(team) = teams.get(session_id) {
            return team.reachable_names(MAIN_AGENT);
        }
        teams
            .values()
            .find_map(|team| {
                let member = team.members.iter().find(|m| m.session_id == session_id)?;
                Some(team.reachable_names(&member.name))
            })
            .unwrap_or_default()
    }

    /// Returns the names of the agents the message was sent to.
    pub(crate) fn send(
        &self,
        session_id: &str,
        to: &str,
        text: &str,
    ) -> Result<Vec<String>, String> {
        let mut teams = self.teams.lock().expect("agent mail poisoned");
        let from_main = teams.contains_key(session_id);
        let team = if from_main {
            teams.get_mut(session_id)
        } else {
            teams.values_mut().find(|team| {
                team.members
                    .iter()
                    .any(|member| member.session_id == session_id)
            })
        }
        .ok_or("There are no other agents to message")?;

        let mut to_parent = None;
        let from = if from_main {
            MAIN_AGENT.to_string()
        } else {
            let sender = team
                .member_mut(session_id)
                .ok_or("There are no other agents to message")?;
            if to == EVERYONE {
                return Err(format!(
                    "Only {MAIN_AGENT} can message everyone. Ask {MAIN_AGENT} to pass this on, or message one agent"
                ));
            }
            if sender.sent >= MAX_MESSAGES_PER_RUN {
                return Err(format!(
                    "You have used all {MAX_MESSAGES_PER_RUN} messages. Finish your task without sending more"
                ));
            }
            to_parent = sender
                .to_parent
                .as_ref()
                .and_then(|sender| sender.upgrade());
            sender.name.clone()
        };

        let recipients = match to {
            EVERYONE => team.reachable_names(&from),
            _ => vec![to.to_string()],
        };
        let reachable = team.reachable_names(&from);
        if recipients.is_empty() || !recipients.iter().all(|name| reachable.contains(name)) {
            return Err(format!(
                "No agent named '{to}' is working. You can message: {}",
                reachable.join(", ")
            ));
        }

        let entry = MailEntry {
            id: team.log.len() + 1,
            from,
            to: to.to_string(),
            text: text.to_string(),
        };
        if to == MAIN_AGENT {
            to_parent
                .as_ref()
                .and_then(|parent| parent.send(SubagentUpdate::Wake(entry.to_message())).ok())
                .ok_or_else(|| format!("{MAIN_AGENT} is not listening"))?;
        }
        if let Some(parent) = to_parent {
            // The message counts as sent even when nobody is watching anymore.
            let _ = parent.send(SubagentUpdate::ToParent(entry.to_notice()));
        }
        for member in &mut team.members {
            if member.state.is_reachable() && recipients.contains(&member.name) {
                member.inbox.push_back(entry.clone());
                member.arrived.notify_one();
            }
        }
        if let Some(sender) = team.member_mut(session_id) {
            sender.sent += 1;
        }
        team.log.push(entry);
        Ok(recipients)
    }

    pub(crate) fn take_inbox(&self, session_id: &str) -> Vec<MailEntry> {
        self.with_member(session_id, |member| member.inbox.drain(..).collect())
            .unwrap_or_default()
    }

    /// Waits until something is in the inbox of subagent `session_id` and takes all of it.
    pub(crate) async fn next_inbox(&self, session_id: &str) -> Vec<MailEntry> {
        let Some(arrived) = self.with_member(session_id, |member| member.arrived.clone()) else {
            return Vec::new();
        };
        loop {
            let received = self.take_inbox(session_id);
            if !received.is_empty() {
                return received;
            }
            arrived.notified().await;
        }
    }

    /// Every message of the main agent's team, or only those `agent` sent or received.
    pub(crate) fn log(&self, main_id: &str, agent: Option<&str>) -> Vec<MailEntry> {
        let teams = self.teams.lock().expect("agent mail poisoned");
        let Some(team) = teams.get(main_id) else {
            return Vec::new();
        };
        team.log
            .iter()
            .filter(|entry| {
                agent.is_none_or(|agent| {
                    entry.from == agent || entry.to == agent || entry.to == EVERYONE
                })
            })
            .cloned()
            .collect()
    }

    pub(crate) fn forget_team(&self, main_id: &str) {
        self.teams
            .lock()
            .expect("agent mail poisoned")
            .remove(main_id);
    }

    fn with_member<T>(&self, session_id: &str, f: impl FnOnce(&mut Member) -> T) -> Option<T> {
        self.teams
            .lock()
            .expect("agent mail poisoned")
            .values_mut()
            .find_map(|team| team.member_mut(session_id))
            .map(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn team() -> (
        AgentMail,
        mpsc::UnboundedSender<SubagentUpdate>,
        mpsc::UnboundedReceiver<SubagentUpdate>,
    ) {
        let mail = AgentMail::default();
        mail.join("m", "a-id", "a").unwrap();
        mail.join("m", "b-id", "b").unwrap();
        let (to_parent, updates) = mpsc::unbounded_channel();
        mail.start("a-id", &to_parent);
        mail.start("b-id", &to_parent);
        (mail, to_parent, updates)
    }

    #[test]
    fn direct_messages_reach_the_peer_and_only_notify_the_user() {
        let (mail, _to_parent, mut updates) = team();
        mail.send("a-id", "b", "hi").unwrap();

        assert_eq!(mail.take_inbox("b-id")[0].text, "hi");
        assert!(mail.take_inbox("a-id").is_empty());
        assert!(matches!(
            updates.try_recv(),
            Ok(SubagentUpdate::ToParent(_))
        ));
        assert!(updates.try_recv().is_err());
        assert_eq!(mail.log("m", Some("a")).len(), 1);
    }

    #[test]
    fn only_main_can_message_everyone() {
        let (mail, _to_parent, _updates) = team();
        assert!(mail.send("a-id", EVERYONE, "hi").is_err());
        assert_eq!(mail.send("m", EVERYONE, "hi").unwrap(), ["a", "b"]);
        assert_eq!(mail.take_inbox("a-id").len(), 1);
        assert_eq!(mail.take_inbox("b-id").len(), 1);
    }

    #[test]
    fn messages_to_main_wake_it() {
        let (mail, _to_parent, mut updates) = team();
        mail.send("a-id", MAIN_AGENT, "stuck").unwrap();
        assert!(matches!(updates.try_recv(), Ok(SubagentUpdate::Wake(_))));
    }

    #[test]
    fn finished_agents_cannot_be_messaged_and_free_their_name() {
        let (mail, _to_parent, _updates) = team();
        assert!(mail.join("m", "c-id", "b").is_err());
        mail.finish("b-id");
        assert!(mail.send("a-id", "b", "hi").is_err());
        assert!(mail.join("m", "b-id", "b").is_err());
        mail.reported("b-id");
        mail.join("m", "c-id", "b").unwrap();
        mail.send("a-id", "b", "hi").unwrap();
        assert_eq!(mail.take_inbox("c-id").len(), 1);
    }

    #[test]
    fn a_running_agent_keeps_its_inbox_when_it_is_resumed_again() {
        let (mail, _to_parent, _updates) = team();
        mail.send("a-id", "b", "hi").unwrap();
        assert!(mail.join("m", "b-id", "b").is_err());
        assert_eq!(mail.take_inbox("b-id").len(), 1);
    }

    #[test]
    fn each_run_has_a_message_limit() {
        let (mail, _to_parent, _updates) = team();
        for _ in 0..MAX_MESSAGES_PER_RUN {
            mail.send("a-id", "b", "hi").unwrap();
        }
        assert!(mail.send("a-id", "b", "hi").is_err());
        assert_eq!(mail.log("m", None).len(), MAX_MESSAGES_PER_RUN);
    }

    #[test]
    fn mail_does_not_keep_the_update_stream_open() {
        let (mail, to_parent, mut updates) = team();
        drop(to_parent);
        assert!(matches!(
            updates.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert!(mail.send("a-id", MAIN_AGENT, "late").is_err());
    }

    #[tokio::test]
    async fn waiting_returns_mail_that_arrives_later() {
        let (mail, _to_parent, _updates) = team();
        let (received, _) = tokio::join!(mail.next_inbox("b-id"), async {
            tokio::task::yield_now().await;
            mail.send("a-id", "b", "hi").unwrap();
        });
        assert_eq!(received[0].text, "hi");
    }
}
