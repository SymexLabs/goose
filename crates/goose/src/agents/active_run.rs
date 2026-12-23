use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock, RwLock, Weak},
};

use super::services::StateMachineServices;
use tokio_util::sync::CancellationToken;

struct ActiveRun {
    run_id: String,
    cancel_token: CancellationToken,
}

struct SessionRunState {
    agent_run: Option<ActiveRun>,
    live_active: bool,
}

pub(crate) enum StartRunError {
    AgentRunExists { run_id: String },
    LiveVoiceInteractionExists,
    LiveVoiceInteractionMissing,
}

/// Gets the session and, unless a Live conversation began or ended, the id of the run.
type RunObserver = Box<dyn Fn(&str, Option<&str>) + Send + Sync>;

#[derive(Default)]
pub struct ActiveRunRegistry {
    runs_by_session: Mutex<HashMap<String, SessionRunState>>,
    services: OnceLock<Weak<StateMachineServices>>,
    observers: RwLock<Vec<RunObserver>>,
}

impl ActiveRunRegistry {
    pub(super) fn set_services(&self, services: Weak<StateMachineServices>) {
        self.services
            .set(services)
            .unwrap_or_else(|_| panic!("active run services already set"));
    }

    /// Calls `observer` whenever a run or Live conversation began or ended. It is called
    /// under the registry's lock, so in order, and must not use the registry itself.
    #[cfg(feature = "acp-http")]
    pub(crate) fn observe(&self, observer: impl Fn(&str, Option<&str>) + Send + Sync + 'static) {
        self.observers
            .write()
            .expect("run observers poisoned")
            .push(Box::new(observer));
    }

    fn notify(&self, session_id: &str, run_id: Option<&str>) {
        for observer in self
            .observers
            .read()
            .expect("run observers poisoned")
            .iter()
        {
            observer(session_id, run_id);
        }
    }

    pub(crate) fn start_prompt_run(
        &self,
        session_id: &str,
        run_id: String,
        cancel_token: CancellationToken,
    ) -> Result<(), StartRunError> {
        let mut runs = self
            .runs_by_session
            .lock()
            .expect("active run lock poisoned");
        if let Some(state) = runs.get(session_id) {
            if let Some(agent_run) = &state.agent_run {
                return Err(StartRunError::AgentRunExists {
                    run_id: agent_run.run_id.clone(),
                });
            }
            if state.live_active {
                return Err(StartRunError::LiveVoiceInteractionExists);
            }
        }
        runs.insert(
            session_id.to_string(),
            SessionRunState {
                agent_run: Some(ActiveRun {
                    run_id: run_id.clone(),
                    cancel_token,
                }),
                live_active: false,
            },
        );
        self.notify(session_id, Some(&run_id));
        Ok(())
    }

    pub(crate) fn start_live_delegation(
        &self,
        session_id: &str,
        run_id: String,
        cancel_token: CancellationToken,
    ) -> Result<(), StartRunError> {
        let mut runs = self
            .runs_by_session
            .lock()
            .expect("active run lock poisoned");
        let Some(state) = runs.get_mut(session_id) else {
            return Err(StartRunError::LiveVoiceInteractionMissing);
        };
        if let Some(agent_run) = &state.agent_run {
            return Err(StartRunError::AgentRunExists {
                run_id: agent_run.run_id.clone(),
            });
        }
        state.agent_run = Some(ActiveRun {
            run_id: run_id.clone(),
            cancel_token,
        });
        self.notify(session_id, Some(&run_id));
        Ok(())
    }

    pub(crate) fn agent_run_id(&self, session_id: &str) -> Option<String> {
        self.runs_by_session
            .lock()
            .expect("active run lock poisoned")
            .get(session_id)
            .and_then(|state| state.agent_run.as_ref())
            .map(|run| run.run_id.clone())
    }

    pub(crate) fn agent_cancel_token(&self, session_id: &str) -> Option<CancellationToken> {
        self.runs_by_session
            .lock()
            .expect("active run lock poisoned")
            .get(session_id)
            .and_then(|state| state.agent_run.as_ref())
            .map(|run| run.cancel_token.clone())
    }

    pub(crate) fn cancel_agent_run(&self, session_id: &str) {
        if let Some(cancel_token) = self.agent_cancel_token(session_id) {
            cancel_token.cancel();
        }
    }

    /// Whether the session's run was `run_id` and is now removed.
    pub(crate) fn remove_agent_run(&self, session_id: &str, run_id: &str) -> bool {
        let mut runs = self
            .runs_by_session
            .lock()
            .expect("active run lock poisoned");
        let Some(state) = runs.get_mut(session_id) else {
            return false;
        };
        if state
            .agent_run
            .as_ref()
            .is_none_or(|run| run.run_id != run_id)
        {
            return false;
        }
        state.agent_run = None;
        if !state.live_active {
            runs.remove(session_id);
        }
        self.notify(session_id, Some(run_id));
        true
    }

    pub(crate) fn start_live(&self, session_id: &str) -> bool {
        self.occupy(session_id, true)
    }

    /// Keeps runs and Live conversations from starting until `release`, unless one is
    /// active. Observers are not told.
    #[cfg(feature = "acp-http")]
    pub(crate) fn reserve(&self, session_id: &str) -> bool {
        self.occupy(session_id, false)
    }

    pub(crate) fn finish_live(&self, session_id: &str) {
        self.vacate(session_id, true);
    }

    #[cfg(feature = "acp-http")]
    pub(crate) fn release(&self, session_id: &str) {
        self.vacate(session_id, false);
    }

    fn occupy(&self, session_id: &str, observed: bool) -> bool {
        let mut runs = self
            .runs_by_session
            .lock()
            .expect("active run lock poisoned");
        if runs.contains_key(session_id) {
            return false;
        }
        runs.insert(
            session_id.to_string(),
            SessionRunState {
                agent_run: None,
                live_active: true,
            },
        );
        if observed {
            self.notify(session_id, None);
        }
        true
    }

    fn vacate(&self, session_id: &str, observed: bool) {
        let mut runs = self
            .runs_by_session
            .lock()
            .expect("active run lock poisoned");
        if let Some(state) = runs.get_mut(session_id) {
            state.live_active = false;
            if state.agent_run.is_none() {
                runs.remove(session_id);
            }
            if observed {
                self.notify(session_id, None);
            }
        }
        drop(runs);
        if let Some(services) = self.services.get().and_then(Weak::upgrade) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move { services.trim_sessions().await });
            }
        }
    }

    pub(crate) fn is_active(&self, session_id: &str) -> bool {
        self.runs_by_session
            .lock()
            .expect("active run lock poisoned")
            .contains_key(session_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_runs_are_scoped_by_session() {
        let registry = ActiveRunRegistry::default();

        assert!(registry.start_live("one"));
        assert!(!registry.start_live("one"));
        assert!(registry.start_live("two"));

        registry.finish_live("one");
        assert!(registry.start_live("one"));
    }

    #[tokio::test]
    async fn prompt_and_live_runs_conflict() {
        let registry = ActiveRunRegistry::default();

        assert!(registry
            .start_prompt_run("session", "run".into(), CancellationToken::new(),)
            .is_ok());
        assert!(!registry.start_live("session"));

        registry.remove_agent_run("session", "run");
        assert!(registry.start_live("session"));
        assert!(matches!(
            registry.start_prompt_run("session", "run".into(), CancellationToken::new(),),
            Err(StartRunError::LiveVoiceInteractionExists)
        ));
    }

    #[tokio::test]
    async fn live_delegation_shares_the_live_session_without_admitting_another_prompt() {
        let registry = ActiveRunRegistry::default();
        assert!(registry.start_live("session"));
        assert!(registry
            .start_live_delegation("session", "delegated".into(), CancellationToken::new(),)
            .is_ok());
        assert!(matches!(
            registry.start_prompt_run("session", "prompt".into(), CancellationToken::new(),),
            Err(StartRunError::AgentRunExists { .. })
        ));

        registry.finish_live("session");
        assert_eq!(registry.agent_run_id("session"), Some("delegated".into()));
    }

    #[test]
    fn observers_see_runs_and_live_conversations_but_no_reservations() {
        let registry = ActiveRunRegistry::default();
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        registry.observe({
            let seen = seen.clone();
            move |session_id, run_id| {
                seen.lock()
                    .unwrap()
                    .push((session_id.to_string(), run_id.map(str::to_string)));
            }
        });

        assert!(registry.reserve("session"));
        assert!(registry
            .start_prompt_run("session", "refused".into(), CancellationToken::new())
            .is_err());
        registry.release("session");
        assert!(seen.lock().unwrap().is_empty());

        assert!(registry
            .start_prompt_run("session", "run".into(), CancellationToken::new())
            .is_ok());
        assert!(!registry.remove_agent_run("session", "other"));
        assert!(registry.remove_agent_run("session", "run"));
        assert!(registry.start_live("session"));
        registry.finish_live("session");
        let session = || "session".to_string();
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (session(), Some("run".to_string())),
                (session(), Some("run".to_string())),
                (session(), None),
                (session(), None),
            ]
        );
    }
}
