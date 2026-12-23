use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use crate::agents::agent_mail::AgentMail;
use crate::agents::state_machine::{
    applied, ends_turn, last_effective_role, messages_since_kickoff, not_applicable, Emitter,
    GooseEffect, Operation, OperationResult,
};
use crate::conversation::{Conversation, EffectiveRole};
use crate::session::Session;

/// Hands a subagent the messages other agents sent it, between its model and tool turns.
pub(crate) struct AgentMailOperation {
    mail: Arc<AgentMail>,
}

impl AgentMailOperation {
    pub(crate) fn new(mail: Arc<AgentMail>) -> Self {
        Self { mail }
    }
}

#[async_trait]
impl Operation<Session, GooseEffect> for AgentMailOperation {
    fn name(&self) -> &'static str {
        "agent_mail"
    }

    async fn run(
        &self,
        session: &Session,
        conversation: &Conversation,
        _emit: &Emitter,
    ) -> Result<OperationResult<GooseEffect>> {
        let messages = messages_since_kickoff(conversation)?;
        if !ends_turn(messages) && last_effective_role(messages)? != EffectiveRole::Tool {
            return not_applicable();
        }
        let received = self.mail.take_inbox(&session.id);
        if received.is_empty() {
            return not_applicable();
        }
        applied(
            received
                .iter()
                .map(|entry| GooseEffect::from(entry.to_message())),
        )
    }
}
