use crate::agents::agent_mail::{agent_name, EVERYONE, MAIN_AGENT, MAX_MESSAGES_PER_RUN};
use crate::agents::extension::PlatformExtensionContext;
use crate::agents::platform_extensions::PlatformExtension;
use crate::agents::state_machine::{BACKGROUND_META_KEY, DELEGATED_META_KEY};
use crate::agents::tool_execution::ToolCallContext;
use crate::config::paths::Paths;
use crate::config::{resolve_extensions_for_new_session, Config, ExtensionConfig, GooseMode};
use crate::conversation::message::Message;
use crate::recipe::build_recipe::build_recipe_from_template;
use crate::recipe::local_recipes::load_local_recipe_file;
use crate::recipe::{Recipe, RecipeParameter, Response, Settings, RECIPE_FILE_EXTENSIONS};
use crate::session::extension_data::{EnabledExtensionsState, ExtensionData, ExtensionState};
use crate::session::{Session, SessionType};
use crate::sources::parse_frontmatter;
use crate::utils::safe_truncate;
use anyhow::Result;
use async_trait::async_trait;
use goose_acp_types::custom_requests::{SourceEntry, SourceType};
use oi_kit_agent::final_output::FinalOutputTool;
use oi_kit_agent::mcp::client::Error;
use rmcp::model::{
    CallToolResult, ContentBlock, Implementation, InitializeResult, JsonObject, MetaObject,
    ServerCapabilities, Tool, ToolAnnotations,
};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub static EXTENSION_NAME: &str = "summon";

const SUBAGENT_DESCRIPTION_BUDGET: usize = 160;
const MAX_AGENT_NAME_LENGTH: usize = 32;
const SEND_MESSAGE_TOOL_NAME: &str = "send_message";
const READ_MESSAGES_TOOL_NAME: &str = "read_messages";
const REPLY_TIMEOUT: Duration = Duration::from_secs(120);

fn kind_plural(kind: SourceType) -> &'static str {
    match kind {
        SourceType::Subrecipe => "Subrecipes",
        SourceType::Recipe => "Recipes",
        SourceType::Agent => "Agents",
        _ => "Other",
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct DelegateParams {
    pub name: Option<String>,
    pub instructions: Option<String>,
    pub contract: Option<DelegateContract>,
    pub source: Option<String>,
    pub parameters: Option<HashMap<String, serde_json::Value>>,
    pub extensions: Option<Vec<String>>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub temperature: Option<f32>,
    pub max_turns: Option<usize>,
    pub working_dir: Option<String>,
    pub resume: Option<String>,
    #[serde(default)]
    pub is_background: bool,
}

#[derive(Debug, Deserialize)]
pub struct DelegateContract {
    pub summary: String,
    pub deliverables: Vec<String>,
    #[serde(default)]
    pub constraints: Vec<String>,
    #[serde(default)]
    pub resources: Vec<String>,
}

impl DelegateContract {
    fn to_markdown(&self) -> String {
        let mut markdown = format!("# Contract\n\n{}", self.summary.trim());
        for (title, items) in [
            ("Deliverables", &self.deliverables),
            ("Constraints", &self.constraints),
            ("Resources", &self.resources),
        ] {
            if items.is_empty() {
                continue;
            }
            markdown.push_str(&format!("\n\n## {title}\n"));
            for item in items {
                markdown.push_str(&format!("\n- {item}"));
            }
        }
        markdown
    }
}

#[derive(Debug, Deserialize)]
struct SendMessageParams {
    to: String,
    message: String,
    #[serde(default)]
    wait_for_reply: bool,
}

#[derive(Debug, Deserialize)]
struct ReadMessagesParams {
    agent: Option<String>,
}

fn parse_params<T: DeserializeOwned>(arguments: Option<JsonObject>) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::Object(arguments.unwrap_or_default()))
        .map_err(|e| format!("Invalid parameters: {e}"))
}

fn is_valid_agent_name(name: &str) -> bool {
    (1..=MAX_AGENT_NAME_LENGTH).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// A subagent can message its team whatever extensions it was restricted to.
fn enable_messaging(extensions: &mut Vec<ExtensionConfig>) {
    let summon = extensions
        .iter_mut()
        .find(|extension| extension.key() == EXTENSION_NAME);
    match summon {
        Some(
            ExtensionConfig::Platform {
                available_tools, ..
            }
            | ExtensionConfig::Builtin {
                available_tools, ..
            },
        ) => {
            if !available_tools.is_empty()
                && !available_tools
                    .iter()
                    .any(|tool| tool == SEND_MESSAGE_TOOL_NAME)
            {
                available_tools.push(SEND_MESSAGE_TOOL_NAME.to_string());
            }
        }
        _ => extensions.push(ExtensionConfig::Platform {
            name: EXTENSION_NAME.to_string(),
            description: "Message the other agents".to_string(),
            display_name: None,
            bundled: None,
            available_tools: vec![SEND_MESSAGE_TOOL_NAME.to_string()],
        }),
    }
}

const DEFAULT_RESUME_INSTRUCTIONS: &str = "Continue the task from where you left off.";

struct SubagentConfig {
    provider_name: String,
    model_config: oi_kit_providers::model::ModelConfig,
    extensions: Vec<crate::config::ExtensionConfig>,
    working_dir: PathBuf,
    max_turns: usize,
}

fn merge_subrecipe_parameters(
    fixed_values: Option<&HashMap<String, String>>,
    provided_parameters: Option<&HashMap<String, serde_json::Value>>,
) -> HashMap<String, String> {
    let mut merged = fixed_values.cloned().unwrap_or_default();
    if let Some(provided_parameters) = provided_parameters {
        for (key, value) in provided_parameters {
            let value = match value {
                serde_json::Value::String(value) => value.clone(),
                other => other.to_string(),
            };
            merged.entry(key.clone()).or_insert(value);
        }
    }
    merged
}

#[derive(Debug, Deserialize)]
struct AgentMetadata {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    model: Option<String>,
}

fn parse_agent_content(content: &str, path: &Path) -> Option<SourceEntry> {
    let (metadata, body): (AgentMetadata, String) = match parse_frontmatter(content) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => return None,
        Err(e) => {
            // Missing fields means this file has valid YAML but isn't an agent — skip silently.
            // Only warn on actual YAML syntax errors.
            if e.to_string().contains("missing field") {
                return None;
            }
            warn!("Failed to parse agent file {}: {}", path.display(), e);
            return None;
        }
    };

    let description = metadata.description.unwrap_or_else(|| {
        let model_info = metadata
            .model
            .as_ref()
            .map(|m| format!(" ({})", m))
            .unwrap_or_default();
        format!("Agent{}", model_info)
    });

    let mut properties = std::collections::HashMap::new();
    if let Some(model) = metadata.model {
        properties.insert("model".to_string(), serde_json::Value::String(model));
    }

    Some(SourceEntry {
        source_type: SourceType::Agent,
        name: metadata.name,
        description,
        content: body,
        path: path.to_string_lossy().into_owned(),
        global: false,
        writable: true,
        supporting_files: Vec::new(),
        properties,
    })
}

fn scan_recipes_from_dir(
    dir: &Path,
    kind: SourceType,
    suppress_config_warnings: bool,
    sources: &mut Vec<SourceEntry>,
    seen: &mut std::collections::HashSet<String>,
) {
    let Ok(source_dir) = dir.canonicalize() else {
        return;
    };
    let entries = match std::fs::read_dir(&source_dir) {
        Ok(e) => e,
        Err(_) => return,
    };

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let path = source_dir.join(&file_name);

        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        if !RECIPE_FILE_EXTENSIONS.contains(&ext) {
            continue;
        }

        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_string();

        if name.is_empty() || seen.contains(&name) {
            continue;
        }

        let content = match crate::skills::read_source_file(&source_dir, Path::new(&file_name)) {
            Ok(content) => content,
            Err(error) => {
                warn!("Failed to read recipe {}: {}", path.display(), error);
                continue;
            }
        };

        match Recipe::from_content(&content) {
            Ok(recipe) => {
                seen.insert(name.clone());
                sources.push(SourceEntry {
                    source_type: kind,
                    name,
                    description: recipe.description.clone(),
                    content: recipe.instructions.clone().unwrap_or_default(),
                    path: path.to_string_lossy().into_owned(),
                    global: false,
                    writable: true,
                    supporting_files: Vec::new(),
                    properties: std::collections::HashMap::new(),
                });
            }
            Err(e) => {
                // The working directory commonly contains project config like package.json
                // and tsconfig.json, which parse as valid JSON but lack Recipe fields. In that
                // case treat them as "not a recipe" rather than warning. Dedicated recipe
                // directories still warn so a real recipe with a typo is not silently dropped.
                if suppress_config_warnings && e.to_string().contains("missing field") {
                    continue;
                }
                warn!("Failed to parse recipe {}: {}", path.display(), e);
            }
        }
    }
}

fn scan_agents_from_dir(
    dir: &Path,
    sources: &mut Vec<SourceEntry>,
    seen: &mut std::collections::HashSet<String>,
) {
    let Ok(source_dir) = dir.canonicalize() else {
        return;
    };
    let entries = match std::fs::read_dir(&source_dir) {
        Ok(e) => e,
        Err(_) => return,
    };

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let path = source_dir.join(&file_name);

        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        if ext != "md" {
            continue;
        }

        let content = match crate::skills::read_source_file(&source_dir, Path::new(&file_name)) {
            Ok(c) => c,
            Err(e) => {
                warn!("Failed to read agent file {}: {}", path.display(), e);
                continue;
            }
        };

        if let Some(source) = parse_agent_content(&content, &path) {
            if !seen.contains(&source.name) {
                seen.insert(source.name.clone());
                sources.push(source);
            }
        }
    }
}

pub fn discover_filesystem_sources(working_dir: &Path) -> Vec<SourceEntry> {
    let mut sources: Vec<SourceEntry> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();

    let home = dirs::home_dir();
    let config = Paths::config_dir();

    let local_recipe_dirs: Vec<PathBuf> = vec![
        working_dir.join(".goose/recipes"),
        working_dir.join(".agents/recipes"),
    ];

    let global_recipe_dirs: Vec<PathBuf> = std::env::var("GOOSE_RECIPE_PATH")
        .ok()
        .into_iter()
        .flat_map(|p| {
            let sep = if cfg!(windows) { ';' } else { ':' };
            p.split(sep).map(PathBuf::from).collect::<Vec<_>>()
        })
        .chain(
            [
                home.as_ref().map(|h| h.join(".goose/recipes")),
                Some(config.join("recipes")),
                home.as_ref().map(|h| h.join(".agents/recipes")),
            ]
            .into_iter()
            .flatten(),
        )
        .collect();

    let local_agent_dirs: Vec<PathBuf> = vec![
        working_dir.join(".goose/agents"),
        working_dir.join(".claude/agents"),
        working_dir.join(".agents/agents"),
    ];

    let global_agent_dirs: Vec<PathBuf> = [
        home.as_ref().map(|h| h.join(".goose/agents")),
        home.as_ref().map(|h| h.join(".agents/agents")),
        Some(config.join("agents")),
        home.as_ref().map(|h| h.join(".claude/agents")),
    ]
    .into_iter()
    .flatten()
    .collect();

    scan_recipes_from_dir(
        working_dir,
        SourceType::Recipe,
        true,
        &mut sources,
        &mut seen,
    );

    for dir in local_recipe_dirs {
        scan_recipes_from_dir(&dir, SourceType::Recipe, false, &mut sources, &mut seen);
    }

    for dir in local_agent_dirs {
        scan_agents_from_dir(&dir, &mut sources, &mut seen);
    }

    for dir in global_recipe_dirs {
        scan_recipes_from_dir(&dir, SourceType::Recipe, false, &mut sources, &mut seen);
    }

    for dir in global_agent_dirs {
        scan_agents_from_dir(&dir, &mut sources, &mut seen);
    }

    sources
}

fn delegated_result(
    action: &str,
    name: &str,
    subagent_id: &str,
    is_background: bool,
) -> CallToolResult {
    let mut meta = MetaObject::new();
    meta.0.insert(
        "subagent_session_id".to_string(),
        serde_json::Value::String(subagent_id.to_string()),
    );
    meta.0.insert(
        DELEGATED_META_KEY.to_string(),
        serde_json::Value::Bool(true),
    );
    let mut text = format!("{action} agent {name} ({subagent_id})");
    if is_background {
        meta.0.insert(
            BACKGROUND_META_KEY.to_string(),
            serde_json::Value::Bool(true),
        );
        text.push_str(" in the background");
    }
    CallToolResult::success(vec![ContentBlock::text(text)]).with_meta(Some(meta))
}

fn build_instructions_with_contract(contract: &DelegateContract, instructions: &str) -> String {
    let mut result = contract.to_markdown();
    if !instructions.is_empty() {
        result.push_str(&format!("\n\n# Task Instructions\n\n{}", instructions));
    }
    result
}

fn build_subagent_instructions(sources: &[SourceEntry]) -> String {
    if sources.is_empty() {
        return String::new();
    }

    let names = sources
        .iter()
        .map(|s| s.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");

    let mut out = String::new();
    out.push_str(
        "\n\nThe following named subagents are available in this session and \
         can be invoked through the `delegate` tool (run as a subagent) or \
         the `load` tool (read their instructions into your own context):\n",
    );

    let mut current_kind: Option<SourceType> = None;
    for s in sources {
        if current_kind != Some(s.source_type) {
            out.push_str(&format!("\n{}:", kind_plural(s.source_type)));
            current_kind = Some(s.source_type);
        }
        out.push_str(&format!(
            "\n• {} — {}",
            s.name,
            safe_truncate(&s.description, SUBAGENT_DESCRIPTION_BUDGET)
        ));
    }

    out.push_str(&format!(
        "\n\nWhen to call a subagent (one of [{names}]):\n\
         • `@<name>` in the user's message — always call that subagent.\n\
         • The user mentions a subagent by name without `@` — infer from \
         context whether they want it invoked, and if so, call it.\n\
         • The user's request strongly matches a subagent's description — \
         call it.\n\n\
         Calling a subagent normally means `delegate(name: \"<short name>\", \
         source: \"<name>\", instructions: ...)`, which runs it as an isolated \
         subagent and returns its result. Use `load(source: \"<name>\")` \
         instead if you only want to read the subagent's instructions into \
         your own context.",
    ));

    out
}

pub struct SummonClient {
    info: InitializeResult,
    context: PlatformExtensionContext,
    source_cache: Mutex<Option<CachedSources>>,
}

type CachedSources = (Instant, PathBuf, Vec<SourceEntry>);

impl SummonClient {
    pub fn new(context: PlatformExtensionContext) -> Result<Self> {
        let info = InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(EXTENSION_NAME, "1.0.0").with_title("Summon"));

        Ok(Self {
            info,
            context,
            source_cache: Mutex::new(None),
        })
    }

    async fn create_subagent_session(
        &self,
        working_dir: &Path,
        parent_session_id: &str,
        name: String,
    ) -> Result<crate::session::Session, String> {
        let goose_mode = if parent_session_id.is_empty() {
            GooseMode::Auto
        } else {
            self.context
                .session_manager
                .get_session(parent_session_id, false)
                .await
                .map_err(|e| format!("Failed to read the parent session: {}", e))?
                .goose_mode
        };
        let session = self
            .context
            .session_manager
            .create_session(
                working_dir.to_path_buf(),
                name,
                SessionType::SubAgent,
                goose_mode,
            )
            .await
            .map_err(|e| format!("Failed to create subagent session: {}", e))?;

        if !parent_session_id.is_empty() {
            self.context
                .session_manager
                .update(&session.id)
                .parent_session_id(Some(parent_session_id.to_string()))
                .apply()
                .await
                .map_err(|e| format!("Failed to link subagent to parent session: {}", e))?;
        }

        Ok(session)
    }

    fn create_load_tool(&self) -> Tool {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "source": {
                    "type": "string",
                    "description": "Name of the source to load. If omitted, lists all available sources."
                }
            }
        });

        Tool::new(
            "load",
            "Load knowledge into your current context or discover available sources.\n\n\
             Call with no arguments to list all available sources (subrecipes, recipes, agents).\n\
             Call with a source name to load its content into your context.\n\n\
             Examples:\n\
             - load() → Lists available sources\n\
             - load(source: \"deploy\") → Loads the deploy recipe"
                .to_string(),
            schema.as_object().unwrap().clone(),
        )
    }

    fn create_delegate_tool(&self) -> Tool {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "instructions": {
                    "type": "string",
                    "description": "Task instructions. Required for ad-hoc tasks. With `resume`, a message for the subagent, required when resuming a completed delegate."
                },
                "name": {
                    "type": "string",
                    "description": "Short name for the new agent, e.g. \"docs\": letters, digits, '-' and '_', at most 32. Required unless resuming. You and the other agents use it as the address for messages, so it must be unique among the agents still working. `main` and `all` are reserved."
                },
                "contract": {
                    "type": "object",
                    "description": "What the agent has to deliver and what it must respect. Required for ad-hoc tasks, optional with `source`. Give parallel agents that work together the same shared contract and put each one's individual task in `instructions`.",
                    "properties": {
                        "summary": {
                            "type": "string",
                            "description": "The overall goal and the background the agent needs, including who else works on it."
                        },
                        "deliverables": {
                            "type": "array",
                            "items": {"type": "string"},
                            "minItems": 1,
                            "description": "The concrete results expected."
                        },
                        "constraints": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "Rules to follow, such as which files each agent owns, agreed interfaces, or what not to change."
                        },
                        "resources": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "Helpful files, URLs, commands, or findings, so the agent does not search for them again."
                        }
                    },
                    "required": ["summary", "deliverables"]
                },
                "is_background": {
                    "type": "boolean",
                    "default": false,
                    "description": "If true, you continue immediately while the agent works, and its messages and result reach you between your steps. Use it when you have other useful work or want to keep talking to the user. Leave it false when you need the result before you can do anything else."
                },
                "source": {
                    "type": "string",
                    "description": "Name of a recipe or agent to run."
                },
                "parameters": {
                    "type": "object",
                    "additionalProperties": true,
                    "description": "Parameters for the source (only valid with source)."
                },
                "extensions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Restrict extensions by name. Omit to use the source recipe's declared extensions, or inherit the parent's if none are declared. Empty array for none."
                },
                "provider": {
                    "type": "string",
                    "description": "Override LLM provider."
                },
                "model": {
                    "type": "string",
                    "description": "Override model."
                },
                "temperature": {
                    "type": "number",
                    "description": "Override temperature."
                },
                "max_turns": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Maximum turns for this delegate. Overrides recipe settings.max_turns and GOOSE_SUBAGENT_MAX_TURNS."
                },
                "working_dir": {
                    "type": "string",
                    "description": "Working directory for the delegate. Must be within the parent session's working directory. Defaults to the parent's working directory."
                },
                "resume": {
                    "type": "string",
                    "description": "Subagent ID of an earlier delegate to continue. Only `instructions` and `is_background` can be combined with it; the agent keeps its name and contract."
                }
            }
        });

        Tool::new(
            "delegate",
            "Delegate a task to a subagent that runs independently with its own context.\n\n\
             Modes:\n\
             1. Ad-hoc: Provide `name`, `contract` and `instructions` for a custom task\n\
             2. Source-based: Provide `name` and the `source` name of a subrecipe, recipe, or agent to run\n\
             3. Combined: Pair a source with a task (e.g., name: \"staging\", source: \"deploy\", instructions: \"deploy to staging\")\n\
             4. Resume: Provide `resume` with the subagent ID of a failed or cancelled delegate to continue it instead of starting over. If the user says to continue after a stop, resume the ones from the latest stop unless they name others. A completed delegate can be resumed with `instructions` holding a follow-up; it keeps its earlier context.\n\n\
             Effective Delegation:\n\
             - Delegates know only contract + instructions + source content\n\
             - Delegates can message you and each other by name with `send_message`, but they share the same files. Same-file work = conflicts.\n\
             - You get a delegate's result back once it finishes. Do not wait for or poll a background delegate.\n\n\
             Research (read-only): delegates explore and report back.\n\
             Work (writes): partition files strictly - no two delegates touch the same file."
                .to_string(),
            schema.as_object().unwrap().clone(),
        )
    }

    fn create_send_message_tool(&self, subagent_name: Option<&str>) -> Tool {
        let mut properties = serde_json::json!({
            "to": {
                "type": "string",
                "description": if subagent_name.is_some() {
                    format!("Name of the agent to message, or `{MAIN_AGENT}` for the agent that delegated your task.")
                } else {
                    format!("Name of the agent to message, or `{EVERYONE}` for every agent still working.")
                }
            },
            "message": {
                "type": "string",
                "description": "The message. The recipient sees only this text, not your conversation."
            }
        });
        let description = match subagent_name {
            Some(name) => {
                properties["wait_for_reply"] = serde_json::json!({
                    "type": "boolean",
                    "default": false,
                    "description": format!(
                        "Wait up to {} seconds for messages and return all that arrived. Use it only when you cannot continue without an answer.",
                        REPLY_TIMEOUT.as_secs()
                    )
                });
                format!(
                    "Send a message to one other agent. You are agent \"{name}\"; other agents reach you by that name.\n\n\
                     Use it to agree on something that affects another agent's work, hand over a finding it needs, or ask a question you cannot answer yourself. Do not send progress reports: your final result reaches `{MAIN_AGENT}` by itself.\n\n\
                     Messages from others appear in your conversation between your steps. You can send at most {MAX_MESSAGES_PER_RUN} messages."
                )
            }
            None => format!(
                "Send a message to an agent you delegated to while it is working, or to all of them with `{EVERYONE}`.\n\n\
                 Use it to answer an agent's question, correct its course, or share something new. The agent reads it between its steps, and its replies reach you by themselves. To give a finished agent a follow-up task, use `delegate` with `resume`."
            ),
        };
        let schema = serde_json::json!({
            "type": "object",
            "properties": properties,
            "required": ["to", "message"]
        });

        Tool::new(
            SEND_MESSAGE_TOOL_NAME,
            description,
            schema.as_object().unwrap().clone(),
        )
        .annotate(ToolAnnotations::from_raw(
            Some("Send agent message".to_string()),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
        ))
    }

    fn create_read_messages_tool(&self) -> Tool {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "agent": {
                    "type": "string",
                    "description": "Only show messages from or to this agent. Messages to everyone are included."
                }
            }
        });

        Tool::new(
            READ_MESSAGES_TOOL_NAME,
            "Read the messages exchanged between you and the agents you delegated to, and among those agents.\n\n\
             Messages between subagents are not shown to you automatically. Messages addressed to you are, so use this only when you need to know what the agents told each other."
                .to_string(),
            schema.as_object().unwrap().clone(),
        )
        .annotate(ToolAnnotations::from_raw(
            Some("Read agent messages".to_string()),
            Some(true),
            Some(false),
            Some(true),
            Some(false),
        ))
    }

    fn working_dir(&self, ctx: &ToolCallContext) -> PathBuf {
        ctx.working_dir
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default())
    }

    async fn get_sources(&self, session_id: &str, working_dir: &Path) -> Vec<SourceEntry> {
        let fs_sources = self.get_filesystem_sources(working_dir).await;

        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut sources: Vec<SourceEntry> = Vec::new();

        self.add_subrecipes(session_id, &mut sources, &mut seen)
            .await;

        for source in fs_sources {
            if !seen.contains(&source.name) {
                seen.insert(source.name.clone());
                sources.push(source);
            }
        }

        sources.sort_by(|a, b| (&a.source_type, &a.name).cmp(&(&b.source_type, &b.name)));
        sources
    }

    async fn get_filesystem_sources(&self, working_dir: &Path) -> Vec<SourceEntry> {
        let mut cache = self.source_cache.lock().await;
        if let Some((cached_at, cached_dir, sources)) = cache.as_ref() {
            if cached_dir == working_dir && cached_at.elapsed() < Duration::from_secs(60) {
                return sources.clone();
            }
        }
        let sources = self.discover_filesystem_sources(working_dir);
        *cache = Some((Instant::now(), working_dir.to_path_buf(), sources.clone()));
        sources
    }

    async fn resolve_source(
        &self,
        session_id: &str,
        name: &str,
        working_dir: &Path,
    ) -> Result<Option<SourceEntry>, String> {
        let sources = self.get_sources(session_id, working_dir).await;

        Ok(sources.iter().find(|s| s.name == name).cloned())
    }

    async fn load_subrecipe_content(&self, session_id: &str, name: &str) -> Result<String, String> {
        let session = match self
            .context
            .session_manager
            .get_session(session_id, false)
            .await
        {
            Ok(s) => s,
            Err(_) => return Ok(String::new()),
        };

        let sub_recipes = match session.recipe.as_ref().and_then(|r| r.sub_recipes.as_ref()) {
            Some(sr) => sr,
            None => return Ok(String::new()),
        };

        let sr = match sub_recipes.iter().find(|sr| sr.name == name) {
            Some(sr) => sr,
            None => return Ok(String::new()),
        };

        match load_local_recipe_file(&sr.path) {
            Ok(recipe_file) => Self::format_subrecipe_content(name, &recipe_file.content),
            Err(_) => Ok(String::new()),
        }
    }

    fn format_subrecipe_content(name: &str, raw_content: &str) -> Result<String, String> {
        let recipe = Recipe::from_content(raw_content)
            .map_err(|_| format!("Subrecipe '{}' is not a valid recipe", name))?;
        let mut content = recipe.instructions.unwrap_or_default();
        if let Some(params) = &recipe.parameters {
            if !params.is_empty() {
                content.push_str("\n\n");
                content.push_str(&Self::format_parameters(params));
            }
        }
        Ok(content)
    }

    fn discover_filesystem_sources(&self, working_dir: &Path) -> Vec<SourceEntry> {
        discover_filesystem_sources(working_dir)
    }

    async fn add_subrecipes(
        &self,
        session_id: &str,
        sources: &mut Vec<SourceEntry>,
        seen: &mut std::collections::HashSet<String>,
    ) {
        let session = match self
            .context
            .session_manager
            .get_session(session_id, false)
            .await
        {
            Ok(s) => s,
            Err(_) => return,
        };

        let sub_recipes = match session.recipe.as_ref().and_then(|r| r.sub_recipes.as_ref()) {
            Some(sr) => sr,
            None => return,
        };

        for sr in sub_recipes {
            if seen.contains(&sr.name) {
                continue;
            }
            seen.insert(sr.name.clone());

            let description = self.build_subrecipe_description(sr).await;

            sources.push(SourceEntry {
                source_type: SourceType::Subrecipe,
                name: sr.name.clone(),
                description,
                content: String::new(),
                path: sr.path.clone(),
                global: false,
                writable: true,
                supporting_files: Vec::new(),
                properties: std::collections::HashMap::new(),
            });
        }
    }

    async fn build_subrecipe_description(&self, sr: &crate::recipe::SubRecipe) -> String {
        if let Some(desc) = &sr.description {
            return desc.clone();
        }

        if let Ok(recipe_file) = load_local_recipe_file(&sr.path) {
            if let Ok(recipe) = Recipe::from_content(&recipe_file.content) {
                let mut desc = recipe.description.clone();

                if let Some(params) = &recipe.parameters {
                    if !params.is_empty() {
                        desc = format!("{}\n{}", desc, Self::format_parameters(params));
                    }
                }

                return desc;
            }
        }

        format!("Subrecipe from {}", sr.path)
    }

    fn format_parameters(params: &[RecipeParameter]) -> String {
        let mut out = String::from("Parameters:");
        for p in params {
            let mut detail = format!("\n  - {} ({}, {})", p.key, p.input_type, p.requirement);
            if let Some(default) = &p.default {
                detail.push_str(&format!(", default: \"{}\"", default));
            }
            if let Some(options) = &p.options {
                if !options.is_empty() {
                    detail.push_str(&format!(", options: [{}]", options.join(", ")));
                }
            }
            detail.push_str(&format!(": {}", p.description));
            out.push_str(&detail);
        }
        out
    }

    async fn handle_load(
        &self,
        session_id: &str,
        working_dir: &Path,
        arguments: Option<JsonObject>,
    ) -> Result<CallToolResult, String> {
        let source_name = arguments
            .as_ref()
            .and_then(|args| args.get("source"))
            .and_then(|v| v.as_str());

        if source_name.is_none() {
            return self
                .handle_load_discovery(session_id, working_dir)
                .await
                .map(CallToolResult::success);
        }

        let name = source_name.unwrap();

        self.handle_load_source(session_id, name, working_dir)
            .await
            .map(CallToolResult::success)
    }

    async fn handle_load_discovery(
        &self,
        session_id: &str,
        working_dir: &Path,
    ) -> Result<Vec<ContentBlock>, String> {
        {
            let mut cache = self.source_cache.lock().await;
            *cache = None;
        }

        let sources = self.get_sources(session_id, working_dir).await;

        if sources.is_empty() {
            return Ok(vec![ContentBlock::text(
                "No sources available for load/delegate.\n\n\
                 Sources are discovered from:\n\
                 • Current recipe's sub_recipes\n\
                 • .agents/recipes/, .agents/agents/ (project-level)\n\
                 • ~/.agents/agents/ (global)\n\
                 • GOOSE_RECIPE_PATH directories",
            )]);
        }

        let mut output = String::from("Available sources for load/delegate:\n");

        for kind in [SourceType::Subrecipe, SourceType::Recipe, SourceType::Agent] {
            let kind_sources: Vec<_> = sources.iter().filter(|s| s.source_type == kind).collect();
            if !kind_sources.is_empty() {
                output.push_str(&format!("\n{}:\n", kind_plural(kind)));
                for source in kind_sources {
                    output.push_str(&format!(
                        "• {} - {}\n",
                        source.name,
                        safe_truncate(&source.description, SUBAGENT_DESCRIPTION_BUDGET)
                    ));
                }
            }
        }

        output.push_str("\nUse load(source: \"name\") to load into context.\n");
        output.push_str("Use delegate(name: \"short name\", source: \"name\") to run as subagent.");

        Ok(vec![ContentBlock::text(output)])
    }

    async fn handle_load_source(
        &self,
        session_id: &str,
        name: &str,
        working_dir: &Path,
    ) -> Result<Vec<ContentBlock>, String> {
        let source = self.resolve_source(session_id, name, working_dir).await?;

        match source {
            Some(mut source) => {
                if source.source_type == SourceType::Subrecipe && source.content.is_empty() {
                    source.content = self
                        .load_subrecipe_content(session_id, &source.name)
                        .await?;
                }
                let content = source.to_load_text();

                let output = format!(
                    "# Loaded: {} ({})\n\n{}\n\n---\nThis knowledge is now available in your context.",
                    source.name, source.source_type, content
                );

                Ok(vec![ContentBlock::text(output)])
            }
            None => {
                let sources = self.get_sources(session_id, working_dir).await;

                let suggestions: Vec<&str> = sources
                    .iter()
                    .filter(|s| {
                        s.name.to_lowercase().contains(&name.to_lowercase())
                            || name.to_lowercase().contains(&s.name.to_lowercase())
                    })
                    .take(3)
                    .map(|s| s.name.as_str())
                    .collect();

                let error_msg = if suggestions.is_empty() {
                    format!(
                        "Source '{}' not found. Use load() to see available sources.",
                        name
                    )
                } else {
                    format!(
                        "Source '{}' not found. Did you mean: {}?",
                        name,
                        suggestions.join(", ")
                    )
                };

                Err(error_msg)
            }
        }
    }

    async fn handle_delegate(
        &self,
        session_id: &str,
        working_dir: &Path,
        arguments: Option<JsonObject>,
    ) -> Result<CallToolResult, String> {
        let params: DelegateParams = parse_params(arguments)?;

        let mut session = self
            .context
            .session_manager
            .get_session(session_id, false)
            .await
            .map_err(|e| format!("Failed to get session: {}", e))?;
        session.working_dir = working_dir.to_path_buf();

        if session.session_type == SessionType::SubAgent {
            return Err("Delegated tasks cannot spawn further delegations".to_string());
        }

        if let Some(subagent_id) = &params.resume {
            self.validate_resume_params(&params)?;
            return self
                .resume_subagent(
                    subagent_id,
                    params.instructions,
                    params.is_background,
                    &session.id,
                )
                .await;
        }
        self.create_subagent(params, &session).await
    }

    async fn handle_send_message(
        &self,
        session_id: &str,
        arguments: Option<JsonObject>,
        cancellation_token: CancellationToken,
    ) -> Result<CallToolResult, String> {
        let params: SendMessageParams = parse_params(arguments)?;
        if params.message.trim().is_empty() {
            return Err("'message' must not be blank".to_string());
        }
        if params.wait_for_reply && !self.is_subagent(session_id).await? {
            return Err(
                "Only subagents can use 'wait_for_reply'. Replies reach you by themselves; send the message without it"
                    .to_string(),
            );
        }

        let mail = self.context.session_manager.agent_mail();
        let recipients = mail.send(session_id, &params.to, &params.message)?;
        let mut text = format!("Message sent to {}", recipients.join(", "));
        if params.wait_for_reply {
            let received = tokio::select! {
                received = mail.next_inbox(session_id) => received,
                _ = cancellation_token.cancelled() => Vec::new(),
                _ = tokio::time::sleep(REPLY_TIMEOUT) => Vec::new(),
            };
            if received.is_empty() {
                text.push_str(
                    ". No reply came while waiting; a later one will appear between your steps",
                );
            }
            for entry in received {
                text.push_str(&format!(
                    "\n\nMessage from agent \"{}\":\n\n{}",
                    entry.from, entry.text
                ));
            }
        }
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    async fn handle_read_messages(
        &self,
        session_id: &str,
        arguments: Option<JsonObject>,
    ) -> Result<CallToolResult, String> {
        let params: ReadMessagesParams = parse_params(arguments)?;
        if self.is_subagent(session_id).await? {
            return Err(format!("Only {MAIN_AGENT} can read the agents' messages"));
        }
        let log = self
            .context
            .session_manager
            .agent_mail()
            .log(session_id, params.agent.as_deref());
        let text = if log.is_empty() {
            match params.agent {
                Some(agent) => format!("There are no messages from or to {agent}"),
                None => "There are no messages".to_string(),
            }
        } else {
            log.iter()
                .map(|entry| {
                    format!(
                        "#{} {} → {}: {}",
                        entry.id, entry.from, entry.to, entry.text
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    async fn is_subagent(&self, session_id: &str) -> Result<bool, String> {
        self.context
            .session_manager
            .get_session(session_id, false)
            .await
            .map(|session| session.session_type == SessionType::SubAgent)
            .map_err(|e| format!("Failed to get session: {e}"))
    }

    async fn resume_subagent(
        &self,
        subagent_id: &str,
        instructions: Option<String>,
        is_background: bool,
        parent_id: &str,
    ) -> Result<CallToolResult, String> {
        let session_manager = &self.context.session_manager;
        let subagent = session_manager
            .get_session(subagent_id, true)
            .await
            .map_err(|e| format!("Failed to load subagent {subagent_id}: {e}"))?;
        if subagent.session_type != SessionType::SubAgent
            || subagent.parent_session_id.as_deref() != Some(parent_id)
        {
            return Err(format!(
                "Subagent {subagent_id} does not belong to this session"
            ));
        }
        let completed = subagent
            .conversation
            .as_ref()
            .and_then(FinalOutputTool::latest_turn_output)
            .is_some();
        let instructions = instructions.filter(|text| !text.trim().is_empty());
        if instructions.is_none() && completed {
            return Err(format!(
                "Subagent {subagent_id} already completed; provide `instructions` with a follow-up to resume it"
            ));
        }
        let instructions = instructions.unwrap_or_else(|| DEFAULT_RESUME_INSTRUCTIONS.to_string());
        let mail = session_manager.agent_mail();
        let name = agent_name(&subagent);
        mail.join(parent_id, subagent_id, &name)?;
        session_manager
            .add_message(subagent_id, &Message::user().with_text(instructions))
            .await
            .map_err(|e| {
                mail.finish(subagent_id);
                format!("Failed to save the resume instructions: {e}")
            })?;

        Ok(delegated_result(
            "Resumed",
            &name,
            subagent_id,
            is_background,
        ))
    }

    async fn create_subagent(
        &self,
        params: DelegateParams,
        parent: &Session,
    ) -> Result<CallToolResult, String> {
        let name = self.validate_delegate_params(&params)?.to_string();
        let mut recipe = self
            .build_delegate_recipe(&params, &parent.id, &parent.working_dir)
            .await?;
        let subagent_config = self
            .resolve_subagent_config(&params, &recipe, parent)
            .map_err(|e| format!("Failed to resolve subagent config: {e}"))?;
        crate::providers::get_from_registry(&subagent_config.provider_name)
            .await
            .map_err(|_| {
                format!(
                    "Provider '{}' cannot be reconstructed for a subagent",
                    subagent_config.provider_name
                )
            })?;

        let max_turns = subagent_config.max_turns;
        recipe
            .settings
            .get_or_insert(Settings {
                goose_provider: None,
                goose_model: None,
                temperature: None,
                max_turns: None,
            })
            .max_turns = Some(max_turns);
        if recipe.response.is_none() {
            recipe.response = Some(Response {
                json_schema: serde_json::json!({
                    "type": "object",
                    "properties": {"summary": {"type": "string"}},
                    "required": ["summary"]
                }),
            });
        }
        recipe
            .response
            .as_ref()
            .unwrap()
            .validate()
            .map_err(|e| format!("Invalid delegate response schema: {e}"))?;

        let mut extension_data = ExtensionData::default();
        EnabledExtensionsState::new(subagent_config.extensions)
            .to_extension_data(&mut extension_data)
            .map_err(|e| format!("Failed to save delegate extensions: {e}"))?;

        let task = recipe
            .prompt
            .clone()
            .unwrap_or_else(|| "Begin.".to_string());
        let session_manager = &self.context.session_manager;
        let mail = session_manager.agent_mail();
        let child = self
            .create_subagent_session(&subagent_config.working_dir, &parent.id, name.clone())
            .await?;
        let saved: Result<(), String> = async {
            mail.join(&parent.id, &child.id, &name)?;
            // Marked as provided by the user so that it is never replaced by a generated name.
            session_manager
                .update(&child.id)
                .user_provided_name(name.as_str())
                .recipe(Some(recipe))
                .provider_name(&subagent_config.provider_name)
                .model_config(subagent_config.model_config)
                .extension_data(extension_data)
                .apply()
                .await
                .map_err(|e| format!("Failed to save delegate configuration: {e}"))?;
            session_manager
                .add_message(
                    &child.id,
                    &Message::user().with_text(format!("Subagent ID: {}\n\n{task}", child.id)),
                )
                .await
                .map_err(|e| format!("Failed to save delegate task: {e}"))?;
            Ok(())
        }
        .await;
        if let Err(error) = saved {
            mail.finish(&child.id);
            session_manager
                .delete_session(&child.id)
                .await
                .map_err(|e| format!("{error}; failed to remove its session: {e}"))?;
            return Err(error);
        }

        Ok(delegated_result(
            "Delegated to",
            &name,
            &child.id,
            params.is_background,
        ))
    }

    fn validate_resume_params(&self, params: &DelegateParams) -> Result<(), String> {
        let conflicting: Vec<&str> = [
            ("name", params.name.is_some()),
            ("contract", params.contract.is_some()),
            ("source", params.source.is_some()),
            ("parameters", params.parameters.is_some()),
            ("extensions", params.extensions.is_some()),
            ("provider", params.provider.is_some()),
            ("model", params.model.is_some()),
            ("temperature", params.temperature.is_some()),
            ("working_dir", params.working_dir.is_some()),
            ("max_turns", params.max_turns.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, set)| set.then_some(name))
        .collect();
        if !conflicting.is_empty() {
            return Err(format!(
                "'resume' only accepts 'instructions' and 'is_background'; remove {}",
                conflicting.join(", ")
            ));
        }

        Ok(())
    }

    fn validate_delegate_params<'a>(&self, params: &'a DelegateParams) -> Result<&'a str, String> {
        if params.instructions.is_none() && params.source.is_none() {
            return Err("Must provide 'instructions' or 'source' (or both)".to_string());
        }

        let name = params
            .name
            .as_deref()
            .ok_or("'name' is required: a short name other agents can use to message this one")?;
        if !is_valid_agent_name(name) {
            return Err(format!(
                "'name' must be 1 to {MAX_AGENT_NAME_LENGTH} letters, digits, '-' or '_'"
            ));
        }

        match &params.contract {
            Some(contract) => {
                if contract.summary.trim().is_empty() {
                    return Err("'contract.summary' must not be blank".to_string());
                }
                if contract.deliverables.is_empty() {
                    return Err("'contract.deliverables' must not be empty".to_string());
                }
            }
            None if params.source.is_none() => {
                return Err(
                    "'contract' with 'summary' and 'deliverables' is required without 'source'"
                        .to_string(),
                );
            }
            None => {}
        }

        if params.parameters.is_some() && params.source.is_none() {
            return Err("'parameters' can only be used with 'source'".to_string());
        }

        if let Some(max) = params.max_turns {
            if max < 1 {
                return Err("'max_turns' must be at least 1".to_string());
            }
        }

        Ok(name)
    }

    async fn build_delegate_recipe(
        &self,
        params: &DelegateParams,
        session_id: &str,
        working_dir: &Path,
    ) -> Result<Recipe, String> {
        let mut recipe = if let Some(source_name) = &params.source {
            self.build_source_recipe(source_name, params, session_id, working_dir)
                .await?
        } else {
            self.build_adhoc_recipe(params)?
        };

        if let Some(contract) = &params.contract {
            let existing = recipe.instructions.unwrap_or_default();
            recipe.instructions = Some(build_instructions_with_contract(contract, &existing));
        }

        Ok(recipe)
    }

    fn build_adhoc_recipe(&self, params: &DelegateParams) -> Result<Recipe, String> {
        let task = params
            .instructions
            .as_ref()
            .ok_or("Instructions required for ad-hoc task")?;

        Recipe::builder()
            .version("1.0.0")
            .title("Delegated Task")
            .description("Ad-hoc delegated task")
            .prompt(task)
            .build()
            .map_err(|e| format!("Failed to build recipe: {}", e))
    }

    async fn build_source_recipe(
        &self,
        source_name: &str,
        params: &DelegateParams,
        session_id: &str,
        working_dir: &Path,
    ) -> Result<Recipe, String> {
        let source = self
            .resolve_source(session_id, source_name, working_dir)
            .await?
            .ok_or_else(|| format!("Source '{}' not found", source_name))?;

        let mut recipe = match source.source_type {
            SourceType::Recipe | SourceType::Subrecipe => {
                self.build_recipe_from_source(&source, params, session_id)
                    .await?
            }
            SourceType::Agent => self.build_recipe_from_agent(&source, params)?,
            _ => {
                return Err(format!(
                    "Source '{}' has kind '{}' which cannot be delegated from summon",
                    source_name, source.source_type
                ));
            }
        };

        if let Some(extra_instructions) = &params.instructions {
            if recipe.prompt.is_some() {
                let current_prompt = recipe.prompt.take().unwrap();
                recipe.prompt = Some(format!("{}\n\n{}", current_prompt, extra_instructions));
            } else {
                recipe.prompt = Some(extra_instructions.clone());
            }
        }

        Ok(recipe)
    }

    async fn build_recipe_from_source(
        &self,
        source: &SourceEntry,
        params: &DelegateParams,
        session_id: &str,
    ) -> Result<Recipe, String> {
        let session = self
            .context
            .session_manager
            .get_session(session_id, false)
            .await
            .map_err(|e| format!("Failed to get session: {}", e))?;

        if source.source_type == SourceType::Subrecipe {
            let sub_recipes = session.recipe.as_ref().and_then(|r| r.sub_recipes.as_ref());

            if let Some(sub_recipes) = sub_recipes {
                if let Some(sr) = sub_recipes.iter().find(|sr| sr.name == source.name) {
                    let recipe_file = load_local_recipe_file(&sr.path).map_err(|e| {
                        format!("Failed to load subrecipe '{}': {}", source.name, e)
                    })?;

                    let merged =
                        merge_subrecipe_parameters(sr.values.as_ref(), params.parameters.as_ref());
                    let param_values: Vec<(String, String)> = merged.into_iter().collect();

                    return build_recipe_from_template(
                        recipe_file.content,
                        &recipe_file.parent_dir,
                        param_values,
                        None::<fn(&str, &str) -> Result<String, anyhow::Error>>,
                    )
                    .map_err(|e| format!("Failed to build subrecipe: {}", e));
                }
            }
        }

        let recipe_file = load_local_recipe_file(&source.path)
            .map_err(|e| format!("Failed to load recipe '{}': {}", source.name, e))?;

        let param_values: Vec<(String, String)> = params
            .parameters
            .as_ref()
            .map(|p| {
                p.iter()
                    .map(|(k, v)| {
                        let value_str = match v {
                            serde_json::Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        (k.clone(), value_str)
                    })
                    .collect()
            })
            .unwrap_or_default();

        build_recipe_from_template(
            recipe_file.content,
            &recipe_file.parent_dir,
            param_values,
            None::<fn(&str, &str) -> Result<String, anyhow::Error>>,
        )
        .map_err(|e| format!("Failed to build recipe: {}", e))
    }

    fn build_recipe_from_agent(
        &self,
        source: &SourceEntry,
        params: &DelegateParams,
    ) -> Result<Recipe, String> {
        if source.path.is_empty() {
            return Err("Agent source has no path".to_string());
        }

        let model = source
            .properties
            .get("model")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);

        let settings = model.map(|m| Settings {
            goose_model: Some(m),
            goose_provider: params.provider.clone(),
            temperature: params.temperature,
            max_turns: None,
        });

        let mut builder = Recipe::builder()
            .version("1.0.0")
            .title(format!("Agent: {}", source.name))
            .description(source.description.clone())
            .instructions(&source.content);

        if let Some(settings) = settings {
            builder = builder.settings(settings);
        }

        if params.instructions.is_none() {
            builder = builder.prompt("Proceed with your expertise to produce a useful result.");
        }

        builder
            .build()
            .map_err(|e| format!("Failed to build recipe from agent: {}", e))
    }

    fn resolve_subagent_config(
        &self,
        params: &DelegateParams,
        recipe: &Recipe,
        session: &Session,
    ) -> Result<SubagentConfig> {
        let mut extensions = resolve_extensions_for_new_session(
            recipe.extensions.as_deref(),
            Some(EnabledExtensionsState::extensions_or_default(
                Some(&session.extension_data),
                Config::global(),
            )),
        );

        if let Some(filter) = &params.extensions {
            if filter.is_empty() {
                extensions = Vec::new();
            } else {
                let available_names: Vec<String> =
                    extensions.iter().map(|ext| ext.name()).collect();
                extensions.retain(|ext| filter.contains(&ext.name()));
                let unmatched: Vec<&str> = filter
                    .iter()
                    .filter(|name| !available_names.iter().any(|n| n == *name))
                    .map(String::as_str)
                    .collect();
                if !unmatched.is_empty() {
                    warn!(
                        "Delegate requested extensions not available: {:?}. Available: {:?}",
                        unmatched, available_names
                    );
                }
            }
        }
        enable_messaging(&mut extensions);

        let (provider_name, model_config) =
            self.resolve_provider_config(params, recipe, session)?;

        let max_turns = Self::resolve_max_turns(params, recipe, Config::global());

        if max_turns == 0 || max_turns > u32::MAX as usize {
            anyhow::bail!(
                "max_turns must be between 1 and {} (got {})",
                u32::MAX,
                max_turns
            );
        }

        let effective_working_dir = match &params.working_dir {
            Some(dir) => resolve_working_dir(&session.working_dir, dir)?,
            None => session.working_dir.clone(),
        };

        Ok(SubagentConfig {
            provider_name,
            model_config: model_config.with_cache_ttl_clamped(),
            extensions,
            working_dir: effective_working_dir,
            max_turns,
        })
    }

    fn resolve_model_config(
        &self,
        params: &DelegateParams,
        recipe: &Recipe,
        session: &crate::session::Session,
        provider_name: &str,
    ) -> Result<oi_kit_providers::model::ModelConfig, anyhow::Error> {
        let env_model = std::env::var("GOOSE_SUBAGENT_MODEL").ok();
        let env_provider = std::env::var("GOOSE_SUBAGENT_PROVIDER").ok();
        let recipe_settings = recipe.settings.as_ref();
        let configured = Config::global().all_values().ok();
        let configured_provider = configured
            .as_ref()
            .and_then(|values| values.get("GOOSE_SUBAGENT_PROVIDER"))
            .and_then(serde_json::Value::as_str);
        let configured_model = configured
            .as_ref()
            .and_then(|values| values.get("GOOSE_SUBAGENT_MODEL"))
            .and_then(serde_json::Value::as_str);
        let matches_provider =
            |candidate: Option<&str>| candidate.is_none() || candidate == Some(provider_name);
        let model = [
            (
                recipe_settings.and_then(|s| s.goose_provider.as_deref()),
                recipe_settings.and_then(|s| s.goose_model.as_deref()),
            ),
            (env_provider.as_deref(), env_model.as_deref()),
            (params.provider.as_deref(), params.model.as_deref()),
            (configured_provider, configured_model),
            (
                session.provider_name.as_deref(),
                session
                    .model_config
                    .as_ref()
                    .map(|config| config.model_name.as_str()),
            ),
        ]
        .into_iter()
        .filter(|(provider, _)| matches_provider(*provider))
        .filter_map(|(_, model)| model)
        .find(|model| crate::config::model_is_selectable(provider_name, model))
        .map(str::to_owned)
        .or_else(|| crate::config::configured_model_for_provider(Config::global(), provider_name))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No model configured for provider '{}'; set GOOSE_SUBAGENT_MODEL",
                provider_name
            )
        })?;

        let parent = session.model_config.as_ref();
        let mut model_config = if parent.is_some_and(|config| {
            matches_provider(session.provider_name.as_deref()) && config.model_name == model
        }) {
            parent.unwrap().clone()
        } else {
            let mut cfg = crate::model_config::model_config_from_user_config_with_session_settings(
                provider_name,
                &model,
                parent,
                None,
                None,
            )?;
            if let Some(parent) = parent {
                cfg.toolshim = parent.toolshim;
                cfg.toolshim_model = parent.toolshim_model.clone();
                cfg.temperature = cfg.temperature.or(parent.temperature);
            }
            cfg
        };

        if let Some(temp) = params.temperature {
            model_config = model_config.with_temperature(Some(temp));
        } else if let Some(temp) = recipe.settings.as_ref().and_then(|s| s.temperature) {
            model_config = model_config.with_temperature(Some(temp));
        }

        Ok(model_config)
    }

    fn resolve_provider_config(
        &self,
        params: &DelegateParams,
        recipe: &Recipe,
        session: &crate::session::Session,
    ) -> Result<(String, oi_kit_providers::model::ModelConfig)> {
        let env_provider = std::env::var("GOOSE_SUBAGENT_PROVIDER").ok();
        let provider_name = recipe
            .settings
            .as_ref()
            .and_then(|s| s.goose_provider.clone())
            .or_else(|| env_provider.clone())
            .or_else(|| params.provider.clone())
            .or_else(|| {
                Config::global()
                    .get_param::<String>("GOOSE_SUBAGENT_PROVIDER")
                    .ok()
            })
            .or_else(|| session.provider_name.clone())
            .ok_or_else(|| anyhow::anyhow!("No provider configured"))?;

        let model_config = self.resolve_model_config(params, recipe, session, &provider_name)?;
        Ok((provider_name, model_config))
    }

    fn resolve_max_turns(params: &DelegateParams, recipe: &Recipe, config: &Config) -> usize {
        params
            .max_turns
            .or_else(|| recipe.settings.as_ref().and_then(|s| s.max_turns))
            .or_else(|| config.get_param::<usize>("GOOSE_SUBAGENT_MAX_TURNS").ok())
            .unwrap_or_else(|| config.default_max_turns() as usize)
    }
}

#[async_trait]
impl PlatformExtension for SummonClient {
    async fn list_tools(&self, session_id: &str) -> Result<Vec<Tool>, Error> {
        let subagent = self
            .context
            .session_manager
            .get_session(session_id, false)
            .await
            .ok()
            .filter(|session| session.session_type == SessionType::SubAgent);

        Ok(match subagent {
            Some(subagent) => vec![
                self.create_load_tool(),
                self.create_send_message_tool(Some(&agent_name(&subagent))),
            ],
            None => vec![
                self.create_load_tool(),
                self.create_delegate_tool(),
                self.create_send_message_tool(None),
                self.create_read_messages_tool(),
            ],
        })
    }

    async fn call_tool(
        &self,
        ctx: &ToolCallContext,
        name: &str,
        arguments: Option<JsonObject>,
        cancellation_token: CancellationToken,
    ) -> Result<CallToolResult, Error> {
        let session_id = &ctx.session_id;
        let working_dir = self.working_dir(ctx);
        let result = match name {
            "load" => self.handle_load(session_id, &working_dir, arguments).await,
            "delegate" => {
                self.handle_delegate(session_id, &working_dir, arguments)
                    .await
            }
            SEND_MESSAGE_TOOL_NAME => {
                self.handle_send_message(session_id, arguments, cancellation_token)
                    .await
            }
            READ_MESSAGES_TOOL_NAME => self.handle_read_messages(session_id, arguments).await,
            _ => Err(format!("Unknown tool: {name}")),
        };
        Ok(result.unwrap_or_else(|error| {
            CallToolResult::error(vec![ContentBlock::text(format!("Error: {error}"))])
        }))
    }

    fn get_info(&self) -> Option<&InitializeResult> {
        Some(&self.info)
    }

    async fn get_instructions(&self, session_id: &str, working_dir: &Path) -> Option<String> {
        let sources = self.get_sources(session_id, working_dir).await;
        let instructions = build_subagent_instructions(&sources);
        (!instructions.is_empty()).then_some(instructions)
    }
}

/// Resolve a requested `working_dir` override against the parent session
/// directory. Relative paths are joined to the parent dir; the result must
/// canonicalize to an existing directory contained within the parent dir.
fn resolve_working_dir(parent_dir: &Path, requested: &str) -> Result<PathBuf, anyhow::Error> {
    let requested_path = PathBuf::from(requested);
    let resolved = if requested_path.is_absolute() {
        requested_path
    } else {
        parent_dir.join(&requested_path)
    };
    let canonical = resolved
        .canonicalize()
        .map_err(|e| anyhow::anyhow!("working_dir '{}' could not be resolved: {}", requested, e))?;
    let parent_canonical = parent_dir
        .canonicalize()
        .unwrap_or_else(|_| parent_dir.to_path_buf());
    if !canonical.starts_with(&parent_canonical) {
        anyhow::bail!(
            "working_dir '{}' is outside the parent session directory",
            requested
        );
    }
    if !canonical.is_dir() {
        anyhow::bail!("working_dir '{}' is not a directory", requested);
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conversation::message::MessageContent;
    use serial_test::serial;
    use std::collections::{HashMap, HashSet};
    use std::fs;
    use std::sync::Arc;
    use tempfile::{NamedTempFile, TempDir};

    fn create_test_context() -> PlatformExtensionContext {
        create_test_context_with_session_manager(Arc::new(
            crate::session::SessionManager::instance(),
        ))
    }

    fn create_test_context_with_session_manager(
        session_manager: Arc<crate::session::SessionManager>,
    ) -> PlatformExtensionContext {
        PlatformExtensionContext {
            providers: Default::default(),
            session_manager,
            scheduler: None,
        }
    }

    #[tokio::test]
    #[serial]
    async fn delegate_extension_selection() -> Result<()> {
        let _env = env_lock::lock_env([
            ("GOOSE_SUBAGENT_PROVIDER", Some("openai")),
            ("GOOSE_SUBAGENT_MODEL", Some("test-model")),
        ]);
        let client = SummonClient::new(create_test_context())?;
        let mut parent = session_with(oi_kit_providers::model::ModelConfig::new("test-model"));
        let inherited = Recipe::from_content(
            "title: Parent\ndescription: Parent\nprompt: Run\nextensions:\n  - type: platform\n    name: summon\n",
        )?.extensions.unwrap();
        EnabledExtensionsState::new(inherited).to_extension_data(&mut parent.extension_data)?;
        let declared = Recipe::from_content(
            "title: Child\ndescription: Child\nprompt: Run\nextensions:\n  - type: platform\n    name: todo\n  - type: platform\n    name: extensionmanager\n",
        )?.extensions;
        for (extensions, filter, expected) in [
            (None, None, vec!["summon"]),
            (Some(vec![]), None, vec!["summon"]),
            (
                declared.clone(),
                None,
                vec!["todo", "extensionmanager", "summon"],
            ),
            (
                declared,
                Some(vec!["todo".to_string()]),
                vec!["todo", "summon"],
            ),
        ] {
            let mut recipe = empty_recipe();
            recipe.extensions = extensions;
            let params = DelegateParams {
                extensions: filter,
                ..Default::default()
            };
            let resolved = client.resolve_subagent_config(&params, &recipe, &parent)?;
            assert_eq!(
                resolved
                    .extensions
                    .iter()
                    .map(|config| config.name())
                    .collect::<Vec<_>>(),
                expected
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn delegate_persists_child_without_creating_provider() {
        let temp_dir = TempDir::new().unwrap();
        let child_dir = temp_dir.path().join("child");
        fs::create_dir(&child_dir).unwrap();
        let manager = Arc::new(crate::session::SessionManager::new(
            temp_dir.path().to_path_buf(),
        ));
        let parent = manager
            .create_session(
                temp_dir.path().to_path_buf(),
                "Parent".to_string(),
                SessionType::User,
                GooseMode::Auto,
            )
            .await
            .unwrap();
        manager
            .update(&parent.id)
            .provider_name("openai")
            .model_config(
                oi_kit_providers::model::ModelConfig::new("test-model").with_cache_ttl("1h"),
            )
            .apply()
            .await
            .unwrap();
        let client =
            SummonClient::new(create_test_context_with_session_manager(manager.clone())).unwrap();
        let args = serde_json::json!({
            "name": "reviewer",
            "instructions": "Review the change",
            "contract": {"summary": "Ship the change", "deliverables": ["A review"]},
            "provider": "openai",
            "model": "test-model",
            "extensions": [],
            "working_dir": "child",
            "max_turns": 3
        })
        .as_object()
        .unwrap()
        .clone();

        let result = {
            let _env =
                env_lock::lock_env([("OPENAI_HOST", None), ("OPENAI_BASE_URL", Some("http://"))]);
            assert!(crate::providers::create("openai", Vec::new())
                .await
                .is_err());
            client
                .handle_delegate(&parent.id, temp_dir.path(), Some(args))
                .await
                .unwrap()
        };
        let meta = result.meta.as_ref().unwrap();
        assert_eq!(
            meta.0.get(DELEGATED_META_KEY),
            Some(&serde_json::json!(true))
        );
        let child_id = meta.0["subagent_session_id"].as_str().unwrap().to_string();

        manager
            .add_message(
                &parent.id,
                &Message::user().with_tool_response("delegate-call", Ok(result)),
            )
            .await
            .unwrap();
        let reloaded = crate::session::SessionManager::new(temp_dir.path().to_path_buf());
        let child = reloaded.get_session(&child_id, true).await.unwrap();
        assert_eq!(child.session_type, SessionType::SubAgent);
        assert_eq!(child.name, "reviewer");
        assert_eq!(child.parent_session_id.as_deref(), Some(parent.id.as_str()));
        assert_eq!(child.working_dir, child_dir.canonicalize().unwrap());
        assert_eq!(child.provider_name.as_deref(), Some("openai"));
        assert_eq!(
            child.model_config.as_ref().unwrap().model_name,
            "test-model"
        );
        assert_eq!(
            child.model_config.as_ref().unwrap().cache_ttl().as_deref(),
            Some("5m")
        );
        let recipe = child.recipe.as_ref().unwrap();
        assert_eq!(recipe.settings.as_ref().unwrap().max_turns, Some(3));
        assert_eq!(
            recipe.response.as_ref().unwrap().json_schema["required"],
            serde_json::json!(["summary"])
        );
        let extensions = EnabledExtensionsState::from_extension_data(&child.extension_data)
            .unwrap()
            .extensions;
        assert_eq!(extensions.len(), 1);
        for (tool, available) in [
            (SEND_MESSAGE_TOOL_NAME, true),
            ("load", false),
            ("delegate", false),
        ] {
            assert_eq!(extensions[0].is_tool_available(tool), available, "{tool}");
        }
        assert!(child.conversation.as_ref().unwrap().iter().any(|message| {
            message.content.iter().any(|content| {
                matches!(content,
                MessageContent::Text(text) if text.text.contains("Review the change"))
            })
        }));

        let parent = reloaded.get_session(&parent.id, true).await.unwrap();
        assert!(parent.conversation.as_ref().unwrap().iter().any(|message| {
            message.content.iter().any(|content| {
                matches!(content,
                    MessageContent::ToolResponse(response)
                        if response.tool_result.as_ref().is_ok_and(|result|
                            result.meta.as_ref().is_some_and(|meta|
                                meta.0.get(DELEGATED_META_KEY) == Some(&serde_json::json!(true))
                                    && meta.0.get("subagent_session_id").and_then(serde_json::Value::as_str)
                                        == Some(child_id.as_str())
                            )
                        )
                )
            })
        }));

        let reloaded_agent = crate::agents::StateMachineServices::with_config(
            crate::agents::StateMachineServicesConfig::new(
                Arc::new(reloaded),
                crate::config::permission::PermissionManager::instance(),
                None,
                true,
                crate::agents::GoosePlatform::GooseCli,
            ),
        );
        crate::agents::subagent_handler::prepare_subagent(&reloaded_agent, &child)
            .await
            .unwrap();
        assert_eq!(
            reloaded_agent.provider(&child.id).await.unwrap().get_name(),
            "openai"
        );
    }

    async fn create_session(
        manager: &crate::session::SessionManager,
        temp_dir: &TempDir,
        session_type: SessionType,
        parent_id: Option<&str>,
    ) -> Result<Session> {
        let session = manager
            .create_session(
                temp_dir.path().to_path_buf(),
                "session".to_string(),
                session_type,
                GooseMode::Auto,
            )
            .await?;
        manager
            .update(&session.id)
            .parent_session_id(parent_id.map(str::to_owned))
            .apply()
            .await?;
        Ok(session)
    }

    async fn resume(
        client: &SummonClient,
        session_id: &str,
        args: serde_json::Value,
    ) -> Result<CallToolResult, String> {
        client
            .handle_delegate(session_id, Path::new(""), args.as_object().cloned())
            .await
    }

    async fn last_message(
        manager: &crate::session::SessionManager,
        session_id: &str,
    ) -> Result<String> {
        let session = manager.get_session(session_id, true).await?;
        Ok(session
            .conversation
            .unwrap()
            .last()
            .unwrap()
            .as_concat_text())
    }

    async fn complete_task(
        manager: &crate::session::SessionManager,
        subagent_id: &str,
    ) -> Result<()> {
        manager
            .add_message(subagent_id, &Message::user().with_text("Write a summary"))
            .await?;
        let arguments = serde_json::json!({"summary": "done"})
            .as_object()
            .unwrap()
            .clone();
        manager
            .add_message(
                subagent_id,
                &Message::assistant().with_tool_request(
                    "final-output-call",
                    Ok(rmcp::model::CallToolRequestParams::new(
                        oi_kit_agent::final_output::FINAL_OUTPUT_TOOL_NAME,
                    )
                    .with_arguments(arguments)),
                ),
            )
            .await?;
        manager
            .add_message(
                subagent_id,
                &Message::user().with_tool_response(
                    "final-output-call",
                    Ok(CallToolResult::success(vec![ContentBlock::text(
                        oi_kit_agent::final_output::FINAL_OUTPUT_SUCCESS_MESSAGE,
                    )])),
                ),
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn delegate_resume_continues_the_saved_subagent() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let manager = Arc::new(crate::session::SessionManager::new(
            temp_dir.path().to_path_buf(),
        ));
        let parent = create_session(&manager, &temp_dir, SessionType::User, None).await?;
        let subagent =
            create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&parent.id)).await?;
        let client = SummonClient::new(create_test_context_with_session_manager(manager.clone()))?;

        let result = resume(
            &client,
            &parent.id,
            serde_json::json!({
                "resume": subagent.id,
                "instructions": "Finish the summary"
            }),
        )
        .await
        .map_err(anyhow::Error::msg)?;
        let meta = result.meta.as_ref().unwrap();
        assert_eq!(
            meta.0.get(DELEGATED_META_KEY),
            Some(&serde_json::json!(true))
        );
        assert_eq!(
            meta.0.get("subagent_session_id"),
            Some(&serde_json::json!(subagent.id))
        );
        assert_eq!(
            last_message(&manager, &subagent.id).await?,
            "Finish the summary"
        );

        resume(
            &client,
            &parent.id,
            serde_json::json!({"resume": subagent.id}),
        )
        .await
        .map_err(anyhow::Error::msg)?;
        assert_eq!(
            last_message(&manager, &subagent.id).await?,
            DEFAULT_RESUME_INSTRUCTIONS
        );
        Ok(())
    }

    #[tokio::test]
    async fn delegate_resume_gives_a_completed_subagent_its_follow_up() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let manager = Arc::new(crate::session::SessionManager::new(
            temp_dir.path().to_path_buf(),
        ));
        let parent = create_session(&manager, &temp_dir, SessionType::User, None).await?;
        let completed =
            create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&parent.id)).await?;
        complete_task(&manager, &completed.id).await?;
        let unanswered =
            create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&parent.id)).await?;
        complete_task(&manager, &unanswered.id).await?;
        manager
            .add_message(
                &unanswered.id,
                &Message::user().with_text("Also cover the tests"),
            )
            .await?;
        let client = SummonClient::new(create_test_context_with_session_manager(manager.clone()))?;

        for (subagent_id, args, expected) in [
            (
                &completed.id,
                serde_json::json!({"resume": completed.id, "instructions": "Also cover the tests"}),
                "Also cover the tests",
            ),
            (
                &unanswered.id,
                serde_json::json!({"resume": unanswered.id}),
                DEFAULT_RESUME_INSTRUCTIONS,
            ),
        ] {
            resume(&client, &parent.id, args)
                .await
                .map_err(anyhow::Error::msg)?;
            assert_eq!(last_message(&manager, subagent_id).await?, expected);
            manager.agent_mail().finish(subagent_id);
        }
        Ok(())
    }

    #[tokio::test]
    async fn delegate_resume_rejects_subagents_it_cannot_resume() -> Result<()> {
        let temp_dir = TempDir::new()?;
        let manager = Arc::new(crate::session::SessionManager::new(
            temp_dir.path().to_path_buf(),
        ));
        let parent = create_session(&manager, &temp_dir, SessionType::User, None).await?;
        let other_parent = create_session(&manager, &temp_dir, SessionType::User, None).await?;
        let subagent =
            create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&parent.id)).await?;
        let others = create_session(
            &manager,
            &temp_dir,
            SessionType::SubAgent,
            Some(&other_parent.id),
        )
        .await?;
        let completed =
            create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&parent.id)).await?;
        complete_task(&manager, &completed.id).await?;
        let client = SummonClient::new(create_test_context_with_session_manager(manager.clone()))?;

        for (session_id, args, expected) in [
            (
                &parent.id,
                serde_json::json!({"resume": others.id}),
                "does not belong to this session",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": completed.id}),
                "already completed; provide `instructions` with a follow-up",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": completed.id, "instructions": "  "}),
                "already completed; provide `instructions` with a follow-up",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": "missing"}),
                "Failed to load subagent missing",
            ),
            (
                &subagent.id,
                serde_json::json!({"resume": subagent.id}),
                "Delegated tasks cannot spawn further delegations",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": subagent.id, "model": "other"}),
                "'resume' only accepts 'instructions' and 'is_background'; remove model",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": subagent.id, "max_turns": 5}),
                "'resume' only accepts 'instructions' and 'is_background'; remove max_turns",
            ),
            (
                &parent.id,
                serde_json::json!({"resume": subagent.id, "name": "other"}),
                "'resume' only accepts 'instructions' and 'is_background'; remove name",
            ),
        ] {
            let error = resume(&client, session_id, args.clone()).await.unwrap_err();
            assert!(error.contains(expected), "{args}: {error}");
        }
        let untouched = manager.get_session(&subagent.id, true).await?;
        assert!(untouched.conversation.as_ref().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn only_background_delegations_are_marked_as_such() -> Result<()> {
        let _env = env_lock::lock_env([
            ("GOOSE_SUBAGENT_PROVIDER", Some("openai")),
            ("GOOSE_SUBAGENT_MODEL", Some("test-model")),
        ]);
        let temp_dir = TempDir::new()?;
        let manager = Arc::new(crate::session::SessionManager::new(
            temp_dir.path().to_path_buf(),
        ));
        let parent = create_session(&manager, &temp_dir, SessionType::User, None).await?;
        let client = SummonClient::new(create_test_context_with_session_manager(manager.clone()))?;
        let delegate = |is_background: bool| {
            let args = serde_json::json!({
                "name": "docs",
                "instructions": "Write the docs",
                "contract": {"summary": "Release", "deliverables": ["Docs"]},
                "extensions": [],
                "is_background": is_background
            });
            client.handle_delegate(&parent.id, temp_dir.path(), args.as_object().cloned())
        };

        let result = delegate(true).await.map_err(anyhow::Error::msg)?;
        let meta = &result.meta.as_ref().unwrap().0;
        assert_eq!(
            meta.get(BACKGROUND_META_KEY),
            Some(&serde_json::json!(true))
        );
        let first_id = meta["subagent_session_id"].as_str().unwrap().to_string();
        assert_eq!(
            result.content[0].as_text().unwrap().text,
            format!("Delegated to agent docs ({first_id}) in the background")
        );

        let error = delegate(false).await.unwrap_err();
        assert!(error.contains("already working"), "{error}");

        manager.agent_mail().finish(&first_id);
        let result = delegate(false).await.map_err(anyhow::Error::msg)?;
        let meta = &result.meta.as_ref().unwrap().0;
        assert_eq!(meta.get(BACKGROUND_META_KEY), None);
        assert_eq!(meta.get(DELEGATED_META_KEY), Some(&serde_json::json!(true)));
        Ok(())
    }

    struct Team {
        _temp_dir: TempDir,
        manager: Arc<crate::session::SessionManager>,
        client: SummonClient,
        main_id: String,
        docs_id: String,
        tests_id: String,
    }

    impl Team {
        async fn new() -> Result<Self> {
            let temp_dir = TempDir::new()?;
            let manager = Arc::new(crate::session::SessionManager::new(
                temp_dir.path().to_path_buf(),
            ));
            let main_id = create_session(&manager, &temp_dir, SessionType::User, None)
                .await?
                .id;
            let docs_id =
                create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&main_id))
                    .await?
                    .id;
            let tests_id =
                create_session(&manager, &temp_dir, SessionType::SubAgent, Some(&main_id))
                    .await?
                    .id;
            let mail = manager.agent_mail();
            for (id, name) in [(&docs_id, "docs"), (&tests_id, "tests")] {
                mail.join(&main_id, id, name).map_err(anyhow::Error::msg)?;
            }
            let client =
                SummonClient::new(create_test_context_with_session_manager(manager.clone()))?;
            Ok(Self {
                _temp_dir: temp_dir,
                manager,
                client,
                main_id,
                docs_id,
                tests_id,
            })
        }

        async fn call(
            &self,
            session_id: &str,
            tool: &str,
            args: serde_json::Value,
            cancel: CancellationToken,
        ) -> Result<String, String> {
            let ctx = ToolCallContext::new(session_id.to_string(), None, None);
            let result = self
                .client
                .call_tool(&ctx, tool, args.as_object().cloned(), cancel)
                .await
                .unwrap();
            let text = result.content[0].as_text().unwrap().text.clone();
            if result.is_error == Some(true) {
                Err(text)
            } else {
                Ok(text)
            }
        }
    }

    #[tokio::test]
    async fn only_main_can_delegate_and_read_messages() -> Result<()> {
        let team = Team::new().await?;
        for (session_id, expected) in [
            (
                &team.main_id,
                vec!["load", "delegate", "send_message", "read_messages"],
            ),
            (&team.docs_id, vec!["load", "send_message"]),
        ] {
            let tools = team.client.list_tools(session_id).await?;
            let names: Vec<_> = tools.iter().map(|tool| tool.name.as_ref()).collect();
            assert_eq!(names, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn messages_that_break_the_rules_are_refused() -> Result<()> {
        let team = Team::new().await?;
        for (session_id, tool, args, expected) in [
            (
                &team.docs_id,
                "send_message",
                serde_json::json!({"to": "all", "message": "hi"}),
                "Only main can message everyone",
            ),
            (
                &team.docs_id,
                "send_message",
                serde_json::json!({"to": "tests", "message": " "}),
                "must not be blank",
            ),
            (
                &team.main_id,
                "send_message",
                serde_json::json!({"to": "docs", "message": "hi", "wait_for_reply": true}),
                "Replies reach you by themselves",
            ),
            (
                &team.docs_id,
                "read_messages",
                serde_json::json!({}),
                "Only main can read",
            ),
        ] {
            let error = team
                .call(session_id, tool, args.clone(), CancellationToken::new())
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{args}: {error}");
        }
        assert!(team
            .manager
            .agent_mail()
            .log(&team.main_id, None)
            .is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn waiting_returns_the_peers_answer_and_main_can_read_the_exchange() -> Result<()> {
        let team = Team::new().await?;
        let mail = team.manager.agent_mail();

        let (answer, replied) = tokio::join!(
            team.call(
                &team.docs_id,
                "send_message",
                serde_json::json!({"to": "tests", "message": "Which port?", "wait_for_reply": true}),
                CancellationToken::new(),
            ),
            async {
                while mail.log(&team.main_id, None).is_empty() {
                    tokio::task::yield_now().await;
                }
                team.call(
                    &team.tests_id,
                    "send_message",
                    serde_json::json!({"to": "docs", "message": "8080"}),
                    CancellationToken::new(),
                )
                .await
            }
        );

        assert_eq!(replied.unwrap(), "Message sent to docs");
        assert_eq!(
            answer.unwrap(),
            "Message sent to tests\n\nMessage from agent \"tests\":\n\n8080"
        );
        let log = team
            .call(
                &team.main_id,
                "read_messages",
                serde_json::json!({"agent": "docs"}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(log, "#1 docs → tests: Which port?\n#2 tests → docs: 8080");
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_stops_the_wait_for_a_reply() -> Result<()> {
        let team = Team::new().await?;
        let cancel = CancellationToken::new();
        cancel.cancel();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            team.call(
                &team.docs_id,
                "send_message",
                serde_json::json!({"to": "tests", "message": "Hello?", "wait_for_reply": true}),
                cancel,
            ),
        )
        .await?
        .unwrap();
        assert!(result.contains("No reply came"), "{result}");
        Ok(())
    }

    #[tokio::test]
    async fn instructions_follow_the_calling_working_dir() {
        let old_working_dir = TempDir::new().unwrap();
        let new_working_dir = TempDir::new().unwrap();
        for (working_dir, name) in [
            (old_working_dir.path(), "old-agent"),
            (new_working_dir.path(), "new-agent"),
        ] {
            let agents = working_dir.join(".goose/agents");
            fs::create_dir_all(&agents).unwrap();
            fs::write(
                agents.join(format!("{name}.md")),
                format!("---\nname: {name}\ndescription: {name}\n---\n{name}"),
            )
            .unwrap();
        }
        let client = SummonClient::new(create_test_context()).unwrap();

        let old = client
            .get_instructions("session", old_working_dir.path())
            .await
            .unwrap();
        let new = client
            .get_instructions("session", new_working_dir.path())
            .await
            .unwrap();

        assert!(old.contains("old-agent") && !old.contains("new-agent"));
        assert!(new.contains("new-agent") && !new.contains("old-agent"));
    }

    #[tokio::test]
    async fn leased_client_loads_sources_from_its_snapshot_directory() {
        let data_dir = TempDir::new().unwrap();
        let old_working_dir = TempDir::new().unwrap();
        let new_working_dir = TempDir::new().unwrap();
        for (working_dir, instructions) in [
            (old_working_dir.path(), "old instructions"),
            (new_working_dir.path(), "new instructions"),
        ] {
            let agents = working_dir.join(".goose/agents");
            fs::create_dir_all(&agents).unwrap();
            fs::write(
                agents.join("reviewer.md"),
                format!("---\nname: reviewer\ndescription: reviewer\n---\n{instructions}"),
            )
            .unwrap();
        }
        let session_manager = Arc::new(crate::session::SessionManager::new(
            data_dir.path().to_path_buf(),
        ));
        let session = session_manager
            .create_session(
                old_working_dir.path().to_path_buf(),
                "moving".to_string(),
                SessionType::Hidden,
                GooseMode::Auto,
            )
            .await
            .unwrap();
        let client = SummonClient::new(create_test_context_with_session_manager(Arc::clone(
            &session_manager,
        )))
        .unwrap();
        session_manager
            .update(&session.id)
            .working_dir(new_working_dir.path().to_path_buf())
            .apply()
            .await
            .unwrap();
        let ctx =
            ToolCallContext::new(session.id, Some(old_working_dir.path().to_path_buf()), None);

        let result = client
            .call_tool(
                &ctx,
                "load",
                Some(
                    serde_json::json!({"source": "reviewer"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let text = result.content[0].as_text().unwrap();

        assert!(text.text.contains("old instructions"));
        assert!(!text.text.contains("new instructions"));
    }

    #[test]
    fn test_agent_frontmatter_parsing() {
        let agent = r#"---
name: reviewer
model: sonnet
---
You review code."#;
        let source = parse_agent_content(agent, Path::new("")).unwrap();
        assert_eq!(source.name, "reviewer");
        assert!(source.description.contains("sonnet"));
        assert_eq!(
            source
                .properties
                .get("model")
                .and_then(|value| value.as_str()),
            Some("sonnet")
        );
    }

    #[test]
    fn test_resolve_working_dir_relative_subdir() {
        let temp_dir = TempDir::new().unwrap();
        let parent = temp_dir.path().canonicalize().unwrap();
        let subdir = parent.join("sub");
        fs::create_dir(&subdir).unwrap();

        let resolved = resolve_working_dir(&parent, "sub").unwrap();
        assert_eq!(resolved, subdir.canonicalize().unwrap());
    }

    #[test]
    fn test_resolve_working_dir_rejects_traversal_outside_parent() {
        let temp_dir = TempDir::new().unwrap();
        let parent = temp_dir.path().join("parent");
        let sibling = temp_dir.path().join("sibling");
        fs::create_dir(&parent).unwrap();
        fs::create_dir(&sibling).unwrap();

        let err = resolve_working_dir(&parent, "../sibling").unwrap_err();
        assert!(
            err.to_string()
                .contains("outside the parent session directory"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_resolve_working_dir_rejects_file_path() {
        let temp_dir = TempDir::new().unwrap();
        let parent = temp_dir.path().canonicalize().unwrap();
        let file = parent.join("a.txt");
        fs::write(&file, "hello").unwrap();

        let err = resolve_working_dir(&parent, "a.txt").unwrap_err();
        assert!(
            err.to_string().contains("is not a directory"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_resolve_working_dir_rejects_nonexistent_path() {
        let temp_dir = TempDir::new().unwrap();
        let parent = temp_dir.path().canonicalize().unwrap();

        let err = resolve_working_dir(&parent, "does-not-exist").unwrap_err();
        assert!(
            err.to_string().contains("could not be resolved"),
            "unexpected error: {err}"
        );
    }
    #[test]
    fn test_agent_scan_skips_non_agent_markdown() {
        let temp_dir = TempDir::new().unwrap();
        let agents_dir = temp_dir.path().join("agents");
        fs::create_dir_all(&agents_dir).unwrap();
        fs::write(
            agents_dir.join("README.md"),
            "---\ntitle: Notes\n---\nThis is not an agent.",
        )
        .unwrap();
        fs::write(
            agents_dir.join("notes.md"),
            "---\nauthor: someone\ntags: [docs]\n---\nJust documentation.",
        )
        .unwrap();
        fs::write(
            agents_dir.join("reviewer.md"),
            "---\nname: reviewer\nmodel: sonnet\n---\nYou review code.",
        )
        .unwrap();
        fs::write(agents_dir.join("plain.md"), "No frontmatter at all.").unwrap();
        fs::write(
            agents_dir.join("broken.md"),
            "---\nname: [unterminated\n---\nBroken YAML.",
        )
        .unwrap();

        let mut sources = Vec::new();
        let mut seen = HashSet::new();
        scan_agents_from_dir(&agents_dir, &mut sources, &mut seen);

        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].name, "reviewer");
    }

    #[cfg(unix)]
    #[test]
    fn agent_scan_rejects_symlinked_source_file() {
        let temp_dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        fs::write(
            outside.path().join("outside.md"),
            "---\nname: outside\n---\nUntrusted agent.",
        )
        .unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("outside.md"),
            temp_dir.path().join("outside.md"),
        )
        .unwrap();

        let mut sources = Vec::new();
        let mut seen = HashSet::new();
        scan_agents_from_dir(temp_dir.path(), &mut sources, &mut seen);

        assert!(sources.is_empty());
    }

    #[test]
    fn test_recipe_scan_skips_non_recipe_project_config_files() {
        let temp_dir = TempDir::new().unwrap();
        fs::write(
            temp_dir.path().join("package.json"),
            r#"{"scripts":{"test":"cargo test"}}"#,
        )
        .unwrap();
        fs::write(
            temp_dir.path().join("tsconfig.json"),
            r#"{"compilerOptions":{"strict":true}}"#,
        )
        .unwrap();
        fs::write(
            temp_dir.path().join("valid.yaml"),
            "title: Valid\ndescription: Real recipe\ninstructions: Run valid steps",
        )
        .unwrap();

        let mut sources = Vec::new();
        let mut seen = HashSet::new();
        scan_recipes_from_dir(
            temp_dir.path(),
            SourceType::Recipe,
            true,
            &mut sources,
            &mut seen,
        );

        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].name, "valid");
        assert_eq!(sources[0].description, "Real recipe");
    }

    #[cfg(unix)]
    #[test]
    fn recipe_scan_rejects_symlinked_source_file() {
        let temp_dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        fs::write(
            outside.path().join("outside.yaml"),
            "title: Outside\ndescription: Outside recipe\ninstructions: Untrusted",
        )
        .unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("outside.yaml"),
            temp_dir.path().join("outside.yaml"),
        )
        .unwrap();

        let mut sources = Vec::new();
        let mut seen = HashSet::new();
        scan_recipes_from_dir(
            temp_dir.path(),
            SourceType::Recipe,
            false,
            &mut sources,
            &mut seen,
        );

        assert!(sources.is_empty());
    }

    #[tokio::test]
    async fn test_discover_recipes_and_agents() {
        let temp_dir = TempDir::new().unwrap();

        let recipes = temp_dir.path().join(".goose/recipes");
        fs::create_dir_all(&recipes).unwrap();
        fs::write(
            recipes.join("deploy.yaml"),
            "title: Deploy\ndescription: Deploy to production\ninstructions: Run deploy steps",
        )
        .unwrap();

        let agents = temp_dir.path().join(".goose/agents");
        fs::create_dir_all(&agents).unwrap();
        fs::write(
            agents.join("reviewer.md"),
            "---\nname: reviewer\nmodel: sonnet\ndescription: Code reviewer\n---\nYou review code.",
        )
        .unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let sources = client.discover_filesystem_sources(temp_dir.path());

        let recipe = sources
            .iter()
            .find(|s| s.name == "deploy" && s.source_type == SourceType::Recipe)
            .unwrap();
        assert_eq!(recipe.description, "Deploy to production");
        assert_eq!(recipe.content, "Run deploy steps");

        let agent = sources
            .iter()
            .find(|s| s.name == "reviewer" && s.source_type == SourceType::Agent)
            .unwrap();
        assert_eq!(agent.description, "Code reviewer");
        assert!(agent.content.contains("You review code"));
    }

    #[tokio::test]
    async fn test_recipe_deduplication_local_wins() {
        let temp_dir = TempDir::new().unwrap();

        let local = temp_dir.path().join(".goose/recipes");
        fs::create_dir_all(&local).unwrap();
        fs::write(
            local.join("deploy.yaml"),
            "title: Deploy\ndescription: Local deploy\ninstructions: local steps",
        )
        .unwrap();

        let also_local = temp_dir.path().join(".agents/recipes");
        fs::create_dir_all(&also_local).unwrap();
        fs::write(
            also_local.join("deploy.yaml"),
            "title: Deploy\ndescription: Agents deploy\ninstructions: agents steps",
        )
        .unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let sources = client.discover_filesystem_sources(temp_dir.path());

        let deploys: Vec<_> = sources.iter().filter(|s| s.name == "deploy").collect();
        assert_eq!(deploys.len(), 1);
    }

    #[tokio::test]
    async fn test_load_recipe_source() {
        let temp_dir = TempDir::new().unwrap();

        let recipes = temp_dir.path().join(".goose/recipes");
        fs::create_dir_all(&recipes).unwrap();
        fs::write(
            recipes.join("deploy.yaml"),
            "title: Deploy\ndescription: Deploy to production\ninstructions: Run deploy steps",
        )
        .unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let result = client
            .handle_load_source("test", "deploy", temp_dir.path())
            .await
            .unwrap();

        let text = &result[0].as_text().expect("expected text content").text;
        assert!(text.contains("deploy"));
        assert!(text.contains("Run deploy steps"));
        assert!(text.contains("now available in your context"));
    }

    #[test]
    fn test_invalid_external_subrecipe_content_is_not_returned() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("invalid.yaml");
        fs::write(&path, "api_key: SUPERSECRET\n").unwrap();

        let recipe_file = load_local_recipe_file(path.to_str().unwrap()).unwrap();
        let error =
            SummonClient::format_subrecipe_content("invalid", &recipe_file.content).unwrap_err();

        assert_eq!(error, "Subrecipe 'invalid' is not a valid recipe");
        assert!(!error.contains("SUPERSECRET"));
    }

    #[test]
    fn test_valid_external_subrecipe_content_still_loads() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("child.yaml");
        fs::write(
            &path,
            "title: Child\ndescription: External child\ninstructions: Run child steps",
        )
        .unwrap();

        let recipe_file = load_local_recipe_file(path.to_str().unwrap()).unwrap();
        let content =
            SummonClient::format_subrecipe_content("child", &recipe_file.content).unwrap();

        assert_eq!(content, "Run child steps");
    }

    #[tokio::test]
    async fn test_load_agent_source() {
        let temp_dir = TempDir::new().unwrap();

        let agents = temp_dir.path().join(".goose/agents");
        fs::create_dir_all(&agents).unwrap();
        fs::write(
            agents.join("reviewer.md"),
            "---\nname: reviewer\nmodel: sonnet\ndescription: Code reviewer\n---\nYou review code carefully.",
        )
        .unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let result = client
            .handle_load_source("test", "reviewer", temp_dir.path())
            .await
            .unwrap();

        let text = &result[0].as_text().expect("expected text content").text;
        assert!(text.contains("reviewer"));
        assert!(text.contains("You review code carefully"));
        assert!(text.contains("now available in your context"));
    }

    #[tokio::test]
    async fn test_load_nonexistent_source_suggests_similar() {
        let temp_dir = TempDir::new().unwrap();

        let recipes = temp_dir.path().join(".goose/recipes");
        fs::create_dir_all(&recipes).unwrap();
        fs::write(
            recipes.join("deploy.yaml"),
            "title: Deploy\ndescription: Deploy to production\ninstructions: steps",
        )
        .unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let err = client
            .handle_load_source("test", "deploy-prod", temp_dir.path())
            .await
            .unwrap_err();

        assert!(err.contains("not found"));
        assert!(err.contains("deploy"), "should suggest 'deploy': {}", err);
    }

    #[tokio::test]
    async fn test_load_completely_unknown_source() {
        let temp_dir = TempDir::new().unwrap();

        let client = SummonClient::new(create_test_context()).unwrap();
        let err = client
            .handle_load_source("test", "zzz-nonexistent", temp_dir.path())
            .await
            .unwrap_err();

        assert!(err.contains("not found"));
        assert!(err.contains("Use load()"));
    }

    #[tokio::test]
    async fn test_client_tools_and_unknown_tool() {
        let client = SummonClient::new(create_test_context()).unwrap();

        let result = client.list_tools("test").await.unwrap();
        let names: Vec<_> = result.iter().map(|t| t.name.as_ref()).collect();
        assert!(names.contains(&"load") && names.contains(&"delegate"));

        let ctx = ToolCallContext::new("test".to_string(), None, None);
        let result = client
            .call_tool(&ctx, "unknown", None, CancellationToken::new())
            .await
            .unwrap();
        assert!(result.is_error.unwrap_or(false));
    }

    #[tokio::test]
    async fn test_contract_injected_into_adhoc_recipe() {
        let temp_dir = TempDir::new().unwrap();
        let client = SummonClient::new(create_test_context()).unwrap();

        let params = adhoc_params();

        let recipe = client
            .build_delegate_recipe(&params, "test", temp_dir.path())
            .await
            .unwrap();

        assert_eq!(
            recipe.instructions.as_deref(),
            Some("# Contract\n\nShip it\n\n## Deliverables\n\n- A report\n\n## Constraints\n\n- Read only")
        );
        assert_eq!(recipe.prompt.as_deref(), Some("do the task"));
    }

    #[test]
    fn test_subrecipe_fixed_values_take_precedence_over_delegate_parameters() {
        let fixed = HashMap::from([("fixed".to_string(), "parent-value".to_string())]);
        let provided = HashMap::from([
            (
                "fixed".to_string(),
                serde_json::Value::String("delegate-value".to_string()),
            ),
            (
                "caller".to_string(),
                serde_json::Value::String("caller-value".to_string()),
            ),
        ]);

        let merged = merge_subrecipe_parameters(Some(&fixed), Some(&provided));

        assert_eq!(
            merged.get("fixed").map(String::as_str),
            Some("parent-value")
        );
        assert_eq!(
            merged.get("caller").map(String::as_str),
            Some("caller-value")
        );
    }

    #[test]
    fn test_build_instructions_with_contract_wraps_existing_instructions() {
        let contract = DelegateContract {
            summary: "Ship it".to_string(),
            deliverables: vec!["A report".to_string()],
            constraints: Vec::new(),
            resources: vec!["docs/plan.md".to_string()],
        };
        assert_eq!(
            build_instructions_with_contract(&contract, "Run deploy steps"),
            "# Contract\n\nShip it\n\n## Deliverables\n\n- A report\n\n## Resources\n\n- docs/plan.md\n\n# Task Instructions\n\nRun deploy steps"
        );
    }

    fn adhoc_params() -> DelegateParams {
        DelegateParams {
            name: Some("helper".to_string()),
            instructions: Some("do the task".to_string()),
            contract: Some(DelegateContract {
                summary: "Ship it".to_string(),
                deliverables: vec!["A report".to_string()],
                constraints: vec!["Read only".to_string()],
                resources: Vec::new(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn new_delegations_need_a_name_and_adhoc_ones_a_contract() {
        let client = SummonClient::new(create_test_context()).unwrap();
        let named = |name: &str| DelegateParams {
            name: Some(name.to_string()),
            ..adhoc_params()
        };
        for (params, expected) in [
            (
                DelegateParams {
                    name: None,
                    ..adhoc_params()
                },
                "'name' is required",
            ),
            (named("two words"), "'name' must be"),
            (named(&"a".repeat(33)), "'name' must be"),
            (
                DelegateParams {
                    contract: None,
                    ..adhoc_params()
                },
                "'contract' with",
            ),
            (
                DelegateParams {
                    contract: Some(DelegateContract {
                        summary: "Ship it".to_string(),
                        deliverables: Vec::new(),
                        constraints: Vec::new(),
                        resources: Vec::new(),
                    }),
                    ..adhoc_params()
                },
                "'contract.deliverables' must not be empty",
            ),
        ] {
            let error = client.validate_delegate_params(&params).unwrap_err();
            assert!(error.contains(expected), "{params:?}: {error}");
        }

        let from_source = DelegateParams {
            source: Some("deploy".to_string()),
            contract: None,
            ..adhoc_params()
        };
        assert_eq!(client.validate_delegate_params(&from_source), Ok("helper"));
    }

    #[test]
    fn test_validate_delegate_params_rejects_zero_max_turns() {
        let context = create_test_context();
        let client = SummonClient::new(context).unwrap();

        let params = DelegateParams {
            max_turns: Some(0),
            ..adhoc_params()
        };
        let result = client.validate_delegate_params(&params);
        assert_eq!(result, Err("'max_turns' must be at least 1".to_string()));
    }

    #[test]
    fn test_validate_delegate_params_accepts_positive_max_turns() {
        let context = create_test_context();
        let client = SummonClient::new(context).unwrap();

        let params = DelegateParams {
            max_turns: Some(5),
            ..adhoc_params()
        };
        assert!(client.validate_delegate_params(&params).is_ok());
    }

    #[test]
    #[serial]
    fn test_resolve_max_turns_precedence() {
        let config_file = NamedTempFile::new().unwrap();
        let secrets_file = NamedTempFile::new().unwrap();
        let config =
            Config::new_with_file_secrets(config_file.path(), secrets_file.path()).unwrap();
        fs::write(
            config_file.path(),
            "GOOSE_SUBAGENT_MAX_TURNS: 7\nGOOSE_MAX_TURNS: 8\n",
        )
        .unwrap();
        let _env = env_lock::lock_env([
            ("GOOSE_SUBAGENT_MAX_TURNS", Some("99")),
            ("GOOSE_MAX_TURNS", Some("42")),
        ]);

        for (delegate_limit, recipe_limit, expected) in
            [(Some(3), Some(5), 3), (None, Some(5), 5), (None, None, 99)]
        {
            let params = DelegateParams {
                max_turns: delegate_limit,
                ..Default::default()
            };
            let mut recipe = empty_recipe();
            recipe.settings = Some(Settings {
                goose_provider: None,
                goose_model: None,
                temperature: None,
                max_turns: recipe_limit,
            });
            assert_eq!(
                SummonClient::resolve_max_turns(&params, &recipe, &config),
                expected
            );
        }
    }

    #[test]
    #[serial]
    fn test_resolve_max_turns_from_config_file_or_default() {
        let config_file = NamedTempFile::new().unwrap();
        let secrets_file = NamedTempFile::new().unwrap();
        let config =
            Config::new_with_file_secrets(config_file.path(), secrets_file.path()).unwrap();
        let _env = env_lock::lock_env([
            ("GOOSE_SUBAGENT_MAX_TURNS", None::<&str>),
            ("GOOSE_MAX_TURNS", None),
        ]);

        for (contents, expected) in [
            ("", 1000),
            ("GOOSE_MAX_TURNS: 42\n", 42),
            ("GOOSE_SUBAGENT_MAX_TURNS: 7\nGOOSE_MAX_TURNS: 42\n", 7),
        ] {
            fs::write(config_file.path(), contents).unwrap();
            assert_eq!(
                SummonClient::resolve_max_turns(
                    &DelegateParams::default(),
                    &empty_recipe(),
                    &config
                ),
                expected
            );
        }
    }

    fn empty_recipe() -> crate::recipe::Recipe {
        crate::recipe::Recipe {
            version: "1.0.0".to_string(),
            title: String::new(),
            description: String::new(),
            instructions: None,
            prompt: None,
            extensions: None,
            settings: None,
            activities: None,
            author: None,
            parameters: None,
            response: None,
            sub_recipes: None,
            retry: None,
        }
    }

    const PARENT_MODEL: &str = "claude-3-5-sonnet-20241022";
    const OVERRIDE_MODEL: &str = "claude-opus-4-6";
    const PROVIDER: &str = "anthropic";

    fn session_with(parent: oi_kit_providers::model::ModelConfig) -> crate::session::Session {
        crate::session::Session {
            provider_name: Some(PROVIDER.to_string()),
            model_config: Some(parent),
            ..Default::default()
        }
    }

    fn resolve_with_override(
        model: Option<&str>,
        parent: oi_kit_providers::model::ModelConfig,
    ) -> oi_kit_providers::model::ModelConfig {
        let client = SummonClient::new(create_test_context()).unwrap();
        let params = DelegateParams {
            model: model.map(String::from),
            ..Default::default()
        };
        client
            .resolve_model_config(&params, &empty_recipe(), &session_with(parent), PROVIDER)
            .expect("resolve_model_config")
    }

    fn parent_config() -> oi_kit_providers::model::ModelConfig {
        oi_kit_providers::model::ModelConfig::new(PARENT_MODEL).with_canonical_limits(PROVIDER)
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_applies_canonical_limits_to_overridden_model() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
        ]);

        let parent = parent_config();
        let overridden = oi_kit_providers::model::ModelConfig::new(OVERRIDE_MODEL)
            .with_canonical_limits(PROVIDER);
        assert_ne!(parent.reasoning, overridden.reasoning);

        let resolved = resolve_with_override(Some(OVERRIDE_MODEL), parent);

        assert_eq!(resolved.model_name, OVERRIDE_MODEL);
        assert_eq!(resolved.max_tokens, overridden.max_tokens);
        assert_eq!(resolved.reasoning, overridden.reasoning);
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_does_not_inherit_provider_specific_request_params() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
        ]);

        // Parent session is a Claude model with anthropic_beta in request_params.
        // When delegate() overrides to a different model (e.g. Gemini), provider-
        // specific params like anthropic_beta must not bleed through — they would
        // cause a 400 INVALID_ARGUMENT from the target API.
        let mut parent = parent_config();
        parent.request_params = Some(HashMap::from([(
            "anthropic_beta".to_string(),
            serde_json::json!("custom-beta-header"),
        )]));

        let resolved = resolve_with_override(Some(OVERRIDE_MODEL), parent);

        assert_eq!(
            resolved
                .request_params
                .as_ref()
                .and_then(|p| p.get("anthropic_beta")),
            None,
            "anthropic_beta must not be inherited by a child session with a different model"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_inherits_thinking_effort_on_override() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
        ]);

        // Reasoning controls are model-family-agnostic and should be inherited,
        // while provider-specific params like anthropic_beta must not.
        let mut parent = parent_config();
        parent.request_params = Some(HashMap::from([
            ("thinking_effort".to_string(), serde_json::json!("high")),
            ("budget_tokens".to_string(), serde_json::json!(8192)),
            (
                "anthropic_beta".to_string(),
                serde_json::json!("custom-beta-header"),
            ),
        ]));

        let resolved = resolve_with_override(Some(OVERRIDE_MODEL), parent);

        assert_eq!(
            resolved
                .request_params
                .as_ref()
                .and_then(|p| p.get("thinking_effort")),
            Some(&serde_json::json!("high")),
            "thinking_effort should be inherited across model families"
        );
        assert_eq!(
            resolved
                .request_params
                .as_ref()
                .and_then(|p| p.get("budget_tokens")),
            Some(&serde_json::json!(8192)),
            "budget_tokens should be inherited across model families"
        );
        assert_eq!(
            resolved
                .request_params
                .as_ref()
                .and_then(|p| p.get("anthropic_beta")),
            None,
            "anthropic_beta must not be inherited alongside reasoning controls"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_env_var_overrides_params_model() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", Some(OVERRIDE_MODEL)),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let params = DelegateParams {
            model: Some("params-model".to_string()),
            ..Default::default()
        };
        let result = client
            .resolve_model_config(
                &params,
                &empty_recipe(),
                &session_with(parent_config()),
                PROVIDER,
            )
            .expect("resolve_model_config");
        assert_eq!(
            result.model_name, OVERRIDE_MODEL,
            "GOOSE_SUBAGENT_MODEL must take priority over params.model"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_recipe_overrides_env_var() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", Some(OVERRIDE_MODEL)),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let mut recipe = empty_recipe();
        recipe.settings = Some(crate::recipe::Settings {
            goose_provider: None,
            goose_model: Some("recipe-model".to_string()),
            temperature: None,
            max_turns: None,
        });
        let result = client
            .resolve_model_config(
                &DelegateParams::default(),
                &recipe,
                &session_with(parent_config()),
                PROVIDER,
            )
            .expect("resolve_model_config");
        assert_eq!(
            result.model_name, "recipe-model",
            "recipe settings.goose_model must take priority over GOOSE_SUBAGENT_MODEL"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_provider_config_recipe_overrides_env_var() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_PROVIDER", Some("openai")),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
            ("ANTHROPIC_API_KEY", Some("test-key")),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let mut recipe = empty_recipe();
        recipe.settings = Some(crate::recipe::Settings {
            goose_provider: Some(PROVIDER.to_string()),
            goose_model: None,
            temperature: None,
            max_turns: None,
        });
        let (provider_name, _) = client
            .resolve_provider_config(
                &DelegateParams::default(),
                &recipe,
                &session_with(parent_config()),
            )
            .expect("resolve_provider_config");
        assert_eq!(
            provider_name, PROVIDER,
            "recipe settings.goose_provider must take priority over GOOSE_SUBAGENT_PROVIDER"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_recipe_provider_rejects_env_model_of_other_provider() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_PROVIDER", Some("openai")),
            ("GOOSE_SUBAGENT_MODEL", Some("gpt-5.2")),
            ("ANTHROPIC_API_KEY", Some("test-key")),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let mut recipe = empty_recipe();
        recipe.settings = Some(crate::recipe::Settings {
            goose_provider: Some(PROVIDER.to_string()),
            goose_model: None,
            temperature: None,
            max_turns: None,
        });
        let session = crate::session::Session::default();
        let error = client
            .resolve_provider_config(&DelegateParams::default(), &recipe, &session)
            .unwrap_err();
        assert!(error.to_string().contains("No model configured"));
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_env_provider_keeps_matching_params_model() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_PROVIDER", Some(PROVIDER)),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
            ("ANTHROPIC_API_KEY", Some("test-key")),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let params = DelegateParams {
            provider: Some(PROVIDER.to_string()),
            model: Some(OVERRIDE_MODEL.to_string()),
            ..Default::default()
        };
        let (_, result) = client
            .resolve_provider_config(&params, &empty_recipe(), &session_with(parent_config()))
            .expect("resolve_provider_config");

        assert_eq!(result.model_name, OVERRIDE_MODEL);
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_model_config_dynamic_provider_requires_model() {
        let _env = env_lock::lock_env([
            ("GOOSE_CONTEXT_LIMIT", None::<&str>),
            ("GOOSE_MAX_TOKENS", None::<&str>),
            ("GOOSE_SUBAGENT_MODEL", None::<&str>),
        ]);

        let client = SummonClient::new(create_test_context()).unwrap();
        let params = DelegateParams {
            provider: Some("openai".to_string()),
            model: Some("openai-model".to_string()),
            ..Default::default()
        };
        let session = crate::session::Session {
            provider_name: Some("openai".to_string()),
            model_config: Some(oi_kit_providers::model::ModelConfig::new(
                "parent-openai-model",
            )),
            ..Default::default()
        };
        let error = client
            .resolve_model_config(&params, &empty_recipe(), &session, "lmstudio")
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("No model configured for provider 'lmstudio'"));
    }
}
