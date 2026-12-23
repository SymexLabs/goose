use super::agents::Agents;
use super::composer::{Command, Composer, ComposerAction};
use super::dialog::{Dialog, DialogOutcome};
use super::queue::MessageQueue;
use super::screen::Screen;
use super::text::{accent, dim, plain, warning, Frame, Line};
use super::transcript::{error_lines, notice_lines, user_lines, Transcript};
use crate::commands::session::handle_session_rename;
use crate::session::input::{self, InputResult, ModelCommandOptions};
use crate::session::program_status::{self, BlockedKind, ProgramStatus};
use crate::session::{
    editor, find_elicitation_request, find_tool_confirmation, format_elapsed_time,
    log_tool_metrics, maybe_open_credits_top_up_url, output, prompt_elicitation, thinking,
    CliSession,
};
use anyhow::Result;
use crossterm::event::{Event, EventStream, KeyCode, KeyModifiers};
use crossterm::style::Stylize;
use futures::future::{BoxFuture, OptionFuture};
use futures::{FutureExt, StreamExt, TryStreamExt};
use goose::agents::execute_commands::list_commands;
use goose::agents::{
    context_management_unsupported_message, AgentEvent, SessionConfig, COMPACT_TRIGGERS,
};
use goose::config::paths::Paths;
use goose::config::GooseMode;
use goose::conversation::message::Message;
use goose::permission::Permission;
use goose::slash_commands::recipe_slash_command;
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::str::FromStr;
use std::time::{Duration, Instant};
use strum::VariantNames;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

const TICK: Duration = Duration::from_millis(120);
/// Typing must pause this long before a permission dialog accepts keys.
const TYPE_AHEAD_PAUSE: Duration = Duration::from_millis(500);
const NOTICE_DURATION: Duration = Duration::from_secs(2);
const SPINNER: [&str; 6] = ["·", "✢", "✳", "✶", "✻", "✽"];
const EXIT_NOTICE: &str = "Press Ctrl+C again to exit";

const CLI_COMMANDS: [(&str, &str); 13] = [
    ("help", "Show commands and keyboard shortcuts"),
    ("exit", "End the session"),
    ("new", "Start a new session"),
    ("model", "Show or switch the model"),
    ("mode", "Choose when tools need approval"),
    ("rename", "Rename this session"),
    ("extension", "Add a stdio extension"),
    ("builtin", "Add built-in extensions by name"),
    ("prompts", "List extension prompts"),
    ("prompt", "Run an extension prompt"),
    ("skills", "List or load skills"),
    ("edit", "Write a message in your editor"),
    ("t", "Switch the color theme"),
];

const SHORTCUTS: [(&str, &str); 9] = [
    ("Enter", "send; a working goose reads it at its next step"),
    ("Shift+Enter, Ctrl+J, \\Enter", "insert a newline"),
    ("Esc", "interrupt goose"),
    ("Shift+Tab", "cycle the approval mode"),
    ("Ctrl+O", "toggle full tool output"),
    ("Ctrl+G", "edit the message in your editor"),
    ("Ctrl+R", "search history"),
    ("@", "mention a file"),
    ("Ctrl+C twice, Ctrl+D", "exit"),
];

struct Status {
    provider: String,
    model: String,
    mode: GooseMode,
    context_used: usize,
    context_limit: usize,
}

struct Turn {
    started: Instant,
    verb: &'static str,
    output_tokens: i64,
    stopping: bool,
}

enum Stop {
    Interrupted,
    ToolCancelled(String),
    InputCancelled,
    Failed(anyhow::Error),
}

struct App {
    screen: Screen,
    /// Absent while suspended, so it cannot steal input from other prompts.
    events: Option<EventStream>,
    composer: Composer,
    transcript: Transcript,
    agents: Agents,
    queue: MessageQueue,
    status: Status,
    notice: Option<(&'static str, Instant)>,
    turn: Option<Turn>,
    verbose: bool,
    loading_extensions: bool,
}

impl App {
    fn new(status: Status) -> Result<Self> {
        let mut composer = Composer::new(
            Paths::state_dir().join("history.txt"),
            std::env::current_dir()?,
        );
        composer.set_commands(slash_commands());
        Ok(Self {
            screen: Screen::enter()?,
            events: Some(EventStream::new()),
            composer,
            transcript: Transcript::new(),
            agents: Agents::default(),
            queue: MessageQueue::default(),
            status,
            notice: None,
            turn: None,
            verbose: false,
            loading_extensions: false,
        })
    }

    fn suspend(&mut self) -> Result<()> {
        self.events = None;
        Ok(self.screen.suspend()?)
    }

    fn resume(&mut self) -> Result<()> {
        self.screen.resume()?;
        self.events = Some(EventStream::new());
        Ok(())
    }

    async fn next_event(&mut self) -> Result<Event> {
        let event = match &mut self.events {
            Some(events) => events.next().await,
            None => None,
        };
        Ok(event.ok_or_else(|| anyhow::anyhow!("Terminal input closed"))??)
    }

    fn show_error(&mut self, error: &str) {
        let lines = error_lines(error, self.screen.width());
        self.screen.commit(lines);
    }

    fn show_notice(&mut self, notice: &str) {
        let lines = notice_lines(notice, self.screen.width());
        self.screen.commit(lines);
    }

    fn flash(&mut self, notice: &'static str) {
        self.notice = Some((notice, Instant::now()));
    }

    fn push_message(&mut self, message: &Message) {
        let lines = self.transcript.push(message, self.screen.width());
        self.screen.commit(lines);
    }

    fn finish_transcript(&mut self) {
        let lines = self.transcript.finish(self.screen.width());
        self.screen.commit(lines);
    }

    fn handle_event(&mut self, event: Event) -> ComposerAction {
        match event {
            Event::Resize(columns, rows) => self.screen.resize(columns, rows),
            Event::Paste(text) => self.composer.handle_paste(&text),
            Event::Key(key) => {
                let ctrl_c =
                    key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL);
                match self.composer.handle_key(key) {
                    ComposerAction::ToggleVerbose => {
                        self.verbose = !self.verbose;
                        self.transcript.set_verbose(self.verbose);
                        self.flash(if self.verbose {
                            "Full tool output on"
                        } else {
                            "Full tool output off"
                        });
                    }
                    ComposerAction::Interrupt if ctrl_c && self.turn.is_none() => {
                        let armed = self.notice.is_some_and(|(notice, since)| {
                            notice == EXIT_NOTICE && since.elapsed() < NOTICE_DURATION
                        });
                        if armed {
                            return ComposerAction::Exit;
                        }
                        self.flash(EXIT_NOTICE);
                    }
                    action => return action,
                }
            }
            _ => {}
        }
        ComposerAction::None
    }

    async fn ask(&mut self, dialog: &mut Dialog) -> Result<Option<usize>> {
        loop {
            self.draw(Some(dialog))?;
            match self.next_event().await? {
                Event::Resize(columns, rows) => self.screen.resize(columns, rows),
                Event::Key(key) => match dialog.handle_key(key) {
                    DialogOutcome::Pending => {}
                    DialogOutcome::Selected(index) => return Ok(Some(index)),
                    DialogOutcome::Cancelled => return Ok(None),
                },
                _ => {}
            }
        }
    }

    /// The user may be typing a message when a tool needs approval, so keys go to the
    /// composer until the message is sent, and so does all text they start later. Otherwise
    /// an Enter meant for the message would approve the tool call.
    async fn ask_permission(&mut self, dialog: &mut Dialog) -> Result<Option<usize>> {
        let mut typing = true;
        loop {
            self.draw(Some(dialog))?;
            let event = tokio::select! {
                event = self.next_event() => event?,
                _ = tokio::time::sleep(TYPE_AHEAD_PAUSE), if typing && self.composer.text().is_empty() => {
                    typing = false;
                    continue;
                }
            };
            typing = typing || starts_message(&event);
            match event {
                Event::Key(key) if !typing => match dialog.handle_key(key) {
                    DialogOutcome::Pending => {}
                    DialogOutcome::Selected(index) => return Ok(Some(index)),
                    DialogOutcome::Cancelled => return Ok(None),
                },
                event => match self.handle_event(event) {
                    ComposerAction::Submit(input) => self.queue.push(input),
                    ComposerAction::Interrupt | ComposerAction::Exit => return Ok(None),
                    _ => {}
                },
            }
        }
    }

    fn draw(&mut self, dialog: Option<&Dialog>) -> Result<()> {
        let width = self.screen.width();
        let height = self.screen.height();
        let live_rows = if dialog.is_some() { 4 } else { height / 3 };

        let mut frame = Frame {
            lines: self.transcript.live(width, live_rows.max(3)),
            cursor: None,
        };
        // A dialog needs the rows, and names the agent that asks.
        if dialog.is_none() {
            frame.lines.extend(self.agents.rows(width));
        }
        if let Some(turn) = &self.turn {
            frame.lines.push(Line::default());
            frame.lines.push(spinner_line(turn).truncate(width));
        }
        for queued in self.queue.texts().take(3) {
            let first = queued.lines().next().unwrap_or_default();
            frame
                .lines
                .push(Line::new(format!("  queued: {first}"), dim()).truncate(width));
        }
        if dialog.is_some() {
            let draft = self.composer.text();
            if let Some(first) = draft.lines().next() {
                frame.lines.push(
                    Line::new(
                        format!("  typing: {first}  (Enter sends, Ctrl+C clears)"),
                        dim(),
                    )
                    .truncate(width),
                );
            }
        }
        frame.lines.push(Line::default());

        match dialog {
            Some(dialog) => {
                let rows = height.saturating_sub(frame.lines.len() + 1);
                frame.append(dialog.render(width, rows));
            }
            None => {
                frame.append(self.composer.render(width, (height / 3).max(3)));
                frame.lines.push(self.footer(width));
            }
        }
        self.screen.draw(&frame)?;
        Ok(())
    }

    fn footer(&self, width: usize) -> Line {
        let notice = self
            .notice
            .filter(|(_, since)| since.elapsed() < NOTICE_DURATION);
        let mut line = match notice {
            Some((notice, _)) => Line::new(format!("  {notice}"), dim()),
            None => {
                let style = match self.status.mode {
                    GooseMode::Auto => warning(),
                    _ => accent(),
                };
                Line::new(format!("  ⏵⏵ {} mode", self.status.mode), style)
                    .span(" (shift+tab to cycle)", dim())
            }
        };

        let used = (self.status.context_used * 100)
            .checked_div(self.status.context_limit)
            .unwrap_or(0);
        let loading = if self.loading_extensions {
            "loading extensions… · "
        } else {
            ""
        };
        let right = Line::new(
            format!("{loading}{} · {used}% context", self.status.model),
            dim(),
        );
        let gap = width.saturating_sub(line.width() + right.width() + 2);
        if gap > 0 {
            line.push(" ".repeat(gap), plain());
            line.spans.extend(right.spans);
        }
        line.truncate(width)
    }

    fn needs_tick(&self) -> bool {
        self.loading_extensions || self.notice.is_some()
    }

    fn expire_notice(&mut self) {
        self.notice = self
            .notice
            .filter(|(_, since)| since.elapsed() < NOTICE_DURATION);
    }

    fn restore_queue(&mut self) {
        let mut parts = self.queue.drain();
        if parts.is_empty() {
            return;
        }
        let draft = self.composer.text();
        if !draft.is_empty() {
            parts.push(draft);
        }
        self.composer.set_text(&parts.join("\n"));
    }
}

/// Digits choose an option of the dialog.
fn starts_message(event: &Event) -> bool {
    match event {
        Event::Paste(_) => true,
        Event::Key(key) => {
            matches!(key.code, KeyCode::Char(c) if !c.is_ascii_digit())
                && !key
                    .modifiers
                    .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
        }
        _ => false,
    }
}

fn spinner_line(turn: &Turn) -> Line {
    let elapsed = turn.started.elapsed();
    let frame = (elapsed.as_millis() / TICK.as_millis()) as usize % SPINNER.len();
    let verb = if turn.stopping {
        "Stopping"
    } else {
        turn.verb.trim_end_matches(['.', '…'])
    };
    let mut detail = format!(" ({}s", elapsed.as_secs());
    if turn.output_tokens > 0 {
        detail.push_str(&format!(" · ↓ {} tokens", turn.output_tokens));
    }
    detail.push_str(" · esc to interrupt)");
    Line::new(format!("{} {verb}…", SPINNER[frame]), accent()).span(detail, dim())
}

fn slash_commands() -> Vec<Command> {
    let mut commands: Vec<Command> = CLI_COMMANDS
        .iter()
        .map(|(name, description)| Command {
            name: name.to_string(),
            description: description.to_string(),
        })
        .collect();
    commands.extend(list_commands().iter().map(|command| Command {
        name: command.name.to_string(),
        description: command.description.to_string(),
    }));
    commands.extend(
        recipe_slash_command::list_commands()
            .into_iter()
            .map(|mapping| Command {
                name: mapping.command,
                description: "Recipe".to_string(),
            }),
    );
    let mut seen = HashSet::new();
    commands.retain(|command| seen.insert(command.name.clone()));
    commands.sort_by(|a, b| a.name.cmp(&b.name));
    commands
}

fn welcome_lines(status: &Status, width: usize) -> Vec<Line> {
    let cwd = std::env::current_dir().unwrap_or_default();
    let rows = [
        Line::new("✻ ", accent()).span(
            format!("goose v{}", env!("CARGO_PKG_VERSION")),
            plain().bold(),
        ),
        Line::default(),
        Line::new(format!("{} · {}", status.model, status.provider), dim()),
        Line::new(cwd.display().to_string(), dim()),
        Line::new("/help for commands and shortcuts", dim()),
    ];
    let available = width.saturating_sub(4);
    let inner = rows
        .iter()
        .map(Line::width)
        .max()
        .unwrap_or(0)
        .min(available);

    let mut lines = vec![Line::new(format!("╭{}╮", "─".repeat(inner + 2)), accent())];
    for row in rows {
        let row = row.truncate(inner);
        let padding = " ".repeat(inner - row.width());
        let mut line = Line::new("│ ", accent());
        line.spans.extend(row.spans);
        lines.push(line.span(padding, plain()).span(" │", accent()));
    }
    lines.push(Line::new(format!("╰{}╯", "─".repeat(inner + 2)), accent()));
    lines
}

fn help_lines(width: usize) -> Vec<Line> {
    let mut lines = vec![Line::default(), Line::new("Commands", plain().bold())];
    lines.extend(slash_commands().iter().map(|command| {
        Line::new(format!("  /{:<12}", command.name), accent())
            .span(format!(" {}", command.description), dim())
            .truncate(width)
    }));
    lines.push(Line::default());
    lines.push(Line::new("Shortcuts", plain().bold()));
    lines.extend(SHORTCUTS.iter().map(|(keys, action)| {
        Line::new(format!("  {keys:<29}"), accent())
            .span(format!(" {action}"), dim())
            .truncate(width)
    }));
    lines
}

fn skill_lines(width: usize) -> Vec<Line> {
    let cwd = std::env::current_dir().unwrap_or_default();
    let mut skills = goose::skills::list_installed_skills(Some(&cwd));
    if skills.is_empty() {
        return notice_lines("No skills available", width);
    }
    skills.sort_by(|a, b| a.name.cmp(&b.name));
    let mut lines = vec![Line::default()];
    lines.extend(skills.iter().map(|skill| {
        let description = skill.description.split_whitespace().collect::<Vec<_>>();
        Line::new(format!("  {}", skill.name), accent())
            .span(format!("  {}", description.join(" ")), dim())
            .truncate(width)
    }));
    lines
}

fn next_mode(mode: GooseMode) -> GooseMode {
    match mode {
        GooseMode::Auto => GooseMode::SmartApprove,
        GooseMode::SmartApprove => GooseMode::Approve,
        GooseMode::Approve => GooseMode::Auto,
    }
}

impl CliSession {
    pub(in crate::session) async fn run_tui(&mut self, prompt: Option<String>) -> Result<()> {
        let mut app = App::new(self.tui_status().await?)?;
        app.loading_extensions = self.extension_loading.is_some();
        let welcome = welcome_lines(&app.status, app.screen.width());
        app.screen.commit(welcome);
        for message in self.messages.iter() {
            app.push_message(message);
        }
        app.finish_transcript();
        if let Some(prompt) = prompt {
            app.queue.push(prompt);
        }

        let mut announce_idle = true;
        loop {
            if self
                .extension_loading
                .as_ref()
                .is_some_and(|handle| handle.is_finished())
            {
                self.tui_load_extensions(&mut app).await?;
            }
            if let Some(input) = app.queue.pop_front() {
                if self.tui_submit(&mut app, input).await?.is_break() {
                    return Ok(());
                }
                self.tui_refresh_status(&mut app).await;
                announce_idle = true;
                continue;
            }
            if announce_idle {
                output::run_status_hook("waiting");
                program_status::report_idle();
                announce_idle = false;
            }

            app.draw(None)?;
            let ticking = app.needs_tick();
            let event = tokio::select! {
                event = app.next_event() => event?,
                _ = tokio::time::sleep(TICK), if ticking => {
                    app.expire_notice();
                    continue;
                }
            };
            match app.handle_event(event) {
                ComposerAction::Submit(input) => app.queue.push(input),
                ComposerAction::Exit => return Ok(()),
                ComposerAction::CycleMode => {
                    let mode = next_mode(app.status.mode);
                    match self
                        .services
                        .update_goose_mode(mode, &self.session_id)
                        .await
                    {
                        Ok(()) => app.status.mode = mode,
                        Err(error) => app.show_error(&error.to_string()),
                    }
                }
                ComposerAction::OpenEditor => {
                    let draft = app.composer.text();
                    if let Some(text) = self.tui_edit(&mut app, Some(&draft))? {
                        app.composer.set_text(&text);
                    }
                }
                ComposerAction::None
                | ComposerAction::Interrupt
                | ComposerAction::ToggleVerbose => {}
            }
        }
    }

    async fn tui_status(&self) -> Result<Status> {
        let session = self.get_session().await?;
        let provider = self.services.provider(&self.session_id).await?;
        let model = self
            .services
            .model_config_for_session(&self.session_id)
            .await?
            .model_name;
        let context_limit =
            goose::context_limit::get_context_limit(provider.as_ref(), &model).await?;
        Ok(Status {
            provider: provider.get_name().to_string(),
            model,
            mode: session.goose_mode,
            context_used: session.usage.total_tokens.unwrap_or(0).max(0) as usize,
            context_limit,
        })
    }

    async fn tui_refresh_status(&self, app: &mut App) {
        match self.tui_status().await {
            Ok(status) => app.status = status,
            Err(error) => app.show_error(&error.to_string()),
        }
    }

    async fn tui_load_extensions(&mut self, app: &mut App) -> Result<()> {
        if self.extension_loading.is_none() {
            return Ok(());
        }
        app.suspend()?;
        let loaded = self.ensure_extensions_loaded(true).await;
        app.resume()?;
        app.loading_extensions = false;
        loaded
    }

    fn tui_edit(&self, app: &mut App, prefill: Option<&str>) -> Result<Option<String>> {
        let Some(command) = editor::resolve_editor_command() else {
            app.show_error("No editor found. Set $VISUAL or $EDITOR in your shell.");
            return Ok(None);
        };
        let conversation = self.conversation_strings();
        let conversation: Vec<&str> = conversation.iter().map(String::as_str).collect();
        app.suspend()?;
        let edited = editor::get_editor_input(&command, &conversation, prefill);
        app.resume()?;
        match edited {
            Ok((text, true)) => Ok(Some(text)),
            Ok((_, false)) => Ok(None),
            Err(error) => {
                app.show_error(&format!("Failed to open editor: {error}"));
                Ok(None)
            }
        }
    }

    async fn tui_submit(&mut self, app: &mut App, input: String) -> Result<ControlFlow<()>> {
        let lines = user_lines(&input, app.screen.width());
        app.screen.commit(lines);
        self.tui_load_extensions(app).await?;

        let trimmed = input.trim();
        let command = match trimmed {
            "/help" | "/?" => {
                let lines = help_lines(app.screen.width());
                app.screen.commit(lines);
                return Ok(ControlFlow::Continue(()));
            }
            "/mode" => {
                let Some(mode) = self.tui_pick_mode(app).await? else {
                    return Ok(ControlFlow::Continue(()));
                };
                Some(InputResult::GooseMode(mode))
            }
            _ if trimmed.starts_with('/') => {
                // Some commands print usage errors while being parsed.
                app.suspend()?;
                let command = input::handle_slash_command(trimmed);
                app.resume()?;
                command
            }
            _ => None,
        };

        match command {
            Some(InputResult::Exit) => return Ok(ControlFlow::Break(())),
            None => {
                self.push_message(Message::user().with_text(&input));
                self.tui_turn(app).await?;
            }
            Some(InputResult::Edit(prefill)) => {
                if let Some(text) = self.tui_edit(app, prefill.as_deref())? {
                    let lines = user_lines(&text, app.screen.width());
                    app.screen.commit(lines);
                    self.push_message(Message::user().with_text(&text));
                    self.tui_turn(app).await?;
                }
            }
            Some(InputResult::LoadSkills(names)) => {
                self.push_load_skills_request(&names);
                self.tui_turn(app).await?;
            }
            Some(InputResult::ListSkills) => {
                let lines = skill_lines(app.screen.width());
                app.screen.commit(lines);
            }
            Some(InputResult::Compact) => self.tui_compact(app).await?,
            Some(InputResult::PromptCommand(options)) => {
                app.suspend()?;
                let ready = self.prepare_prompt_command(options).await;
                app.resume()?;
                match ready {
                    Ok(true) => self.tui_turn(app).await?,
                    Ok(false) => {}
                    Err(error) => app.show_error(&error.to_string()),
                }
            }
            Some(InputResult::Model(options))
                if options.provider.is_none() && options.model.is_none() =>
            {
                let options = self.tui_pick_model(app).await?;
                self.tui_run_command(app, InputResult::Model(options))
                    .await?;
            }
            Some(command) => self.tui_run_command(app, command).await?,
        }
        Ok(ControlFlow::Continue(()))
    }

    async fn tui_pick_mode(&self, app: &mut App) -> Result<Option<String>> {
        let items = GooseMode::VARIANTS
            .iter()
            .map(|name| {
                let hint = GooseMode::from_str(name)
                    .ok()
                    .and_then(|mode| strum::EnumMessage::get_message(&mode))
                    .unwrap_or_default();
                (name.to_string(), hint.to_string())
            })
            .collect();
        let current = app.status.mode.to_string();
        let selected = GooseMode::VARIANTS
            .iter()
            .position(|name| *name == current)
            .unwrap_or(0);
        let mut dialog = Dialog::select("Approval mode", items, selected);
        Ok(app
            .ask(&mut dialog)
            .await?
            .map(|index| GooseMode::VARIANTS[index].to_string()))
    }

    async fn tui_pick_model(&self, app: &mut App) -> Result<ModelCommandOptions> {
        let models = {
            let cache = self.completion_cache.read().unwrap();
            cache
                .provider_models
                .get(&cache.current_session_provider)
                .cloned()
                .unwrap_or_default()
        };
        if models.is_empty() {
            return Ok(ModelCommandOptions::default());
        }
        let selected = models
            .iter()
            .position(|model| *model == app.status.model)
            .unwrap_or(0);
        let items = models
            .iter()
            .map(|model| {
                let hint = if *model == app.status.model {
                    "current"
                } else {
                    ""
                };
                (model.clone(), hint.to_string())
            })
            .collect();
        let mut dialog = Dialog::select("Model", items, selected);
        let model = app
            .ask(&mut dialog)
            .await?
            .map(|index| models[index].clone());
        Ok(ModelCommandOptions {
            provider: None,
            model,
        })
    }

    async fn tui_compact(&mut self, app: &mut App) -> Result<()> {
        let provider = match self.services.provider(&self.session_id).await {
            Ok(provider) => provider,
            Err(error) => {
                app.show_error(&error.to_string());
                return Ok(());
            }
        };
        if provider.manages_own_context() {
            app.show_error(&context_management_unsupported_message(
                "compact",
                provider.get_name(),
            ));
            return Ok(());
        }
        let mut dialog = Dialog::select(
            "Compact this conversation?",
            vec![
                (
                    "Yes".to_string(),
                    "condense the message history".to_string(),
                ),
                ("No".to_string(), String::new()),
            ],
            0,
        );
        if app.ask(&mut dialog).await? == Some(0) {
            self.push_message(Message::user().with_text(COMPACT_TRIGGERS[0]));
            self.tui_turn(app).await?;
        }
        Ok(())
    }

    /// Runs a command that prints its own output, in the normal terminal so the
    /// output lands in the scrollback.
    async fn tui_run_command(&mut self, app: &mut App, command: InputResult) -> Result<()> {
        app.suspend()?;
        let result = match command {
            InputResult::AddExtension(command) => {
                match self.add_extension(command.clone()).await {
                    Ok(()) => output::render_extension_success(&command),
                    Err(error) => output::render_extension_error(&command, &error.to_string()),
                }
                Ok(())
            }
            InputResult::AddBuiltin(names) => {
                match self.add_builtin(names.clone()).await {
                    Ok(()) => output::render_builtin_success(&names),
                    Err(error) => output::render_builtin_error(&names, &error.to_string()),
                }
                Ok(())
            }
            InputResult::ListPrompts(extension) => self
                .list_prompts(extension)
                .await
                .map(|prompts| output::render_prompts(&prompts)),
            InputResult::ToggleTheme => {
                self.handle_toggle_theme();
                Ok(())
            }
            InputResult::SelectTheme(theme) => {
                self.handle_select_theme(&theme);
                Ok(())
            }
            InputResult::ToggleFullToolOutput => {
                app.verbose = !app.verbose;
                app.transcript.set_verbose(app.verbose);
                Ok(())
            }
            InputResult::GooseMode(mode) => self.handle_goose_mode(&mode).await,
            InputResult::Model(options) => self.handle_model(options).await,
            InputResult::Clear => self.handle_clear().await,
            InputResult::New => self.handle_new().await,
            InputResult::Rename(name) => handle_session_rename(self.session_id.clone(), name).await,
            InputResult::Retry => Ok(()),
            InputResult::Message(_)
            | InputResult::Exit
            | InputResult::Edit(_)
            | InputResult::LoadSkills(_)
            | InputResult::ListSkills
            | InputResult::Compact
            | InputResult::PromptCommand(_) => unreachable!("handled by tui_submit"),
        };
        app.resume()?;
        if let Err(error) = result {
            app.show_error(&error.to_string());
        }
        Ok(())
    }

    /// Streams the response to the last message in the conversation.
    async fn tui_turn(&mut self, app: &mut App) -> Result<()> {
        let Some(user_message) = self.messages.last().cloned() else {
            return Ok(());
        };
        let services = self.services.clone();
        let session_config = SessionConfig {
            id: self.session_id.clone(),
            schedule_id: self.scheduled_job_id.clone(),
            max_turns: self.max_turns,
        };
        let cancel = CancellationToken::new();
        // Raw mode delivers Ctrl+C as a key; this covers prompts shown while suspended.
        let _signal_handler = AbortOnDropHandle::new(tokio::spawn({
            let cancel = cancel.clone();
            async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    cancel.cancel();
                }
            }
        }));

        program_status::report(ProgramStatus::Working, None);
        output::run_status_hook("thinking");
        app.turn = Some(Turn {
            started: Instant::now(),
            verb: thinking::get_random_thinking_message(),
            output_tokens: 0,
            stopping: false,
        });

        let mut stream = Box::pin(
            futures::stream::once(services.reply(
                user_message,
                session_config.clone(),
                Some(cancel.clone()),
            ))
            .try_flatten(),
        );
        let mut stop: Option<Stop> = None;
        // Runs alongside the stream: it waits for a lock that the turn also takes, so
        // awaiting it while the stream is not polled could deadlock.
        let mut steering: Option<BoxFuture<'_, Result<()>>> = None;
        let mut has_prompted_elicitation = false;
        let mut prompted_credits_urls = HashSet::new();
        let mut tick = tokio::time::interval(TICK);

        loop {
            if let Some(turn) = &mut app.turn {
                turn.stopping = stop.is_some();
            }
            if stop.is_none() && steering.is_none() {
                steering = app
                    .queue
                    .next_steer()
                    .map(|message| services.steer(&session_config.id, message).boxed());
            }
            app.draw(None)?;

            let item = tokio::select! {
                item = stream.next() => item,
                Some(steered) = OptionFuture::from(steering.as_mut()) => {
                    steering = None;
                    if let Err(error) = steered {
                        app.show_error(&error.to_string());
                    }
                    continue;
                }
                event = app.next_event() => {
                    match app.handle_event(event?) {
                        ComposerAction::Submit(input) => app.queue.push(input),
                        ComposerAction::Interrupt | ComposerAction::Exit => {
                            if stop.is_some() {
                                break;
                            }
                            stop = Some(Stop::Interrupted);
                            cancel.cancel();
                        }
                        ComposerAction::CycleMode | ComposerAction::OpenEditor => {
                            app.flash("Not available while goose is working");
                        }
                        ComposerAction::None | ComposerAction::ToggleVerbose => {}
                    }
                    continue;
                }
                _ = cancel.cancelled(), if stop.is_none() => {
                    stop = Some(Stop::Interrupted);
                    continue;
                }
                _ = tick.tick() => {
                    app.expire_notice();
                    continue;
                }
            };

            match item {
                None => break,
                Some(Err(error)) => {
                    cancel.cancel();
                    stop.get_or_insert(Stop::Failed(error));
                    break;
                }
                Some(Ok(AgentEvent::Message(message))) => {
                    if app.agents.track(&message) {
                        continue;
                    }
                    if let Some(request) = find_tool_confirmation(&message) {
                        if stop.is_some() {
                            continue;
                        }
                        program_status::report(
                            ProgramStatus::Blocked(BlockedKind::Permission),
                            Some(&request.tool_name),
                        );
                        output::emit_attention_bell();
                        let mut dialog =
                            Dialog::permission(&request, app.agents.asking(&request.id));
                        let permission = app
                            .ask_permission(&mut dialog)
                            .await?
                            .and_then(|index| dialog.permission_at(index))
                            .unwrap_or(Permission::Cancel);
                        app.agents.answered(&request.id);
                        program_status::report(ProgramStatus::Working, None);
                        let cancelled = permission == Permission::Cancel;
                        if let Err(error) = services
                            .submit_tool_confirmation(&self.session_id, &request.id, permission)
                            .await
                        {
                            stop = Some(Stop::Failed(error));
                            cancel.cancel();
                        } else if cancelled {
                            stop = Some(Stop::ToolCancelled(request.id));
                            cancel.cancel();
                        }
                    } else if let Some(request) = find_elicitation_request(&message) {
                        if stop.is_some() {
                            continue;
                        }
                        if let Some(agent) = app.agents.asking(&request.0) {
                            let notice = format!("{agent} asks for your input");
                            app.show_notice(&notice);
                        }
                        app.agents.answered(&request.0);
                        app.suspend()?;
                        let cancelled = prompt_elicitation(
                            &services,
                            &mut self.messages,
                            &session_config,
                            &cancel,
                            request,
                            &mut has_prompted_elicitation,
                        )
                        .await;
                        app.resume()?;
                        match cancelled {
                            Ok(false) => {}
                            Ok(true) => {
                                stop = Some(Stop::InputCancelled);
                                cancel.cancel();
                            }
                            Err(error) => {
                                app.show_error(&format!("Failed to collect input: {error}"));
                                stop = Some(Stop::InputCancelled);
                                cancel.cancel();
                            }
                        }
                    } else {
                        if let Some(id) = message.id.as_deref().filter(|_| message.metadata.steer) {
                            app.queue.delivered(id);
                        }
                        log_tool_metrics(&message, &self.messages);
                        app.push_message(&message);
                        if output::get_credits_top_up_url(&message).is_some() {
                            app.suspend()?;
                            maybe_open_credits_top_up_url(
                                &message,
                                true,
                                &mut prompted_credits_urls,
                            );
                            app.resume()?;
                        }
                        self.messages.push(message);
                    }
                }
                Some(Ok(AgentEvent::Usage(usage))) => {
                    let lines = app.transcript.end_response(app.screen.width());
                    app.screen.commit(lines);
                    if let Some(turn) = &mut app.turn {
                        turn.output_tokens += usage.usage.output_tokens.unwrap_or(0);
                    }
                }
                Some(Ok(AgentEvent::MessageUsage { .. })) => {}
                Some(Ok(AgentEvent::McpNotification((request_id, notification)))) => {
                    app.transcript.notification(&request_id, &notification);
                }
                Some(Ok(AgentEvent::HistoryReplaced(conversation))) => {
                    self.messages = conversation;
                }
            }
        }
        // Only once neither can move a message anymore does the queue know what was read.
        drop(steering);
        drop(stream);
        services.discard_pending_steers(&self.session_id);
        app.queue.end_turn();
        app.agents.clear();

        app.finish_transcript();
        let elapsed = app.turn.take().map(|turn| turn.started.elapsed());
        let failed = matches!(stop, Some(Stop::Failed(_)))
            || self
                .messages
                .last()
                .is_some_and(|message| message.error_kind().is_some());
        let stopped = stop.is_some();
        match stop {
            None => {
                if let Some(elapsed) = elapsed {
                    app.screen.commit(vec![
                        Line::default(),
                        Line::new(
                            format!("✻ Worked for {}", format_elapsed_time(elapsed)),
                            dim(),
                        ),
                    ]);
                }
            }
            Some(Stop::Interrupted) => {
                self.repair_interrupted_messages(true);
                app.show_notice("Interrupted · What should goose do instead?");
            }
            Some(Stop::ToolCancelled(request_id)) => {
                self.record_cancelled_tool_call(request_id).await?;
                app.show_notice("Tool call cancelled · What should goose do instead?");
            }
            Some(Stop::InputCancelled) => {}
            Some(Stop::Failed(error)) => {
                self.repair_interrupted_messages(false);
                app.show_error(&error.to_string());
            }
        }
        if stopped {
            app.restore_queue();
        }

        output::emit_attention_bell();
        program_status::report(
            if failed {
                ProgramStatus::Error
            } else if stopped {
                ProgramStatus::Idle
            } else {
                ProgramStatus::Done
            },
            None,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn welcome_box_fits_narrow_terminals() {
        let status = Status {
            provider: "provider".to_string(),
            model: "a-very-long-model-name-that-does-not-fit".to_string(),
            mode: GooseMode::Auto,
            context_used: 0,
            context_limit: 0,
        };
        for line in welcome_lines(&status, 24) {
            assert_eq!(line.width(), 24, "{}", line.text());
        }
    }

    #[test]
    fn mode_cycle_visits_every_mode() {
        let mut mode = GooseMode::Auto;
        let mut seen = HashSet::new();
        for _ in 0..GooseMode::VARIANTS.len() {
            seen.insert(mode.to_string());
            mode = next_mode(mode);
        }
        assert_eq!(seen.len(), GooseMode::VARIANTS.len());
        assert_eq!(mode, GooseMode::Auto);
    }
}
