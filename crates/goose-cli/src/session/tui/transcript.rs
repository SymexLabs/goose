use crossterm::style::{ContentStyle, Stylize};
use goose::agents::platform_extensions::developer::shell::parse_shell_output_notification;
use goose::agents::SUBAGENT_TOOL_REQUEST_TYPE;
use goose::config::Config;
use goose::conversation::message::{
    Message, MessageContent, SystemNotificationContent, SystemNotificationType, ToolRequest,
    ToolResponse,
};
use oi_kit_agent::final_output::FINAL_OUTPUT_TOOL_NAME;
use rmcp::model::{ContentBlock, JsonObject, Role, ServerNotification};
use serde_json::Value;
use similar::{ChangeTag, TextDiff};
use std::cell::RefCell;

use super::super::{format_logging_notification, output};
use super::markdown::{block_boundaries, nest, render_markdown};
use super::text::{danger, dim, plain, sanitize, success, warning, Line};

const LEGACY_FINAL_OUTPUT_TOOL_NAME: &str = "recipe__final_output";
const BULLET: &str = "⏺ ";
const RESULT_ROWS: usize = 4;
const DIFF_ROWS: usize = 20;
const DIFF_CONTEXT_LINES: usize = 3;

struct RunningTool {
    request: ToolRequest,
    status: Option<String>,
}

pub struct Transcript {
    verbose: bool,
    min_priority: f32,
    /// Assistant text whose last markdown block may still grow.
    text: String,
    text_started: bool,
    /// Rendered `text` and its width: the live region is redrawn far more often than text arrives.
    tail: RefCell<Option<(usize, Vec<Line>)>>,
    thinking: Option<String>,
    status: Option<String>,
    tools: Vec<RunningTool>,
    /// Notices from subagents that arrived in the middle of the assistant's text.
    held_notices: Vec<String>,
}

impl Transcript {
    pub fn new() -> Self {
        Self::with_min_priority(
            Config::global()
                .get_param::<f32>("GOOSE_CLI_MIN_PRIORITY")
                .unwrap_or(output::DEFAULT_MIN_PRIORITY),
        )
    }

    fn with_min_priority(min_priority: f32) -> Self {
        Self {
            verbose: false,
            min_priority,
            text: String::new(),
            text_started: false,
            tail: RefCell::default(),
            thinking: None,
            status: None,
            tools: Vec::new(),
            held_notices: Vec::new(),
        }
    }

    pub fn set_verbose(&mut self, verbose: bool) {
        self.verbose = verbose;
    }

    pub fn push(&mut self, message: &Message, width: usize) -> Vec<Line> {
        let mut rows = Vec::new();
        if !message.is_user_visible() || message.is_turn_context() {
            return rows;
        }
        let message = message.user_visible_content();
        if !message.content.is_empty() {
            self.status = None;
        }

        for content in &message.content {
            match content {
                MessageContent::Text(text) if message.role == Role::User => {
                    self.end_cell(width, &mut rows);
                    rows.extend(user_lines(&text.text, width));
                }
                MessageContent::Text(text) => self.push_text(&text.text, width, &mut rows),
                MessageContent::Thinking(thinking) => {
                    if !thinking.thinking.is_empty() {
                        self.push_thinking(&thinking.thinking, width, &mut rows);
                    }
                }
                MessageContent::RedactedThinking(_) => self.push_thinking("", width, &mut rows),
                MessageContent::ToolRequest(request) => {
                    self.end_cell(width, &mut rows);
                    if !is_final_output(request) {
                        self.tools.push(RunningTool {
                            request: request.clone(),
                            status: None,
                        });
                    }
                }
                MessageContent::ToolResponse(response) => {
                    self.end_cell(width, &mut rows);
                    let tool = self
                        .tools
                        .iter()
                        .position(|tool| tool.request.id == response.id);
                    if let Some(index) = tool {
                        let tool = self.tools.remove(index);
                        rows.extend(self.finished_tool(&tool.request, response, width));
                    }
                }
                MessageContent::Image(_) | MessageContent::Document(_) => {
                    self.end_cell(width, &mut rows);
                    let label = content.to_string();
                    rows.extend(match message.role {
                        Role::User => user_lines(&label, width),
                        Role::Assistant => notice_lines(&label, width),
                    });
                }
                MessageContent::SystemNotification(notification) => {
                    match notification.notification_type {
                        SystemNotificationType::ThinkingMessage
                        | SystemNotificationType::ProgressMessage => {
                            self.status = Some(notification.msg.clone());
                        }
                        SystemNotificationType::InlineMessage
                            if self.text_started || !self.text.is_empty() =>
                        {
                            self.held_notices.push(notification.msg.clone());
                        }
                        SystemNotificationType::InlineMessage => {
                            self.end_cell(width, &mut rows);
                            rows.extend(notice_lines(&notification.msg, width));
                        }
                        SystemNotificationType::CreditsExhausted => {
                            self.end_cell(width, &mut rows);
                            rows.extend(credits_lines(notification, width));
                        }
                    }
                }
                MessageContent::Error(error) => {
                    self.end_cell(width, &mut rows);
                    rows.extend(error_lines(&error.message, width));
                }
                MessageContent::ToolConfirmationRequest(_) | MessageContent::ActionRequired(_) => {}
            }
        }

        if message.metadata.output_token_limit_reached {
            self.end_cell(width, &mut rows);
            rows.extend(marked_lines(
                Line::new("! ", warning()),
                "The response reached the model's output token limit and may be incomplete.",
                warning(),
                width,
            ));
        }
        rows
    }

    #[expect(deprecated)]
    pub fn notification(&mut self, tool_request_id: &str, notification: &ServerNotification) {
        let Some(tool) = self
            .tools
            .iter_mut()
            .find(|tool| tool.request.id == tool_request_id)
        else {
            return;
        };
        let text = match notification {
            ServerNotification::LoggingMessageNotification(log) => {
                subagent_tool_call(&log.params.data)
                    .unwrap_or_else(|| format_logging_notification(&log.params.data, false).0)
            }
            ServerNotification::ProgressNotification(progress) => {
                let params = &progress.params;
                match (&params.message, params.total) {
                    (Some(message), _) => message.clone(),
                    (None, Some(total)) => format!("{}/{}", params.progress, total),
                    (None, None) => params.progress.to_string(),
                }
            }
            ServerNotification::CustomNotification(custom) => {
                match parse_shell_output_notification(custom) {
                    Some(params) => params
                        .chunks
                        .into_iter()
                        .map(|chunk| chunk.output)
                        .collect(),
                    None => return,
                }
            }
            _ => return,
        };
        let last_line = text
            .lines()
            .rev()
            .map(sanitize)
            .find(|line| !line.trim().is_empty());
        if last_line.is_some() {
            tool.status = last_line;
        }
    }

    pub fn live(&self, width: usize, max_rows: usize) -> Vec<Line> {
        let mut rows = Vec::new();
        if let Some(thinking) = &self.thinking {
            rows.extend(thinking_rows(thinking, self.verbose, width));
        }
        rows.extend(self.tail_rows(width));
        for notice in &self.held_notices {
            rows.extend(notice_lines(notice, width));
        }
        for tool in &self.tools {
            let status = tool.status.as_deref().unwrap_or("Running…");
            rows.extend(tool_rows(&tool.request, dim(), width, |width| {
                vec![Line::new(status.trim(), dim()).truncate(width)]
            }));
        }
        if let Some(status) = &self.status {
            rows.extend(marked_lines(Line::new("✻ ", dim()), status, dim(), width));
        }
        rows.split_off(rows.len().saturating_sub(max_rows))
    }

    /// The model finished one response, while the turn may go on.
    pub fn end_response(&mut self, width: usize) -> Vec<Line> {
        let mut rows = Vec::new();
        self.end_cell(width, &mut rows);
        rows
    }

    pub fn finish(&mut self, width: usize) -> Vec<Line> {
        let mut rows = Vec::new();
        self.end_cell(width, &mut rows);
        for tool in self.tools.drain(..) {
            rows.extend(tool_rows(&tool.request, dim(), width, |width| {
                vec![Line::new("Interrupted", dim()).truncate(width)]
            }));
        }
        self.status = None;
        rows
    }

    fn push_text(&mut self, delta: &str, width: usize, rows: &mut Vec<Line>) {
        if delta.is_empty() || (self.thinking.is_some() && delta.trim().is_empty()) {
            return;
        }
        self.end_thinking(width, rows);
        self.text.push_str(delta);
        *self.tail.get_mut() = None;
        // Only a finished line can complete a block.
        if !delta.contains('\n') {
            return;
        }

        let mut start = 0;
        for end in block_boundaries(&self.text) {
            let rest = self.text.split_off(end - start);
            let block = std::mem::replace(&mut self.text, rest);
            self.commit_text(&block, width, rows);
            start = end;
        }
    }

    fn push_thinking(&mut self, delta: &str, width: usize, rows: &mut Vec<Line>) {
        self.end_text(width, rows);
        self.thinking
            .get_or_insert_with(String::new)
            .push_str(delta);
    }

    fn commit_text(&mut self, block: &str, width: usize, rows: &mut Vec<Line>) {
        let block = text_rows(block, self.text_started, width);
        self.text_started |= !block.is_empty();
        rows.extend(block);
    }

    fn end_text(&mut self, width: usize, rows: &mut Vec<Line>) {
        let text = std::mem::take(&mut self.text);
        self.commit_text(&text, width, rows);
        self.text_started = false;
        *self.tail.get_mut() = None;
    }

    fn end_thinking(&mut self, width: usize, rows: &mut Vec<Line>) {
        if let Some(thinking) = self.thinking.take() {
            rows.extend(thinking_rows(&thinking, self.verbose, width));
        }
    }

    fn end_cell(&mut self, width: usize, rows: &mut Vec<Line>) {
        self.end_thinking(width, rows);
        self.end_text(width, rows);
        for notice in self.held_notices.drain(..) {
            rows.extend(notice_lines(&notice, width));
        }
    }

    fn tail_rows(&self, width: usize) -> Vec<Line> {
        let mut tail = self.tail.borrow_mut();
        match &*tail {
            Some((rendered_width, rows)) if *rendered_width == width => rows.clone(),
            _ => {
                let rows = text_rows(&self.text, self.text_started, width);
                *tail = Some((width, rows.clone()));
                rows
            }
        }
    }

    fn finished_tool(
        &self,
        request: &ToolRequest,
        response: &ToolResponse,
        width: usize,
    ) -> Vec<Line> {
        let (failed, text) = match &response.tool_result {
            Ok(result) => (
                result.is_error == Some(true),
                self.result_text(&result.content),
            ),
            Err(error) => (true, error.message.to_string()),
        };
        let bullet = if failed { danger() } else { success() };
        let limit = |rows| if self.verbose { usize::MAX } else { rows };

        tool_rows(request, bullet, width, |width| {
            if let Some(change) = file_change(request).filter(|_| !failed) {
                let (summary, lines) = diff_lines(&change);
                let mut rows = vec![summary.truncate(width)];
                rows.extend(collapse(lines, width, limit(DIFF_ROWS)));
                return rows;
            }
            let text = text.trim_end().trim_start_matches(['\r', '\n']);
            if text.is_empty() {
                return vec![Line::new("(no output)", dim()).truncate(width)];
            }
            let style = if failed { danger() } else { plain() };
            let lines = text.lines().map(|line| Line::new(line, style));
            collapse(lines, width, limit(RESULT_ROWS))
        })
    }

    fn result_text(&self, content: &[ContentBlock]) -> String {
        let mut parts = Vec::new();
        for block in content {
            let (annotations, text) = match block {
                ContentBlock::Text(text) => (&text.annotations, text.text.clone()),
                ContentBlock::Image(image) => {
                    (&image.annotations, format!("[Image: {}]", image.mime_type))
                }
                _ => continue,
            };
            let priority = annotations.as_ref().and_then(|a| a.priority).unwrap_or(0.0);
            if priority >= self.min_priority {
                parts.push(text);
            }
        }
        parts.join("\n")
    }
}

/// Like every cell, starts with a blank row.
pub fn user_lines(text: &str, width: usize) -> Vec<Line> {
    marked_lines(Line::new("> ", dim()), text, dim(), width)
}

pub fn error_lines(text: &str, width: usize) -> Vec<Line> {
    marked_lines(Line::new(BULLET, danger()), text, danger(), width)
}

pub fn notice_lines(text: &str, width: usize) -> Vec<Line> {
    marked_lines(Line::new("· ", dim()), text, plain(), width)
}

fn credits_lines(notification: &SystemNotificationContent, width: usize) -> Vec<Line> {
    let url = notification
        .data
        .as_ref()
        .and_then(|data| data.get("top_up_url"))
        .and_then(Value::as_str);
    let text = match url {
        Some(url) => format!("{}\nTop up: {url}", notification.msg),
        None => notification.msg.clone(),
    };
    marked_lines(Line::new("! ", warning()), &text, warning(), width)
}

fn cell(rows: Vec<Line>) -> Vec<Line> {
    if rows.is_empty() {
        return rows;
    }
    let mut cell = Vec::with_capacity(rows.len() + 1);
    cell.push(Line::default());
    cell.extend(rows);
    cell
}

fn marked_lines(marker: Line, text: &str, style: ContentStyle, width: usize) -> Vec<Line> {
    cell(nest(width, &marker, &Line::raw("  "), |width| {
        text.trim_end()
            .lines()
            .flat_map(|line| Line::new(line, style).wrap(width, 0))
            .collect()
    }))
}

fn text_rows(text: &str, continued: bool, width: usize) -> Vec<Line> {
    let indent = Line::raw("  ");
    let first = if continued {
        indent.clone()
    } else {
        Line::raw(BULLET)
    };
    cell(nest(width, &first, &indent, |width| {
        render_markdown(text, width)
    }))
}

fn thinking_rows(thinking: &str, verbose: bool, width: usize) -> Vec<Line> {
    let style = dim().italic();
    let mut rows = vec![Line::new("✻ Thinking…", style).truncate(width)];
    if verbose {
        let indent = Line::raw("  ");
        rows.extend(nest(width, &indent, &indent, |width| {
            thinking
                .trim()
                .lines()
                .flat_map(|line| Line::new(line, style).wrap(width, 0))
                .collect()
        }));
    }
    cell(rows)
}

fn tool_rows(
    request: &ToolRequest,
    bullet: ContentStyle,
    width: usize,
    result: impl FnOnce(usize) -> Vec<Line>,
) -> Vec<Line> {
    let mut rows = vec![tool_header(request, bullet, width)];
    rows.extend(nest(
        width,
        &Line::new("  ⎿  ", dim()),
        &Line::raw("     "),
        result,
    ));
    cell(rows)
}

fn tool_header(request: &ToolRequest, bullet: ContentStyle, width: usize) -> Line {
    let mut header = Line::new(BULLET, bullet);
    let (Ok(call), Some(parts)) = (&request.tool_call, request.tool_name_parts()) else {
        return header
            .span("Invalid tool call", plain().bold())
            .truncate(width);
    };
    let name = match file_change(request) {
        Some(FileChange::Edit { .. }) => "Update".to_string(),
        Some(FileChange::Write { .. }) => "Write".to_string(),
        None => humanize(parts.tool_name),
    };
    header.push(name, plain().bold());

    let arguments = call.arguments.as_ref();
    let summary = arguments
        .filter(|_| parts.tool_name == "delegate")
        .and_then(|arguments| arguments.get("name")?.as_str())
        .map_or_else(|| argument_summary(arguments), str::to_string);
    if !summary.is_empty() {
        let room = width.saturating_sub(header.width() + 2);
        header.push("(", plain());
        header.spans.extend(Line::raw(summary).truncate(room).spans);
        header.push(")", plain());
    }
    header.truncate(width)
}

fn humanize(tool_name: &str) -> String {
    tool_name
        .split(['_', '-'])
        .filter(|word| !word.is_empty())
        .map(|word| {
            let mut chars = word.chars();
            chars
                .next()
                .into_iter()
                .flat_map(char::to_uppercase)
                .chain(chars)
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn argument_summary(arguments: Option<&JsonObject>) -> String {
    let Some(arguments) = arguments else {
        return String::new();
    };
    let scalar = |value: &Value| match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    };
    let summary = ["command", "path"]
        .into_iter()
        .filter_map(|key| arguments.get(key))
        .chain(arguments.values())
        .find_map(scalar)
        .unwrap_or_default();
    summary.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_final_output(request: &ToolRequest) -> bool {
    request.tool_call.as_ref().is_ok_and(|call| {
        call.name == FINAL_OUTPUT_TOOL_NAME || call.name == LEGACY_FINAL_OUTPUT_TOOL_NAME
    })
}

fn subagent_tool_call(data: &Value) -> Option<String> {
    if data.get("type")?.as_str()? != SUBAGENT_TOOL_REQUEST_TYPE {
        return None;
    }
    let subagent_id = data.get("subagent_id")?.as_str()?;
    let call = data.get("tool_call")?;
    let name = call.get("name")?.as_str()?;
    let summary = argument_summary(call.get("arguments").and_then(Value::as_object));
    Some(format!(
        "{} {summary}",
        output::format_subagent_tool_call_message(subagent_id, name)
    ))
}

enum FileChange<'a> {
    Edit { before: &'a str, after: &'a str },
    Write { content: &'a str },
}

fn file_change(request: &ToolRequest) -> Option<FileChange<'_>> {
    let parts = request.tool_name_parts()?;
    if !matches!(parts.extension_name, None | Some("developer")) {
        return None;
    }
    let arguments = request.tool_call.as_ref().ok()?.arguments.as_ref()?;
    let argument = |key: &str| arguments.get(key).and_then(Value::as_str);
    argument("path")?;
    match parts.tool_name {
        "edit" => Some(FileChange::Edit {
            before: argument("before")?,
            after: argument("after")?,
        }),
        "write" => Some(FileChange::Write {
            content: argument("content")?,
        }),
        _ => None,
    }
}

fn diff_lines(change: &FileChange) -> (Line, Vec<Line>) {
    let mut added = 0;
    let mut removed = 0;
    let mut lines = Vec::new();
    match change {
        FileChange::Write { content } => {
            added = content.lines().count();
            let digits = added.to_string().len();
            lines.extend(content.lines().enumerate().map(|(index, line)| {
                Line::new(format!("{:>digits$} ", index + 1), dim())
                    .span(format!("+ {line}"), success())
            }));
        }
        FileChange::Edit { before, after } => {
            let diff = TextDiff::from_lines(*before, *after);
            for (index, group) in diff.grouped_ops(DIFF_CONTEXT_LINES).iter().enumerate() {
                if index > 0 {
                    lines.push(Line::new("⋯", dim()));
                }
                for change in group.iter().flat_map(|op| diff.iter_changes(op)) {
                    let (marker, style) = match change.tag() {
                        ChangeTag::Insert => {
                            added += 1;
                            ("+", success())
                        }
                        ChangeTag::Delete => {
                            removed += 1;
                            ("-", danger())
                        }
                        ChangeTag::Equal => (" ", dim()),
                    };
                    lines.push(Line::new(format!("{marker} {}", change.value()), style));
                }
            }
        }
    }
    let summary = Line::new(format!("+{added}"), success())
        .span(" ", plain())
        .span(format!("-{removed}"), danger());
    (summary, lines)
}

fn collapse(lines: impl IntoIterator<Item = Line>, width: usize, max_rows: usize) -> Vec<Line> {
    let mut rows = Vec::new();
    let mut hidden = 0;
    for line in lines {
        let room = max_rows - rows.len();
        if room == 0 {
            hidden += 1;
            continue;
        }
        let wrapped = line.wrap(width, 0);
        if wrapped.len() > room {
            hidden += 1;
        }
        rows.extend(wrapped.into_iter().take(room));
    }
    if hidden > 0 {
        let more = format!("… +{hidden} lines (ctrl+o to expand)");
        rows.push(Line::new(more, dim()).truncate(width));
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{CallToolRequestParams, CallToolResult};
    use serde_json::json;

    const DOCUMENT: &str = "# Títle\n\nSome **bold** text with `code` and 日本語.\nSecond line\n\n\
        1. first\n\n   continued\n\n2. second\n   - nested\n\n\
        ```rust\nfn main() {\n\n    run();\n}\n```\n\n\
        | a | b |\n|---|---|\n| 1 | 2 |\n\n> quote\n\n    indented\n\nThe end";

    fn transcript() -> Transcript {
        Transcript::with_min_priority(0.0)
    }

    fn request(id: &str, name: &'static str, arguments: Value) -> Message {
        let arguments = arguments.as_object().cloned().unwrap();
        Message::assistant().with_tool_request(
            id,
            Ok(CallToolRequestParams::new(name).with_arguments(arguments)),
        )
    }

    fn response(id: &str, text: &str) -> Message {
        Message::user().with_tool_response(
            id,
            Ok(CallToolResult::success(vec![ContentBlock::text(text)])),
        )
    }

    fn text(rows: &[Line]) -> Vec<String> {
        rows.iter().map(Line::text).collect()
    }

    #[test]
    fn deltas_render_like_a_single_push() {
        let mut whole = transcript();
        let mut expected = whole.push(&Message::assistant().with_text(DOCUMENT), 40);
        expected.extend(whole.finish(40));
        let bullets = text(&expected)
            .iter()
            .filter(|row| row.starts_with(BULLET))
            .count();
        assert_eq!(bullets, 1);

        let chars: Vec<char> = DOCUMENT.chars().collect();
        for size in 1..12 {
            let mut streamed = transcript();
            let mut rows = Vec::new();
            for chunk in chars.chunks(size) {
                let delta: String = chunk.iter().collect();
                rows.extend(streamed.push(&Message::assistant().with_text(delta), 40));
            }
            rows.extend(streamed.finish(40));
            assert_eq!(text(&rows), text(&expected), "chunk size {size}");
        }
    }

    #[test]
    fn open_fence_stays_live() {
        let mut transcript = transcript();
        let open = Message::assistant().with_text("```\nfirst\n\nsecond\n\n");
        assert!(transcript.push(&open, 40).is_empty());
        assert_eq!(text(&transcript.live(40, 1)), ["    second"]);

        let close = Message::assistant().with_text("```\n\n");
        assert_eq!(
            text(&transcript.push(&close, 40)),
            ["", "⏺   first", "", "    second"]
        );
        assert!(transcript.live(40, 10).is_empty());
    }

    #[test]
    fn parallel_tools_finalize_in_response_order() {
        let mut transcript = transcript();
        transcript.push(&request("a", "shell", json!({"command": "sleep 1"})), 40);
        transcript.push(&request("b", "docs__read_page", json!({"page": 7})), 40);

        assert_eq!(
            text(&transcript.push(&response("b", "done"), 40)),
            ["", "⏺ Read Page(7)", "  ⎿  done"]
        );
        assert_eq!(
            text(&transcript.live(40, 10)),
            ["", "⏺ Shell(sleep 1)", "  ⎿  Running…"]
        );
        assert_eq!(
            text(&transcript.push(&response("a", "ok"), 40)),
            ["", "⏺ Shell(sleep 1)", "  ⎿  ok"]
        );
        assert!(transcript.finish(40).is_empty());
    }

    #[test]
    fn long_results_collapse_unless_verbose() {
        let output: Vec<String> = (1..=10).map(|line| format!("line {line}")).collect();
        let output = output.join("\n");
        for (verbose, rows, last) in [
            (false, 7, "     … +6 lines (ctrl+o to expand)"),
            (true, 12, "     line 10"),
        ] {
            let mut transcript = transcript();
            transcript.set_verbose(verbose);
            transcript.push(&request("a", "shell", json!({"command": "seq"})), 60);
            let result = text(&transcript.push(&response("a", &output), 60));
            assert_eq!(result.len(), rows);
            assert_eq!(result.last().map(String::as_str), Some(last));
        }
    }

    #[test]
    fn edits_render_as_a_diff() {
        let mut transcript = transcript();
        let edit = json!({"path": "a.rs", "before": "one\ntwo", "after": "one\n2\n3"});
        transcript.push(&request("a", "edit", edit), 60);
        assert_eq!(
            text(&transcript.push(&response("a", "Edited a.rs"), 60)),
            [
                "",
                "⏺ Update(a.rs)",
                "  ⎿  +2 -1",
                "       one",
                "     - two",
                "     + 2",
                "     + 3"
            ]
        );
    }

    #[test]
    fn delegations_are_headed_by_the_agent_name() {
        let mut transcript = transcript();
        let delegate = json!({"instructions": "Write the docs", "name": "docs"});
        transcript.push(&request("a", "delegate", delegate), 40);
        assert_eq!(text(&transcript.live(40, 10))[1], "⏺ Delegate(docs)");
    }

    #[test]
    fn multi_line_agent_messages_hang_under_their_marker() {
        let mail = Message::assistant().with_system_notification(
            SystemNotificationType::InlineMessage,
            "docs → api: first line\n\nthe second line wraps here\n",
        );
        assert_eq!(
            text(&transcript().push(&mail, 24)),
            [
                "",
                "· docs → api: first line",
                "",
                "  the second line wraps",
                "  here"
            ]
        );
    }

    #[test]
    fn unanswered_tools_are_marked_interrupted() {
        let mut transcript = transcript();
        transcript.push(&request("a", "shell", json!({"command": "sleep 9"})), 40);
        assert_eq!(
            text(&transcript.finish(40)),
            ["", "⏺ Shell(sleep 9)", "  ⎿  Interrupted"]
        );
        assert!(transcript.live(40, 10).is_empty());
    }

    #[test]
    fn rows_never_exceed_a_narrow_width() {
        let width = 20;
        let long = "an_unbroken_word_that_is_longer_than_the_row 日本語日本語日本語日本語";
        let mut transcript = transcript();
        transcript.set_verbose(true);
        let mut rows = transcript.push(&Message::assistant().with_text(DOCUMENT), width);
        rows.extend(transcript.push(&Message::assistant().with_text(long), width));
        rows.extend(transcript.live(width, 100));
        let thinking = MessageContent::thinking(long, "");
        rows.extend(transcript.push(&Message::assistant().with_content(thinking), width));
        let write = json!({"path": long, "content": long});
        rows.extend(transcript.push(&request("a", "write", write), width));
        rows.extend(transcript.push(&request("b", "shell", json!({"command": long})), width));
        rows.extend(transcript.live(width, 100));
        rows.extend(transcript.push(&response("a", long), width));
        transcript.set_verbose(false);
        rows.extend(transcript.push(&response("b", &[long; 9].join("\n")), width));
        rows.extend(transcript.finish(width));
        rows.extend(user_lines(long, width));
        rows.extend(error_lines(long, width));
        rows.extend(notice_lines(long, width));
        for row in rows {
            assert!(row.width() <= width, "{:?}", row.text());
        }
    }

    #[test]
    fn a_notice_does_not_split_streaming_text() {
        let mut transcript = Transcript::with_min_priority(0.0);
        let text = |text: &str| Message::assistant().with_text(text);
        let notice = Message::assistant()
            .with_system_notification(SystemNotificationType::InlineMessage, "docs → api: hi");
        let mut rows = transcript.push(&text("Agents "), 80);
        rows.extend(transcript.push(&notice, 80));
        rows.extend(transcript.push(&text("are running"), 80));
        rows.extend(transcript.end_response(80));
        let shown: Vec<_> = rows.iter().map(Line::text).collect();
        assert_eq!(shown, ["", "⏺ Agents are running", "", "· docs → api: hi"]);
    }
}
