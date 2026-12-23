use std::cell::Cell;

use console::measure_text_width;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::style::Stylize;
use goose::conversation::message::ToolConfirmationRequest;
use goose::permission::Permission;
use rmcp::model::JsonObject;
use serde_json::Value;
use similar::{ChangeTag, TextDiff};
use unicode_segmentation::UnicodeSegmentation;

use super::text::{accent, danger, dim, plain, success, warning, Frame, Line, Span};

const FILTER_THRESHOLD: usize = 9;
const MIN_SELECT_ROWS: usize = 3;
const MIN_BODY_ROWS: usize = 3;
const FOOTER: &str = "↑↓ to navigate · Enter to select · Esc to cancel";

pub enum DialogOutcome {
    Pending,
    Selected(usize),
    Cancelled,
}

pub struct Dialog {
    title: Line,
    /// Full tool name, shown in the body when the title has to be truncated.
    tool_name: String,
    notice: Vec<Line>,
    arguments: Vec<Line>,
    items: Vec<(String, String)>,
    permissions: Vec<Permission>,
    /// Position within the items matching `filter`.
    selected: usize,
    filter: String,
    scroll: Cell<usize>,
    page: Cell<usize>,
}

impl Dialog {
    pub fn select(title: &str, items: Vec<(String, String)>, selected: usize) -> Self {
        Self {
            title: Line::new(title, plain().bold()),
            tool_name: String::new(),
            notice: Vec::new(),
            arguments: Vec::new(),
            selected: selected.min(items.len().saturating_sub(1)),
            items,
            permissions: Vec::new(),
            filter: String::new(),
            scroll: Cell::new(0),
            page: Cell::new(1),
        }
    }

    /// `asker` names the subagent that wants to run the tool, if it is not the main agent.
    pub fn permission(request: &ToolConfirmationRequest, asker: Option<&str>) -> Self {
        let (extension, tool) = match request.tool_name.rsplit_once("__") {
            Some((extension, tool)) => (Some(extension), tool),
            None => (None, request.tool_name.as_str()),
        };

        let mut title = match asker {
            Some(asker) => {
                Line::new(visible(asker), accent().bold()).span(" wants to run ", plain())
            }
            None => Line::default(),
        };
        title.push(visible(&humanize(tool)), plain().bold());
        if let Some(extension) = extension {
            title.push(format!("  {}", visible(extension)), dim());
        }

        let mut options = vec![("Yes".to_string(), Permission::AllowOnce)];
        if request.prompt.is_none() {
            options.push((
                format!("Yes, and don't ask again for {}", visible(tool)),
                Permission::AlwaysAllow,
            ));
        }
        options.push(("No".to_string(), Permission::DenyOnce));
        options.push(("No, and stop".to_string(), Permission::Cancel));
        let (labels, permissions): (Vec<_>, Vec<_>) = options.into_iter().unzip();

        let notice = request
            .prompt
            .iter()
            .flat_map(|prompt| prompt.split('\n'))
            .map(|line| Line::new(visible(line), warning()))
            .collect();

        Self {
            title,
            tool_name: visible(&request.tool_name),
            notice,
            arguments: argument_lines(tool, &request.arguments),
            items: labels
                .into_iter()
                .map(|label| (label, String::new()))
                .collect(),
            permissions,
            selected: 0,
            filter: String::new(),
            scroll: Cell::new(0),
            page: Cell::new(1),
        }
    }

    pub fn permission_at(&self, index: usize) -> Option<Permission> {
        self.permissions.get(index).cloned()
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> DialogOutcome {
        if key.kind == KeyEventKind::Release {
            return DialogOutcome::Pending;
        }
        // Windows reports AltGr, which types ordinary characters, as Ctrl+Alt.
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL)
            && !key.modifiers.contains(KeyModifiers::ALT);

        match key.code {
            KeyCode::Esc => return DialogOutcome::Cancelled,
            KeyCode::Char('c') if ctrl => return DialogOutcome::Cancelled,
            KeyCode::Enter => {
                if let Some(&index) = self.matches().get(self.selected) {
                    return DialogOutcome::Selected(index);
                }
            }
            KeyCode::Up => self.move_selection(false),
            KeyCode::Down => self.move_selection(true),
            KeyCode::Char('p') if ctrl => self.move_selection(false),
            KeyCode::Char('n') if ctrl => self.move_selection(true),
            KeyCode::PageUp => self
                .scroll
                .set(self.scroll.get().saturating_sub(self.page.get())),
            KeyCode::PageDown => self
                .scroll
                .set(self.scroll.get().saturating_add(self.page.get())),
            KeyCode::Backspace if self.filterable() => {
                let mut filter = self.filter.clone();
                filter.pop();
                self.set_filter(filter);
            }
            KeyCode::Char(c) if !ctrl && self.filterable() => {
                let mut filter = self.filter.clone();
                filter.push(c);
                self.set_filter(filter);
            }
            KeyCode::Char('k') if !ctrl => self.move_selection(false),
            KeyCode::Char('j') if !ctrl => self.move_selection(true),
            KeyCode::Char(c @ '1'..='9') if !ctrl => {
                let index = c as usize - '1' as usize;
                if index < self.items.len() {
                    self.selected = index;
                    return DialogOutcome::Selected(index);
                }
            }
            _ => {}
        }
        DialogOutcome::Pending
    }

    pub fn render(&self, width: usize, max_rows: usize) -> Frame {
        let matches = self.matches();
        let option_total = matches.len().max(1);
        let has_body = !self.arguments.is_empty();
        let body_min = usize::from(has_body);
        let filter_rows = usize::from(self.filterable());

        // Short terminals lose decoration first; options and the hidden-row count go last.
        let option_min = if has_body {
            option_total
        } else {
            option_total.min(MIN_SELECT_ROWS)
        };
        let required = option_min + body_min + filter_rows;
        let title_rows = usize::from(max_rows > required);
        let bordered = width >= 5 && max_rows >= required + title_rows + 2;
        let border_rows = if bordered { 2 } else { 0 };
        let footer_rows = usize::from(max_rows > required + title_rows + border_rows);
        let inner = if bordered { width - 4 } else { width };

        let body = self.body(inner);
        let budget = max_rows.saturating_sub(title_rows + border_rows + footer_rows + filter_rows);
        let gap_rows = if has_body { 2 } else { 1 };
        let spaced = budget >= option_total + body.len().min(MIN_BODY_ROWS) + gap_rows;
        let budget = if spaced { budget - gap_rows } else { budget };
        let option_rows = option_total.min(budget.saturating_sub(body_min));
        let body_rows = body.len().min(budget - option_rows);

        let mut rows = Vec::new();
        if title_rows > 0 {
            let mut title = self.title.clone();
            if option_rows < matches.len() {
                title = title.truncate(inner.saturating_sub(10));
                title.push(format!("  {}/{}", self.selected + 1, matches.len()), dim());
            }
            rows.push(title);
        }
        if filter_rows > 0 {
            rows.push(self.filter_line());
        }
        if spaced {
            rows.push(Line::default());
        }
        if has_body {
            self.push_body(&body, body_rows, &mut rows);
            if spaced {
                rows.push(Line::default());
            }
        }
        if matches.is_empty() {
            rows.extend((0..option_rows).map(|_| Line::new("No matches", dim())));
        } else {
            let start = self
                .selected
                .saturating_sub(option_rows / 2)
                .min(matches.len() - option_rows);
            rows.extend(
                (start..start + option_rows)
                    .map(|position| self.option_line(matches[position], position == self.selected)),
            );
        }

        let mut lines = if bordered {
            boxed(rows, width)
        } else {
            rows.iter().map(|row| row.truncate(inner)).collect()
        };
        if footer_rows > 0 {
            lines.push(Line::new(FOOTER, dim()).truncate(width));
        }
        Frame {
            lines,
            cursor: None,
        }
    }

    fn filterable(&self) -> bool {
        self.items.len() > FILTER_THRESHOLD
    }

    fn matches(&self) -> Vec<usize> {
        let needle = self.filter.to_lowercase();
        self.items
            .iter()
            .enumerate()
            .filter(|(_, (label, hint))| {
                needle.is_empty()
                    || label.to_lowercase().contains(&needle)
                    || hint.to_lowercase().contains(&needle)
            })
            .map(|(index, _)| index)
            .collect()
    }

    fn set_filter(&mut self, filter: String) {
        let current = self.matches().get(self.selected).copied();
        self.filter = filter;
        self.selected = self
            .matches()
            .iter()
            .position(|&index| Some(index) == current)
            .unwrap_or(0);
    }

    fn move_selection(&mut self, down: bool) {
        let count = self.matches().len();
        if count > 0 {
            let step = if down { 1 } else { count - 1 };
            self.selected = (self.selected + step) % count;
        }
    }

    fn filter_line(&self) -> Line {
        if self.filter.is_empty() {
            Line::new("Type to filter", dim())
        } else {
            Line::new("Filter: ", dim()).span(&self.filter, plain())
        }
    }

    fn option_line(&self, index: usize, selected: bool) -> Line {
        let (label, hint) = &self.items[index];
        let (marker, style) = if selected {
            ("❯ ", accent())
        } else {
            ("  ", plain())
        };
        let mut line = Line::new(format!("{marker}{}. {label}", index + 1), style);
        if !hint.is_empty() {
            line.push(format!("  {hint}"), dim());
        }
        line
    }

    fn body(&self, width: usize) -> Vec<Line> {
        let mut rows = Vec::new();
        for line in &self.notice {
            rows.extend(line.wrap(width, 0));
        }
        if !rows.is_empty() {
            rows.push(Line::default());
        }
        if !self.tool_name.is_empty() && self.title.width() > width {
            let name = Line::new("tool: ", dim()).span(&self.tool_name, plain());
            rows.extend(wrap_verbatim(&name, width));
        }
        for line in &self.arguments {
            rows.extend(wrap_verbatim(line, width));
        }
        rows
    }

    fn push_body(&self, body: &[Line], available: usize, rows: &mut Vec<Line>) {
        let overflows = body.len() > available;
        let view = if overflows {
            available.saturating_sub(1)
        } else {
            available
        };
        let above = self.scroll.get().min(body.len() - view);
        self.scroll.set(above);
        self.page.set(view.max(1));
        rows.extend_from_slice(&body[above..above + view]);

        if overflows && available > 0 {
            let below = body.len() - view - above;
            let hidden = if above == 0 {
                format!("… {below} more rows (PgUp/PgDn)")
            } else {
                format!("… {above} above, {below} below (PgUp/PgDn)")
            };
            rows.push(Line::new(hidden, warning()));
        }
    }
}

fn boxed(rows: Vec<Line>, width: usize) -> Vec<Line> {
    let inner = width - 4;
    let rule = "─".repeat(width - 2);
    let mut lines = Vec::with_capacity(rows.len() + 2);
    lines.push(Line::new(format!("╭{rule}╮"), accent()));
    for row in rows {
        let row = row.truncate(inner);
        let padding = " ".repeat(inner - row.width());
        let mut line = Line::new("│ ", accent());
        line.spans.extend(row.spans);
        line.push(padding, plain());
        line.push(" │", accent());
        lines.push(line);
    }
    lines.push(Line::new(format!("╰{rule}╯"), accent()));
    lines
}

fn humanize(tool: &str) -> String {
    let spaced = tool.replace('_', " ");
    let mut chars = spaced.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => spaced,
    }
}

/// Escapes characters a terminal would drop or reorder, so the text being approved cannot
/// differ from the text being shown.
fn visible(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\t' => shown.push_str("    "),
            '\u{ad}'
            | '\u{61c}'
            | '\u{200b}'..='\u{200f}'
            | '\u{2028}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}'
            | '\u{feff}'
            | '\u{e0000}'..='\u{e007f}' => shown.extend(c.escape_unicode()),
            c if c.is_control() => shown.extend(c.escape_default()),
            c => shown.push(c),
        }
    }
    shown
}

fn argument_lines(tool: &str, arguments: &JsonObject) -> Vec<Line> {
    let string = |key: &str| {
        arguments
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    };
    let special: Option<(Vec<Line>, &[&str])> = match tool {
        "shell" => string("command").map(|command| {
            let lines = command
                .split('\n')
                .map(|line| Line::new(visible(line), plain()))
                .collect();
            (lines, &["command"][..])
        }),
        "write" => string("content").map(|content| (diff_lines("", content), &["content"][..])),
        "edit" => match (string("before"), arguments.get("after")) {
            (Some(before), Some(Value::String(after))) => {
                Some((diff_lines(before, after), &["before", "after"][..]))
            }
            _ => None,
        },
        _ => None,
    };
    let (special, handled) = special.unwrap_or_default();

    // Free-form text goes last so that its lines cannot pass for other arguments.
    let mut lines: Vec<Line> = arguments
        .iter()
        .filter(|(key, _)| !handled.contains(&key.as_str()))
        .flat_map(|(key, value)| value_lines(key, value))
        .collect();
    lines.extend(special);
    if lines.is_empty() {
        lines.push(Line::new("(no arguments)", dim()));
    }
    lines
}

fn value_lines(key: &str, value: &Value) -> Vec<Line> {
    let text = match value {
        Value::String(text) if !text.is_empty() => text.clone(),
        value => format!("{value:#}"),
    };
    let key = visible(key);
    if !text.contains('\n') {
        return vec![Line::new(format!("{key}: "), dim()).span(visible(&text), plain())];
    }
    let mut lines = vec![Line::new(format!("{key}:"), dim())];
    lines.extend(
        text.split('\n')
            .map(|line| Line::new(format!("  {}", visible(line)), plain())),
    );
    lines
}

fn diff_lines(before: &str, after: &str) -> Vec<Line> {
    TextDiff::from_lines(before, after)
        .iter_all_changes()
        .map(|change| {
            let (marker, style) = match change.tag() {
                ChangeTag::Delete => ("- ", danger()),
                ChangeTag::Insert => ("+ ", success()),
                ChangeTag::Equal => ("  ", dim()),
            };
            let text = change.value();
            let text = text.strip_suffix('\n').unwrap_or(text);
            Line::new(format!("{marker}{}", visible(text)), style)
        })
        .collect()
}

/// `Line::wrap` drops the space it breaks on, which would make `rm a /b` and `rm a/b`
/// indistinguishable at a row boundary.
fn wrap_verbatim(line: &Line, width: usize) -> Vec<Line> {
    let indent = if width > 4 { 2 } else { 0 };
    let mut rows = Vec::new();
    let mut row = Line::default();
    let mut used = 0;
    for span in &line.spans {
        let mut text = String::new();
        for grapheme in span.text.graphemes(true) {
            let cells = measure_text_width(grapheme);
            if used > 0 && used + cells > width {
                row.push(std::mem::take(&mut text), span.style);
                rows.push(std::mem::take(&mut row));
                row.push(" ".repeat(indent), plain());
                used = indent;
            }
            text.push_str(grapheme);
            used += cells;
        }
        if !text.is_empty() {
            row.spans.push(Span {
                text,
                style: span.style,
            });
        }
    }
    rows.push(row);
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(tool: &str, arguments: Value, prompt: Option<&str>) -> ToolConfirmationRequest {
        ToolConfirmationRequest {
            id: "request".to_string(),
            tool_name: tool.to_string(),
            arguments: arguments.as_object().unwrap().clone(),
            prompt: prompt.map(str::to_string),
        }
    }

    fn press(dialog: &mut Dialog, code: KeyCode) -> Option<usize> {
        match dialog.handle_key(KeyEvent::new(code, KeyModifiers::NONE)) {
            DialogOutcome::Selected(index) => Some(index),
            DialogOutcome::Pending | DialogOutcome::Cancelled => None,
        }
    }

    fn rendered(dialog: &Dialog, width: usize, max_rows: usize) -> String {
        let frame = dialog.render(width, max_rows);
        assert!(frame.lines.len() <= max_rows);
        for line in &frame.lines {
            assert!(line.width() <= width, "{:?}", line.text());
        }
        frame
            .lines
            .iter()
            .map(Line::text)
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn many_items() -> Vec<(String, String)> {
        (0..20)
            .map(|i| (format!("item-{i}"), format!("hint-{i}")))
            .collect()
    }

    #[test]
    fn security_prompt_removes_always_allow_and_keeps_mapping() {
        let arguments = json!({"command": "ls"});
        let normal =
            Dialog::permission(&request("developer__shell", arguments.clone(), None), None);
        assert_eq!(normal.permission_at(1), Some(Permission::AlwaysAllow));
        assert_eq!(normal.permission_at(3), Some(Permission::Cancel));

        let mut flagged = Dialog::permission(
            &request("developer__shell", arguments, Some("Looks risky")),
            None,
        );
        let picked: Vec<_> = ['1', '2', '3', '4']
            .into_iter()
            .map(|digit| {
                press(&mut flagged, KeyCode::Char(digit))
                    .and_then(|index| flagged.permission_at(index))
            })
            .collect();
        assert_eq!(
            picked,
            [
                Some(Permission::AllowOnce),
                Some(Permission::DenyOnce),
                Some(Permission::Cancel),
                None
            ]
        );
        let text = rendered(&flagged, 80, 30);
        assert!(text.contains("Looks risky"));
        assert!(!text.contains("don't ask again"));
    }

    #[test]
    fn title_names_the_asking_agent_only_for_subagents() {
        let request = request("developer__shell", json!({"command": "ls"}), None);
        let subagent = rendered(&Dialog::permission(&request, Some("docs")), 60, 30);
        assert!(subagent.contains("docs wants to run Shell"));
        let main = rendered(&Dialog::permission(&request, None), 60, 30);
        assert!(main.contains("│ Shell") && !main.contains("wants to run"));
    }

    #[test]
    fn filtering_returns_original_index_and_no_match_stays_pending() {
        let mut dialog = Dialog::select("Pick", many_items(), 0);
        for c in "m-17".chars() {
            assert_eq!(press(&mut dialog, KeyCode::Char(c)), None);
        }
        assert_eq!(press(&mut dialog, KeyCode::Enter), Some(17));

        press(&mut dialog, KeyCode::Char('x'));
        assert_eq!(press(&mut dialog, KeyCode::Enter), None);
        assert!(rendered(&dialog, 40, 12).contains("No matches"));
    }

    #[test]
    fn scrolled_list_keeps_selection_visible_and_wraps() {
        let mut dialog = Dialog::select("Pick", many_items(), 0);
        press(&mut dialog, KeyCode::Up);
        assert!(rendered(&dialog, 40, 10).contains("❯ 20. item-19"));
        press(&mut dialog, KeyCode::Down);
        assert!(rendered(&dialog, 40, 10).contains("❯ 1. item-0"));
    }

    #[test]
    fn long_command_keeps_options_visible_and_scrolls_to_every_row() {
        let command = (0..50)
            .map(|i| format!("echo line-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut dialog =
            Dialog::permission(&request("shell", json!({"command": command}), None), None);
        for max_rows in 6..24 {
            let text = rendered(&dialog, 60, max_rows);
            assert!(text.contains("more rows (PgUp/PgDn)"), "{max_rows}\n{text}");
            assert!(text.contains("❯ 1. Yes") && text.contains("4. No, and stop"));
        }

        assert!(!rendered(&dialog, 60, 16).contains("line-49"));
        for _ in 0..50 {
            press(&mut dialog, KeyCode::PageDown);
        }
        let text = rendered(&dialog, 60, 16);
        assert!(text.contains("line-49") && text.contains("0 below"));
    }

    #[test]
    fn narrow_rows_fit_and_hidden_characters_are_shown() {
        let edit_request = request(
            "developer__edit",
            json!({
                "path": "a/very/long/path/that/does/not/fit/in/thirty/columns.rs",
                "before": "日本語テキスト日本語テキスト日本語テキスト",
                "after": "short",
                "extra": {"nested": [1, 2]}
            }),
            Some("A fairly long security prompt that has to wrap"),
        );
        let edit = Dialog::permission(&edit_request, None);
        let text = rendered(&edit, 30, 60);
        assert!(text.contains("- 日本語") && text.contains("+ short"));
        assert!(text.contains("\"nested\""));

        let sneaky_request = request("shell", json!({"command": "ls\r\u{1b}[2K\u{202e}x"}), None);
        let sneaky = Dialog::permission(&sneaky_request, None);
        assert!(rendered(&sneaky, 60, 20).contains(r"ls\r\u{1b}[2K\u{202e}x"));
    }
}
