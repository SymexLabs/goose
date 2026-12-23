use std::borrow::Cow;
use std::io::{BufRead, BufReader};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use console::measure_text_width;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use goose::subprocess::{git_command, SubprocessExt};
use rustyline::history::{FileHistory, History, SearchDirection};
use unicode_segmentation::UnicodeSegmentation;

use super::text::{accent, dim, plain, sanitize, Frame, Line};

const PLACEHOLDER: &str = "Try \"explain this codebase\"";
const SEARCH_LABEL: &str = "history search: ";
const PROMPT_WIDTH: usize = 2;
const MIN_BORDERED_WIDTH: usize = 10;
const MIN_BORDERED_ROWS: usize = 3;
const POPUP_ROWS: usize = 8;
const MAX_FILES: usize = 20_000;
const MAX_FILE_MATCHES: usize = 200;
const PASTE_MAX_LINES: usize = 5;
const PASTE_MAX_CHARS: usize = 1000;
const FILE_INDEX_WAIT: Duration = Duration::from_millis(100);

pub struct Command {
    pub name: String,
    pub description: String,
}

#[derive(Debug, PartialEq)]
pub enum ComposerAction {
    None,
    Submit(String),
    Interrupt,
    Exit,
    CycleMode,
    ToggleVerbose,
    OpenEditor,
}

/// The smallest thing the cursor can step over: one grapheme, or a whole collapsed paste.
#[derive(Clone)]
struct Unit {
    text: String,
    label: Option<String>,
}

impl Unit {
    fn shown(&self) -> Cow<'_, str> {
        match &self.label {
            Some(label) => Cow::Borrowed(label),
            None if self.text == "\t" => Cow::Owned(sanitize(&self.text)),
            None => Cow::Borrowed(&self.text),
        }
    }

    fn is_newline(&self) -> bool {
        self.label.is_none() && self.text == "\n"
    }

    fn is_space(&self) -> bool {
        self.label.is_none() && self.text.chars().all(char::is_whitespace)
    }

    fn is_word(&self) -> bool {
        self.label.is_none() && self.text.chars().any(|c| c.is_alphanumeric() || c == '_')
    }

    fn ends_token(&self) -> bool {
        self.label.is_some() || self.is_space()
    }
}

fn segment(text: &str) -> Vec<Unit> {
    text.graphemes(true)
        .map(|grapheme| Unit {
            text: grapheme.to_string(),
            label: None,
        })
        .collect()
}

fn normalize(text: &str) -> String {
    text.replace("\r\n", "\n")
        .replace('\r', "\n")
        .chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect()
}

struct Layout {
    rows: Vec<String>,
    /// `(row, column)` before each unit, plus one entry for the end of the text.
    positions: Vec<(usize, usize)>,
}

fn layout(units: &[Unit], columns: usize) -> Layout {
    let mut rows = Vec::new();
    let mut positions = Vec::with_capacity(units.len() + 1);
    let mut row = String::new();
    let mut column = 0;
    for unit in units {
        if unit.is_newline() {
            positions.push((rows.len(), column));
            rows.push(std::mem::take(&mut row));
            column = 0;
            continue;
        }
        for (index, grapheme) in unit.shown().graphemes(true).enumerate() {
            let width = measure_text_width(grapheme);
            if column > 0 && column + width > columns {
                rows.push(std::mem::take(&mut row));
                column = 0;
            }
            if index == 0 {
                positions.push((rows.len(), column));
            }
            row.push_str(grapheme);
            column += width;
        }
    }
    positions.push((rows.len(), column));
    rows.push(row);
    Layout { rows, positions }
}

fn tail(text: &str, columns: usize) -> String {
    let mut used = 0;
    let mut kept: Vec<&str> = text
        .graphemes(true)
        .rev()
        .take_while(|grapheme| {
            used += measure_text_width(grapheme);
            used <= columns
        })
        .collect();
    kept.reverse();
    kept.concat()
}

#[derive(Clone, Copy, PartialEq)]
enum PopupKind {
    Command,
    File,
}

struct Popup {
    kind: PopupKind,
    token: Range<usize>,
    query: String,
    items: Vec<(String, String)>,
    selected: usize,
}

impl Popup {
    fn step(&mut self, up: bool) {
        let count = self.items.len();
        self.selected = if up {
            (self.selected + count - 1) % count
        } else {
            (self.selected + 1) % count
        };
    }

    fn render(&self, rows: usize) -> Vec<Line> {
        let first = (self.selected + 1).saturating_sub(rows);
        let visible = || self.items.iter().enumerate().skip(first).take(rows);
        let label_width = visible()
            .map(|(_, (label, _))| measure_text_width(label))
            .max()
            .unwrap_or(0);
        visible()
            .map(|(index, (label, description))| {
                let (label_style, description_style) = if index == self.selected {
                    (accent(), accent())
                } else {
                    (plain(), dim())
                };
                let mut line = Line::raw("  ").span(label, label_style);
                if !description.is_empty() {
                    let gap = label_width - measure_text_width(label) + 2;
                    line.push(" ".repeat(gap), plain());
                    line.push(description, description_style);
                }
                line
            })
            .collect()
    }
}

struct Search {
    query: String,
    found: Option<usize>,
}

enum FileIndex {
    Idle,
    /// The mutex only keeps `Composer: Sync`, so the event loop's future stays `Send`.
    Loading(Mutex<Receiver<Option<Vec<String>>>>),
    /// `None` when the working directory is not in a git repository.
    Ready(Option<Vec<String>>),
}

impl FileIndex {
    fn files(&mut self, working_dir: &Path) -> Option<&Option<Vec<String>>> {
        let mut patience = Duration::ZERO;
        if matches!(self, FileIndex::Idle) {
            let (sender, receiver) = mpsc::channel();
            let dir = working_dir.to_path_buf();
            std::thread::spawn(move || {
                // The receiver is gone when the prompt was submitted first.
                let _ = sender.send(git_files(&dir));
            });
            *self = FileIndex::Loading(Mutex::new(receiver));
            patience = FILE_INDEX_WAIT;
        }
        if let FileIndex::Loading(receiver) = self {
            let receiver = receiver.get_mut().unwrap_or_else(PoisonError::into_inner);
            match receiver.recv_timeout(patience) {
                Ok(files) => *self = FileIndex::Ready(files),
                Err(RecvTimeoutError::Disconnected) => *self = FileIndex::Ready(None),
                Err(RecvTimeoutError::Timeout) => {}
            }
        }
        match self {
            FileIndex::Ready(files) => Some(files),
            _ => None,
        }
    }
}

fn git_files(dir: &Path) -> Option<Vec<String>> {
    let mut child = git_command()
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ])
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .set_no_window()
        .spawn()
        .ok()?;
    let mut files: Vec<String> = BufReader::new(child.stdout.take()?)
        .split(0)
        .map_while(Result::ok)
        .take(MAX_FILES)
        .map(|path| String::from_utf8_lossy(&path).into_owned())
        .collect();
    let capped = files.len() == MAX_FILES;
    if capped {
        let _ = child.kill();
    }
    let status = child.wait().ok()?;
    // Unmerged paths are listed once per conflict stage.
    files.dedup();
    (capped || status.success()).then_some(files)
}

fn directory_files(working_dir: &Path, query: &str) -> Vec<String> {
    let parent = query
        .rsplit_once('/')
        .map_or(String::new(), |(parent, _)| format!("{parent}/"));
    let Ok(entries) = std::fs::read_dir(working_dir.join(&parent)) else {
        return Vec::new();
    };
    let mut files: Vec<String> = entries
        .flatten()
        .take(MAX_FILES)
        .map(|entry| {
            let is_dir = entry.file_type().is_ok_and(|kind| kind.is_dir());
            let suffix = if is_dir { "/" } else { "" };
            format!("{parent}{}{suffix}", entry.file_name().to_string_lossy())
        })
        .collect();
    files.sort_unstable();
    files
}

fn match_files(files: &[String], query: &str) -> Vec<(String, String)> {
    let query = query.to_lowercase();
    let mut matches: Vec<(u8, usize, &String)> = files
        .iter()
        .filter_map(|path| {
            let lower = path.to_lowercase();
            let name = lower.trim_end_matches('/').rsplit('/').next()?;
            let rank = if name.starts_with(&query) {
                0
            } else if lower.starts_with(&query) {
                1
            } else if lower.contains(&query) {
                2
            } else {
                return None;
            };
            Some((rank, path.len(), path))
        })
        .collect();
    matches.sort_unstable();
    matches
        .into_iter()
        .take(MAX_FILE_MATCHES)
        .map(|(_, _, path)| (path.clone(), String::new()))
        .collect()
}

pub struct Composer {
    units: Vec<Unit>,
    cursor: usize,
    /// Column that consecutive Up/Down presses try to return to.
    goal_column: Option<usize>,
    /// Text columns of the last render, so Up/Down follow the rows on screen.
    columns: AtomicUsize,
    killed: Vec<Unit>,
    paste_count: usize,
    history: FileHistory,
    history_file: PathBuf,
    history_index: Option<usize>,
    draft: (Vec<Unit>, usize),
    search: Option<Search>,
    commands: Vec<Command>,
    popup: Option<Popup>,
    popup_dismissed: bool,
    working_dir: PathBuf,
    files: FileIndex,
}

impl Composer {
    pub fn new(history_file: PathBuf, working_dir: PathBuf) -> Self {
        let mut history = FileHistory::new();
        if history_file.exists() {
            if let Err(error) = history.load(&history_file) {
                tracing::warn!("Failed to load command history: {error}");
            }
        }
        Self {
            units: Vec::new(),
            cursor: 0,
            goal_column: None,
            columns: AtomicUsize::new(80),
            killed: Vec::new(),
            paste_count: 0,
            history,
            history_file,
            history_index: None,
            draft: (Vec::new(), 0),
            search: None,
            commands: Vec::new(),
            popup: None,
            popup_dismissed: false,
            working_dir,
            files: FileIndex::Idle,
        }
    }

    pub fn set_commands(&mut self, commands: Vec<Command>) {
        self.commands = commands;
        self.refresh_popup();
    }

    pub fn text(&self) -> String {
        self.units.iter().map(|unit| unit.text.as_str()).collect()
    }

    pub fn set_text(&mut self, text: &str) {
        self.search = None;
        self.history_index = None;
        self.goal_column = None;
        self.replace_all(segment(&normalize(text)));
        self.refresh_popup();
    }

    pub fn handle_paste(&mut self, text: &str) {
        let text = normalize(text);
        if text.is_empty() {
            return;
        }
        if let Some(search) = &mut self.search {
            search.query.push_str(text.lines().next().unwrap_or(""));
            self.search_from_latest();
            return;
        }
        self.goal_column = None;
        let lines = text.lines().count();
        if lines > PASTE_MAX_LINES || text.chars().count() > PASTE_MAX_CHARS {
            self.paste_count += 1;
            let label = format!("[Pasted text #{} +{lines} lines]", self.paste_count);
            self.units.insert(
                self.cursor,
                Unit {
                    text,
                    label: Some(label),
                },
            );
            self.cursor += 1;
            self.popup_dismissed = false;
        } else {
            self.insert(&text);
        }
        self.refresh_popup();
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> ComposerAction {
        if key.kind == KeyEventKind::Release {
            return ComposerAction::None;
        }
        let action = if self.search.is_some() {
            self.search_key(key);
            ComposerAction::None
        } else {
            self.edit_key(key)
        };
        self.refresh_popup();
        action
    }

    fn edit_key(&mut self, key: KeyEvent) -> ComposerAction {
        let goal = self.goal_column.take();
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let by_word = ctrl || alt;
        match key.code {
            KeyCode::Enter if key.modifiers.contains(KeyModifiers::SHIFT) || alt => {
                self.insert("\n")
            }
            KeyCode::Enter => return self.enter(),
            KeyCode::Tab => {
                if let Some(popup) = self.popup.take() {
                    self.complete(popup);
                }
            }
            KeyCode::BackTab => return ComposerAction::CycleMode,
            KeyCode::Esc if self.popup.is_some() => self.popup_dismissed = true,
            KeyCode::Esc => return ComposerAction::Interrupt,
            KeyCode::Up | KeyCode::Down => {
                let up = key.code == KeyCode::Up;
                match &mut self.popup {
                    Some(popup) => popup.step(up),
                    None => self.move_row(up, goal),
                }
            }
            KeyCode::Left if by_word => self.cursor = self.word_left(),
            KeyCode::Left => self.cursor = self.cursor.saturating_sub(1),
            KeyCode::Right if by_word => self.cursor = self.word_right(),
            KeyCode::Right => self.cursor = (self.cursor + 1).min(self.units.len()),
            KeyCode::Home => self.cursor = self.line_start(),
            KeyCode::End => self.cursor = self.line_end(),
            KeyCode::Backspace if by_word => self.kill(self.word_left()..self.cursor),
            KeyCode::Backspace => self.remove(self.cursor.saturating_sub(1)..self.cursor),
            KeyCode::Delete => self.delete_forward(),
            // Windows reports AltGr as Ctrl+Alt, which types a character.
            KeyCode::Char(c) if by_word && !(cfg!(windows) && ctrl && alt) => {
                let c = c.to_ascii_lowercase();
                if ctrl {
                    return self.control_key(c);
                }
                match c {
                    'b' => self.cursor = self.word_left(),
                    'f' => self.cursor = self.word_right(),
                    _ => {}
                }
            }
            KeyCode::Char(c) => self.insert(c.encode_utf8(&mut [0; 4])),
            _ => {}
        }
        ComposerAction::None
    }

    fn control_key(&mut self, c: char) -> ComposerAction {
        match c {
            'a' => self.cursor = self.line_start(),
            'e' => self.cursor = self.line_end(),
            'j' => self.insert("\n"),
            'w' => self.kill(self.word_left()..self.cursor),
            'u' => self.kill(self.line_start()..self.cursor),
            'k' => self.kill(self.cursor..self.line_end()),
            'y' => {
                let at = self.cursor;
                self.cursor += self.killed.len();
                self.units.splice(at..at, self.killed.iter().cloned());
                self.popup_dismissed = false;
            }
            'd' if self.units.is_empty() => return ComposerAction::Exit,
            'd' => self.delete_forward(),
            'c' if self.units.is_empty() => return ComposerAction::Interrupt,
            'c' => self.clear(),
            'r' => {
                self.search = Some(Search {
                    query: String::new(),
                    found: None,
                });
            }
            'o' => return ComposerAction::ToggleVerbose,
            'g' => return ComposerAction::OpenEditor,
            _ => {}
        }
        ComposerAction::None
    }

    fn enter(&mut self) -> ComposerAction {
        if let Some(popup) = self.popup.take() {
            let kind = popup.kind;
            self.complete(popup);
            return match kind {
                PopupKind::Command => self.submit(),
                PopupKind::File => ComposerAction::None,
            };
        }
        let escaped = self
            .cursor
            .checked_sub(1)
            .filter(|&previous| self.units[previous].text == "\\");
        if let Some(backslash) = escaped {
            self.remove(backslash..self.cursor);
            self.insert("\n");
            return ComposerAction::None;
        }
        self.submit()
    }

    fn submit(&mut self) -> ComposerAction {
        let text = self.text().trim().to_string();
        if text.is_empty() {
            return ComposerAction::None;
        }
        self.clear();
        self.files = FileIndex::Idle;
        if let Err(error) = self.remember(&text) {
            tracing::warn!("Failed to save command history: {error}");
        }
        ComposerAction::Submit(text)
    }

    fn remember(&mut self, text: &str) -> rustyline::Result<()> {
        if self.history.add(text)? {
            if let Some(parent) = self.history_file.parent() {
                std::fs::create_dir_all(parent)?;
            }
            self.history.append(&self.history_file)?;
        }
        Ok(())
    }

    fn clear(&mut self) {
        self.units.clear();
        self.cursor = 0;
        self.history_index = None;
        self.draft = (Vec::new(), 0);
        self.popup_dismissed = false;
    }

    fn replace_all(&mut self, units: Vec<Unit>) {
        self.cursor = units.len();
        self.units = units;
        // Otherwise a recalled slash command would capture Up/Down.
        self.popup_dismissed = true;
    }

    /// Re-segments with both neighbours, because a typed combining mark or joiner extends them.
    fn insert(&mut self, text: &str) {
        let plain_text = |unit: Option<&Unit>| {
            unit.filter(|unit| unit.label.is_none())
                .map(|unit| unit.text.clone())
        };
        let before = plain_text(self.cursor.checked_sub(1).map(|i| &self.units[i]));
        let after = plain_text(self.units.get(self.cursor));
        let range =
            self.cursor - usize::from(before.is_some())..self.cursor + usize::from(after.is_some());

        let mut joined = before.unwrap_or_default();
        joined.push_str(text);
        let boundary = joined.len();
        joined.push_str(&after.unwrap_or_default());

        let units = segment(&joined);
        let mut consumed = 0;
        self.cursor = range.start
            + units
                .iter()
                .take_while(|unit| {
                    let inside = consumed < boundary;
                    consumed += unit.text.len();
                    inside
                })
                .count();
        self.units.splice(range, units);
        self.popup_dismissed = false;
    }

    fn remove(&mut self, range: Range<usize>) {
        if !range.is_empty() {
            self.cursor = range.start;
            self.units.drain(range);
            self.popup_dismissed = false;
        }
    }

    fn kill(&mut self, range: Range<usize>) {
        if !range.is_empty() {
            self.killed = self.units[range.clone()].to_vec();
            self.remove(range);
        }
    }

    fn delete_forward(&mut self) {
        self.remove(self.cursor..(self.cursor + 1).min(self.units.len()));
    }

    fn line_start(&self) -> usize {
        self.units[..self.cursor]
            .iter()
            .rposition(Unit::is_newline)
            .map_or(0, |newline| newline + 1)
    }

    fn line_end(&self) -> usize {
        self.units[self.cursor..]
            .iter()
            .position(Unit::is_newline)
            .map_or(self.units.len(), |offset| self.cursor + offset)
    }

    fn word_left(&self) -> usize {
        let before = &self.units[..self.cursor];
        let Some(last) = before.iter().rposition(|unit| !unit.is_space()) else {
            return 0;
        };
        if before[last].label.is_some() {
            return last;
        }
        let word = before[last].is_word();
        before[..last]
            .iter()
            .rposition(|unit| unit.ends_token() || unit.is_word() != word)
            .map_or(0, |edge| edge + 1)
    }

    fn word_right(&self) -> usize {
        let end = self.units.len();
        let Some(first) = (self.cursor..end).find(|&i| !self.units[i].is_space()) else {
            return end;
        };
        if self.units[first].label.is_some() {
            return first + 1;
        }
        let word = self.units[first].is_word();
        (first + 1..end)
            .find(|&i| self.units[i].ends_token() || self.units[i].is_word() != word)
            .unwrap_or(end)
    }

    fn move_row(&mut self, up: bool, goal: Option<usize>) {
        let layout = layout(&self.units, self.columns.load(Ordering::Relaxed));
        let (row, column) = layout.positions[self.cursor];
        let edge = if up { 0 } else { layout.rows.len() - 1 };
        if row == edge {
            self.recall(up);
            return;
        }
        let goal = goal.unwrap_or(column);
        let target = (if up { row - 1 } else { row + 1 }, goal);
        let reached = layout
            .positions
            .partition_point(|position| *position <= target)
            .saturating_sub(1);
        // A placeholder can fill the whole next row, leaving no stop on it.
        self.cursor = if up {
            reached
        } else {
            reached.max(self.cursor + 1)
        };
        self.goal_column = Some(goal);
    }

    fn history_entry(&self, index: usize) -> Option<Vec<Unit>> {
        let result = self.history.get(index, SearchDirection::Reverse).ok()??;
        Some(segment(&normalize(&result.entry)))
    }

    fn recall(&mut self, older: bool) {
        let target = match (self.history_index, older) {
            (None, true) => self.history.len().checked_sub(1),
            (Some(index), true) => index.checked_sub(1),
            (Some(index), false) => Some(index + 1),
            (None, false) => None,
        };
        let Some(target) = target else {
            return;
        };
        match self.history_entry(target) {
            Some(units) => {
                if self.history_index.is_none() {
                    self.draft = (std::mem::take(&mut self.units), self.cursor);
                }
                self.history_index = Some(target);
                self.replace_all(units);
            }
            None => {
                let (units, cursor) = std::mem::take(&mut self.draft);
                self.history_index = None;
                self.replace_all(units);
                self.cursor = cursor;
            }
        }
    }

    fn search_key(&mut self, key: KeyEvent) {
        let Some(search) = &mut self.search else {
            return;
        };
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        match key.code {
            KeyCode::Esc => self.search = None,
            KeyCode::Enter => {
                let found = search.found;
                self.search = None;
                if let Some(units) = found.and_then(|index| self.history_entry(index)) {
                    self.history_index = None;
                    self.replace_all(units);
                }
            }
            KeyCode::Backspace => {
                search.query.pop();
                self.search_from_latest();
            }
            KeyCode::Char(c) if ctrl != alt => match c.to_ascii_lowercase() {
                'c' if ctrl => self.search = None,
                'r' if ctrl => {
                    let older = search.found.and_then(|index| index.checked_sub(1));
                    if let Some(found) = older.and_then(|start| self.find_entry(start)) {
                        self.set_found(Some(found));
                    }
                }
                _ => {}
            },
            KeyCode::Char(c) => {
                search.query.push(c);
                self.search_from_latest();
            }
            _ => {}
        }
    }

    fn find_entry(&self, start: usize) -> Option<usize> {
        let query = &self.search.as_ref()?.query;
        let result = self
            .history
            .search(query, start, SearchDirection::Reverse)
            .ok()??;
        Some(result.idx)
    }

    fn search_from_latest(&mut self) {
        let latest = self.history.len().checked_sub(1);
        let found = latest.and_then(|start| self.find_entry(start));
        self.set_found(found);
    }

    fn set_found(&mut self, found: Option<usize>) {
        if let Some(search) = &mut self.search {
            search.found = found;
        }
    }

    fn refresh_popup(&mut self) {
        let previous = self.popup.take();
        if self.popup_dismissed || self.search.is_some() {
            return;
        }
        let Some(mut popup) = self.command_popup().or_else(|| self.file_popup()) else {
            return;
        };
        if let Some(previous) = previous {
            if previous.kind == popup.kind && previous.query == popup.query {
                popup.selected = previous.selected.min(popup.items.len() - 1);
            }
        }
        self.popup = Some(popup);
    }

    /// The token around the cursor after its one-character sigil.
    fn token(&self, start: usize, sigil: &str) -> Option<(Range<usize>, String)> {
        let opener = self.units.get(start)?;
        if start >= self.cursor || opener.label.is_some() || opener.text != sigil {
            return None;
        }
        let end = self.units[self.cursor..]
            .iter()
            .position(Unit::ends_token)
            .map_or(self.units.len(), |offset| self.cursor + offset);
        let query = self.units[start + 1..end]
            .iter()
            .map(|unit| unit.text.as_str())
            .collect();
        Some((start..end, query))
    }

    fn command_popup(&self) -> Option<Popup> {
        if self.units.iter().any(Unit::is_newline)
            || self.units[..self.cursor].iter().any(Unit::ends_token)
        {
            return None;
        }
        let (token, query) = self.token(0, "/")?;
        let lower = query.to_lowercase();
        let mut matches: Vec<(u8, &Command)> = self
            .commands
            .iter()
            .filter_map(|command| {
                let name = command.name.to_lowercase();
                let rank = if name == lower {
                    0
                } else if name.starts_with(&lower) {
                    1
                } else if name.contains(&lower) {
                    2
                } else {
                    return None;
                };
                Some((rank, command))
            })
            .collect();
        if matches.is_empty() {
            return None;
        }
        matches.sort_by_key(|(rank, _)| *rank);
        let items = matches
            .into_iter()
            .map(|(_, command)| {
                let summary = command.description.lines().next().unwrap_or("");
                (format!("/{}", command.name), summary.to_string())
            })
            .collect();
        Some(Popup {
            kind: PopupKind::Command,
            token,
            query,
            items,
            selected: 0,
        })
    }

    fn file_popup(&mut self) -> Option<Popup> {
        let previous = self.units[..self.cursor].iter().rposition(Unit::ends_token);
        if previous.is_some_and(|index| self.units[index].label.is_some()) {
            return None;
        }
        let (token, query) = self.token(previous.map_or(0, |index| index + 1), "@")?;
        let items = match self.files.files(&self.working_dir)? {
            Some(files) => match_files(files, &query),
            None => match_files(&directory_files(&self.working_dir, &query), &query),
        };
        (!items.is_empty()).then_some(Popup {
            kind: PopupKind::File,
            token,
            query,
            items,
            selected: 0,
        })
    }

    fn complete(&mut self, popup: Popup) {
        let (label, _) = &popup.items[popup.selected];
        let units = match popup.kind {
            PopupKind::Command => segment(label),
            PopupKind::File => segment(&format!("@{label}")),
        };
        self.cursor = popup.token.start + units.len();
        self.units.splice(popup.token, units);
        if popup.kind == PopupKind::File && label.ends_with('/') {
            return;
        }
        if self.units.get(self.cursor).is_some_and(Unit::is_space) {
            self.cursor += 1;
        } else {
            self.insert(" ");
        }
    }

    /// The box, then the popup rows below it.
    pub fn render(&self, width: usize, max_rows: usize) -> Frame {
        let bordered = width >= MIN_BORDERED_WIDTH && max_rows >= MIN_BORDERED_ROWS;
        let (inner, border_rows) = if bordered { (width - 3, 2) } else { (width, 0) };
        // One column stays free so the cursor fits after a full row.
        let columns = inner.saturating_sub(PROMPT_WIDTH + 1).max(1);
        self.columns.store(columns, Ordering::Relaxed);

        let budget = max_rows.saturating_sub(border_rows).max(1);
        let popup_lines = self.popup.as_ref().map_or_else(Vec::new, |popup| {
            popup.render(popup.items.len().min(POPUP_ROWS).min(budget - 1))
        });
        let (content, (row, column)) = match &self.search {
            Some(search) => self.render_search(search, inner, columns, budget),
            None => self.render_input(columns, budget - popup_lines.len()),
        };

        let mut lines = Vec::with_capacity(content.len() + border_rows + popup_lines.len());
        let mut cursor = (column, row);
        if bordered {
            cursor = (column + 2, row + 1);
            let rule = "─".repeat(width - 2);
            lines.push(Line::new(format!("╭{rule}╮"), dim()));
            for line in content {
                let mut boxed = Line::new("│ ", dim());
                let padding = inner.saturating_sub(line.width());
                boxed.spans.extend(line.spans);
                boxed.push(" ".repeat(padding), plain());
                boxed.push("│", dim());
                lines.push(boxed);
            }
            lines.push(Line::new(format!("╰{rule}╯"), dim()));
        } else {
            lines.extend(content);
        }
        lines.extend(popup_lines);
        Frame {
            lines: lines.iter().map(|line| line.truncate(width)).collect(),
            cursor: Some((
                cursor.0.min(width.saturating_sub(1)) as u16,
                cursor.1 as u16,
            )),
        }
    }

    fn render_input(&self, columns: usize, max_rows: usize) -> (Vec<Line>, (usize, usize)) {
        if self.units.is_empty() {
            let hint = Line::new(PLACEHOLDER, dim()).truncate(columns);
            let mut line = Line::raw("> ");
            line.spans.extend(hint.spans);
            return (vec![line], (0, PROMPT_WIDTH));
        }
        let layout = layout(&self.units, columns);
        let (row, column) = layout.positions[self.cursor];
        let first = (row + 1).saturating_sub(max_rows);
        let lines = layout
            .rows
            .iter()
            .enumerate()
            .skip(first)
            .take(max_rows)
            .map(|(index, text)| {
                Line::raw(if index == 0 { "> " } else { "  " }).span(text, plain())
            })
            .collect();
        (lines, (row - first, column + PROMPT_WIDTH))
    }

    fn render_search(
        &self,
        search: &Search,
        inner: usize,
        columns: usize,
        max_rows: usize,
    ) -> (Vec<Line>, (usize, usize)) {
        let query = tail(&search.query, inner.saturating_sub(SEARCH_LABEL.len() + 1));
        let header = Line::new(SEARCH_LABEL, dim()).span(query, plain());
        let cursor = (0, header.width());
        let mut lines = vec![header];
        match search.found.and_then(|index| self.history_entry(index)) {
            Some(entry) => lines.extend(
                layout(&entry, columns)
                    .rows
                    .iter()
                    .map(|text| Line::raw("  ").span(text, plain())),
            ),
            None if !search.query.is_empty() => lines.push(Line::new("  no match", dim())),
            None => {}
        }
        lines.truncate(max_rows);
        (lines, cursor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn composer(dir: &TempDir) -> Composer {
        Composer::new(
            dir.path().join("state").join("history.txt"),
            dir.path().to_path_buf(),
        )
    }

    fn press(composer: &mut Composer, code: KeyCode) -> ComposerAction {
        composer.handle_key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn control(composer: &mut Composer, c: char) -> ComposerAction {
        composer.handle_key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL))
    }

    fn type_text(composer: &mut Composer, text: &str) {
        for c in text.chars() {
            press(composer, KeyCode::Char(c));
        }
    }

    #[test]
    fn cursor_column_accounts_for_wide_characters_and_wrapping() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        type_text(&mut composer, "a日本");
        assert_eq!(composer.render(20, 10).cursor, Some((9, 1)));
        press(&mut composer, KeyCode::Left);
        assert_eq!(composer.render(20, 10).cursor, Some((7, 1)));

        // Four text columns: "a日" leaves one free, too narrow for "本".
        press(&mut composer, KeyCode::End);
        let frame = composer.render(10, 10);
        assert_eq!(frame.cursor, Some((6, 2)));
        assert_eq!(frame.lines[1].text(), "│ > a日  │");
        assert!(frame.lines.iter().all(|line| line.width() == 10));
    }

    #[test]
    fn combining_mark_joins_the_previous_grapheme() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        type_text(&mut composer, "e\u{301}");
        assert_eq!(composer.render(20, 10).cursor, Some((5, 1)));
        press(&mut composer, KeyCode::Backspace);
        assert_eq!(composer.text(), "");
    }

    #[test]
    fn scrolls_to_keep_the_cursor_visible() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        composer.set_text("1\n2\n3\n4");
        let frame = composer.render(20, 4);
        assert_eq!(frame.lines.len(), 4);
        assert_eq!(frame.cursor, Some((5, 2)));
        assert!(frame.lines[2].text().contains('4'));
    }

    #[test]
    fn backslash_enter_inserts_a_newline() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        type_text(&mut composer, "one\\");
        assert_eq!(press(&mut composer, KeyCode::Enter), ComposerAction::None);
        type_text(&mut composer, "two");
        assert_eq!(
            press(&mut composer, KeyCode::Enter),
            ComposerAction::Submit("one\ntwo".to_string())
        );
    }

    #[test]
    fn history_navigation_preserves_the_draft_and_persists() {
        let dir = TempDir::new().unwrap();
        let mut first = composer(&dir);
        for entry in ["first", "/second"] {
            type_text(&mut first, entry);
            press(&mut first, KeyCode::Enter);
        }

        let mut composer = composer(&dir);
        type_text(&mut composer, "draft");
        press(&mut composer, KeyCode::Up);
        assert_eq!(composer.text(), "/second");
        press(&mut composer, KeyCode::Up);
        press(&mut composer, KeyCode::Up);
        assert_eq!(composer.text(), "first");
        press(&mut composer, KeyCode::Down);
        press(&mut composer, KeyCode::Down);
        assert_eq!(composer.text(), "draft");
    }

    #[test]
    fn reverse_search_accepts_or_cancels() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        for entry in ["cargo one", "cargo two", "other"] {
            type_text(&mut composer, entry);
            press(&mut composer, KeyCode::Enter);
        }
        type_text(&mut composer, "draft");
        control(&mut composer, 'r');
        type_text(&mut composer, "cargo");
        assert_eq!(press(&mut composer, KeyCode::Esc), ComposerAction::None);
        assert_eq!(composer.text(), "draft");

        control(&mut composer, 'r');
        type_text(&mut composer, "cargo");
        control(&mut composer, 'r');
        assert_eq!(press(&mut composer, KeyCode::Enter), ComposerAction::None);
        assert_eq!(composer.text(), "cargo one");
    }

    #[test]
    fn large_paste_is_atomic_and_expands_on_submit() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        type_text(&mut composer, "see ");
        composer.handle_paste("1\r\n2\r3\n4\n5\n6");
        let shown = composer.render(60, 10).lines[1].text();
        assert!(shown.contains("see [Pasted text #1 +6 lines]"));

        press(&mut composer, KeyCode::Backspace);
        assert_eq!(composer.text(), "see ");
        composer.handle_paste("1\r\n2\r3\n4\n5\n6");
        assert_eq!(
            press(&mut composer, KeyCode::Enter),
            ComposerAction::Submit("see 1\n2\n3\n4\n5\n6".to_string())
        );
    }

    #[test]
    fn slash_popup_enter_submits_the_selected_command() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        composer.set_commands(
            ["remodel", "model", "mode"]
                .map(|name| Command {
                    name: name.to_string(),
                    description: format!("about {name}"),
                })
                .into(),
        );
        type_text(&mut composer, "/mod");
        let frame = composer.render(40, 20);
        let rows: Vec<String> = frame.lines[3..].iter().map(Line::text).collect();
        assert_eq!(
            rows,
            [
                "  /model    about model",
                "  /mode     about mode",
                "  /remodel  about remodel",
            ]
        );
        press(&mut composer, KeyCode::Down);
        assert_eq!(
            press(&mut composer, KeyCode::Enter),
            ComposerAction::Submit("/mode".to_string())
        );

        // An exact name wins over an earlier longer one.
        type_text(&mut composer, "/mode");
        press(&mut composer, KeyCode::Tab);
        assert_eq!(composer.text(), "/mode ");
    }

    #[test]
    fn control_c_clears_then_interrupts() {
        let dir = TempDir::new().unwrap();
        let mut composer = composer(&dir);
        type_text(&mut composer, "text");
        assert_eq!(control(&mut composer, 'c'), ComposerAction::None);
        assert_eq!(composer.text(), "");
        assert_eq!(control(&mut composer, 'c'), ComposerAction::Interrupt);
    }
}
