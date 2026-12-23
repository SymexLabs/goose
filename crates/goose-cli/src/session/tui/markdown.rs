use bat::assets::HighlightingAssets;
use bat::config::Config;
use bat::controller::Controller;
use bat::input::Input;
use bat::output::OutputHandle;
use crossterm::style::{Color, ContentStyle, Stylize};
use pulldown_cmark::{Alignment, CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use std::iter::Peekable;

use super::text::{dim, plain, sanitize, Line, ACCENT};

/// Below this many columns nested content is unreadable, so markers and indentation are dropped.
const MIN_NESTED_WIDTH: usize = 6;

/// The open block is highlighted again for every streamed line, which gets slow for huge blocks.
const MAX_HIGHLIGHT_BYTES: usize = 32 * 1024;

const COLUMN_SEPARATOR: &str = " │ ";

type Events<'a> = Peekable<Parser<'a>>;

fn options() -> Options {
    Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS
}

pub fn render_markdown(text: &str, width: usize) -> Vec<Line> {
    let width = width.max(1);
    let parser = Parser::new_ext(text, options());
    // Streamed blocks are rendered one at a time, so a definition cannot resolve links in
    // earlier blocks and would otherwise vanish without a trace.
    let mut definitions: Vec<(usize, String)> = parser
        .reference_definitions()
        .iter()
        .map(|(label, definition)| {
            (
                definition.span.start,
                format!("[{label}]: {}", definition.dest),
            )
        })
        .collect();
    definitions.sort();

    let mut rows = render_blocks(&mut parser.peekable(), width, false);
    if !definitions.is_empty() && !rows.is_empty() {
        rows.push(Line::default());
    }
    for (_, definition) in definitions {
        rows.extend(Line::new(definition, dim()).wrap(width, 2));
    }
    rows
}

/// Offsets at which `text` can be cut so that every piece but the last holds only finished
/// top-level blocks. Offsets never move when more text is appended.
pub(super) fn block_boundaries(text: &str) -> Vec<usize> {
    let complete = text.rfind('\n').and_then(|end| text.get(..=end));
    let Some(complete) = complete else {
        return Vec::new();
    };

    let mut depth = 0usize;
    let mut blocks = Vec::new();
    for (event, range) in Parser::new_ext(complete, options()).into_offset_iter() {
        if depth == 0 {
            let ends_at_blank_line = matches!(
                event,
                Event::Rule
                    | Event::Start(
                        Tag::Paragraph
                            | Tag::Heading { .. }
                            | Tag::Table(_)
                            | Tag::CodeBlock(CodeBlockKind::Fenced(_))
                    )
            );
            blocks.push((range, ends_at_blank_line));
        }
        match event {
            Event::Start(_) => depth += 1,
            Event::End(_) => depth -= 1,
            _ => {}
        }
    }

    blocks
        .iter()
        .enumerate()
        .filter_map(|(index, (range, ends_at_blank_line))| {
            let blank = ends_at_blank_line
                .then(|| after_blank_line(complete, range.end))
                .flatten();
            let next = blocks
                .get(index + 1)
                .map(|(next, _)| line_start(complete, next.start));
            blank.into_iter().chain(next).min()
        })
        .collect()
}

fn line_start(text: &str, position: usize) -> usize {
    text.get(..position)
        .and_then(|before| before.rfind('\n'))
        .map_or(0, |newline| newline + 1)
}

fn after_blank_line(text: &str, from: usize) -> Option<usize> {
    let mut position = from;
    let mut at_line_start = line_start(text, from) == from;
    for line in text.get(from..)?.split_inclusive('\n') {
        position += line.len();
        if at_line_start && line.trim().is_empty() {
            return Some(position);
        }
        at_line_start = true;
    }
    None
}

/// Prefixes the first row of `body` with `first` and all others with `rest`, which must be as
/// wide. `body` receives the width that remains.
pub(super) fn nest(
    width: usize,
    first: &Line,
    rest: &Line,
    body: impl FnOnce(usize) -> Vec<Line>,
) -> Vec<Line> {
    let indent = first.width();
    if width < indent + MIN_NESTED_WIDTH {
        return body(width.max(1));
    }
    body(width - indent)
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            let prefix = if index == 0 { first } else { rest };
            if row.spans.is_empty() && prefix.text().trim().is_empty() {
                return row;
            }
            let mut line = prefix.clone();
            line.spans.extend(row.spans);
            line
        })
        .collect()
}

fn is_inline(event: &Event) -> bool {
    match event {
        Event::Start(tag) => matches!(
            tag,
            Tag::Emphasis | Tag::Strong | Tag::Strikethrough | Tag::Link { .. } | Tag::Image { .. }
        ),
        Event::End(tag) => matches!(
            tag,
            TagEnd::Emphasis
                | TagEnd::Strong
                | TagEnd::Strikethrough
                | TagEnd::Link
                | TagEnd::Image
        ),
        Event::Rule | Event::Html(_) => false,
        _ => true,
    }
}

/// Renders sibling blocks up to, but not including, the end of their container.
fn render_blocks(events: &mut Events, width: usize, in_list_item: bool) -> Vec<Line> {
    let mut rows: Vec<Line> = Vec::new();
    while let Some(event) = events.peek() {
        if matches!(event, Event::End(_)) {
            break;
        }
        let attached = in_list_item && matches!(event, Event::Start(Tag::List(_)));
        let block = if is_inline(event) {
            wrap_all(render_inline(events, plain()), width)
        } else {
            match events.next() {
                Some(Event::Start(tag)) => render_block(events, tag, width),
                Some(Event::Rule) => vec![Line::new("─".repeat(width), dim())],
                _ => Vec::new(),
            }
        };
        if block.is_empty() {
            continue;
        }
        if !rows.is_empty() && !attached {
            rows.push(Line::default());
        }
        rows.extend(block);
    }
    rows
}

fn render_block(events: &mut Events, tag: Tag, width: usize) -> Vec<Line> {
    match tag {
        Tag::CodeBlock(kind) => {
            let language: &str = match &kind {
                CodeBlockKind::Fenced(info) => info,
                CodeBlockKind::Indented => "",
            };
            let code = raw_text(events);
            let indent = Line::raw("  ");
            nest(width, &indent, &indent, |width| {
                let code = code.trim_end().trim_start_matches('\n');
                wrap_all(code_lines(code, language), width)
            })
        }
        Tag::HtmlBlock => {
            let html = raw_text(events);
            wrap_all(
                html.trim_end().lines().map(|line| Line::new(line, dim())),
                width,
            )
        }
        Tag::List(start) => render_list(events, start, width),
        Tag::Table(alignments) => render_table(events, &alignments, width),
        tag => {
            let rows = match tag {
                Tag::Heading { .. } => wrap_all(render_inline(events, plain().bold()), width),
                Tag::BlockQuote(_) => {
                    let bar = Line::new("▎ ", dim());
                    nest(width, &bar, &bar, |width| {
                        render_blocks(events, width, false)
                    })
                }
                _ => render_blocks(events, width, false),
            };
            events.next();
            rows
        }
    }
}

fn render_list(events: &mut Events, start: Option<u64>, width: usize) -> Vec<Line> {
    let mut rows = Vec::new();
    let mut number = start;
    while let Some(Event::Start(_)) = events.next() {
        let marker = match &mut number {
            Some(number) => {
                let marker = format!("{number}. ");
                *number = number.saturating_add(1);
                marker
            }
            None => "- ".to_string(),
        };
        let indent = Line::raw(" ".repeat(marker.len()));
        rows.extend(nest(width, &Line::raw(marker), &indent, |width| {
            let mut item = render_blocks(events, width, true);
            if item.is_empty() {
                item.push(Line::default());
            }
            item
        }));
        events.next();
    }
    rows
}

fn render_table(events: &mut Events, alignments: &[Alignment], width: usize) -> Vec<Line> {
    let mut header: Vec<Line> = Vec::new();
    let mut body: Vec<Vec<Line>> = Vec::new();
    let mut row = Vec::new();
    let mut cell_style = plain().bold();
    while let Some(event) = events.next() {
        match event {
            Event::Start(Tag::TableCell) => {
                let mut cell = Line::default();
                for line in render_inline(events, cell_style) {
                    if !cell.spans.is_empty() {
                        cell.push(" ", cell_style);
                    }
                    cell.spans.extend(line.spans);
                }
                row.push(cell);
            }
            Event::End(TagEnd::TableHead) => {
                header = std::mem::take(&mut row);
                cell_style = plain();
            }
            Event::End(TagEnd::TableRow) => body.push(std::mem::take(&mut row)),
            Event::End(TagEnd::Table) => break,
            _ => {}
        }
    }

    let mut widths: Vec<usize> = header.iter().map(Line::width).collect();
    for row in &body {
        for (column, cell) in widths.iter_mut().zip(row) {
            *column = (*column).max(cell.width());
        }
    }
    let separators = COLUMN_SEPARATOR.chars().count() * widths.len().saturating_sub(1);
    if widths.iter().sum::<usize>() + separators > width {
        return render_records(header, body, width);
    }

    let rule: Vec<String> = widths.iter().map(|column| "─".repeat(*column)).collect();
    let mut rows = vec![
        align_row(header, &widths, alignments),
        Line::new(rule.join("─┼─"), dim()),
    ];
    rows.extend(
        body.into_iter()
            .map(|row| align_row(row, &widths, alignments)),
    );
    rows
}

fn align_row(cells: Vec<Line>, widths: &[usize], alignments: &[Alignment]) -> Line {
    let mut row = Line::default();
    for (index, (cell, (width, alignment))) in cells
        .into_iter()
        .zip(widths.iter().zip(alignments))
        .enumerate()
    {
        if index > 0 {
            row.push(COLUMN_SEPARATOR, dim());
        }
        let space = width.saturating_sub(cell.width());
        let before = match alignment {
            Alignment::None | Alignment::Left => 0,
            Alignment::Center => space / 2,
            Alignment::Right => space,
        };
        row.push(" ".repeat(before), plain());
        row.spans.extend(cell.spans);
        if index + 1 < widths.len() {
            row.push(" ".repeat(space - before), plain());
        }
    }
    row
}

fn render_records(header: Vec<Line>, body: Vec<Vec<Line>>, width: usize) -> Vec<Line> {
    if body.is_empty() {
        return wrap_all(header, width);
    }
    let mut rows = Vec::new();
    for record in body {
        if !rows.is_empty() {
            rows.push(Line::default());
        }
        for (name, cell) in header.iter().zip(record) {
            let mut line = name.clone().span(": ", plain().bold());
            line.spans.extend(cell.spans);
            rows.extend(line.wrap(width, 2));
        }
    }
    rows
}

fn render_inline(events: &mut Events, base: ContentStyle) -> Vec<Line> {
    let mut lines = Vec::new();
    let mut line = Line::default();
    let mut style = base;
    let mut outer_styles = Vec::new();
    let mut links: Vec<(String, String)> = Vec::new();
    while let Some(event) = events.next_if(is_inline) {
        match event {
            Event::Start(tag) => {
                outer_styles.push(style);
                style = match tag {
                    Tag::Emphasis => style.italic(),
                    Tag::Strong => style.bold(),
                    Tag::Strikethrough => style.crossed_out(),
                    Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. } => {
                        links.push((dest_url.to_string(), String::new()));
                        style.underlined()
                    }
                    _ => style,
                };
            }
            Event::End(tag) => {
                style = outer_styles.pop().unwrap_or(base);
                if !matches!(tag, TagEnd::Link | TagEnd::Image) {
                    continue;
                }
                if let Some((url, label)) = links.pop() {
                    let shown = url.strip_prefix("mailto:").unwrap_or(&url);
                    if label.is_empty() {
                        line.push(&url, dim());
                    } else if label != url && label != shown {
                        line.push(format!(" ({url})"), dim());
                    }
                }
            }
            Event::Text(text) => {
                if let Some((_, label)) = links.last_mut() {
                    label.push_str(&text);
                }
                line.push(&text, style);
            }
            Event::Code(code) => {
                if let Some((_, label)) = links.last_mut() {
                    label.push_str(&code);
                }
                line.push(&code, style.with(ACCENT));
            }
            // Models use single newlines on purpose, so they are kept instead of reflowed.
            Event::SoftBreak | Event::HardBreak => lines.push(std::mem::take(&mut line)),
            Event::InlineHtml(html) => match &*html {
                "<br>" | "<br/>" | "<br />" => lines.push(std::mem::take(&mut line)),
                html => line.push(html.replace('\n', " "), style),
            },
            Event::TaskListMarker(checked) => {
                line.push(if checked { "☒ " } else { "☐ " }, plain());
            }
            _ => {}
        }
    }
    lines.push(line);
    lines.retain(|line| !line.spans.is_empty());
    lines
}

fn raw_text(events: &mut Events) -> String {
    let mut raw = String::new();
    while let Some(Event::Text(text) | Event::Html(text)) = events.next() {
        raw.push_str(&text);
    }
    raw
}

fn wrap_all(lines: impl IntoIterator<Item = Line>, width: usize) -> Vec<Line> {
    lines
        .into_iter()
        .flat_map(|line| line.wrap(width, 0))
        .collect()
}

fn code_lines(code: &str, info: &str) -> Vec<Line> {
    let lines: Vec<String> = code.lines().map(sanitize).collect();
    let language = info
        .split([' ', '\t', ',', '{', '}'])
        .find(|token| !token.is_empty());
    language
        .and_then(|language| highlight(&lines, language))
        .unwrap_or_else(|| lines.iter().map(Line::raw).collect())
}

/// bat does not re-export syntect, so highlighting goes through its ANSI output. The "ansi"
/// theme only uses the terminal's own palette and suits light and dark backgrounds.
fn highlight(lines: &[String], language: &str) -> Option<Vec<Line>> {
    thread_local! {
        static ASSETS: HighlightingAssets = HighlightingAssets::from_binary();
    }

    let mut source = lines.join("\n");
    if source.len() > MAX_HIGHLIGHT_BYTES {
        return None;
    }
    source.push('\n');

    let config = Config {
        language: Some(language),
        colored_output: true,
        theme: "ansi".to_string(),
        ..Default::default()
    };
    let mut output = String::new();
    ASSETS
        .with(|assets| {
            Controller::new(&config, assets).run(
                vec![Input::from_reader(Box::new(source.as_bytes()))],
                Some(&mut OutputHandle::FmtWrite(&mut output)),
            )
        })
        .ok()?;

    let highlighted: Vec<Line> = output.lines().map(parse_ansi_line).collect();
    (highlighted.len() == lines.len()).then_some(highlighted)
}

fn parse_ansi_line(text: &str) -> Line {
    let mut parts = text.split("\x1b[");
    let mut line = Line::raw(parts.next().unwrap_or_default());
    for (codes, text) in parts.filter_map(|part| part.split_once('m')) {
        line.push(text, ansi_style(codes));
    }
    line
}

fn ansi_style(codes: &str) -> ContentStyle {
    let mut style = plain();
    let mut codes = codes.split(';').filter_map(|code| code.parse::<u8>().ok());
    while let Some(code) = codes.next() {
        style = match code {
            1 => style.bold(),
            4 => style.underlined(),
            30..=37 => style.with(Color::AnsiValue(code - 30)),
            38 => match (codes.next(), codes.next()) {
                (Some(5), Some(color)) => style.with(Color::AnsiValue(color)),
                _ => style,
            },
            _ => style,
        };
    }
    style
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered(text: &str, width: usize) -> Vec<String> {
        render_markdown(text, width)
            .iter()
            .map(Line::text)
            .collect()
    }

    #[test]
    fn nested_lists_hang_under_their_markers() {
        assert_eq!(
            rendered("intro\n\n9. alpha beta gamma\n   - inner\n10. next", 14),
            [
                "intro",
                "",
                "9. alpha beta",
                "   gamma",
                "   - inner",
                "10. next"
            ]
        );
    }

    #[test]
    fn wide_tables_become_records() {
        let table = "| Name | Size |\n|---|---:|\n| alpha | 1 |\n| b | 20 |";
        assert_eq!(
            rendered(table, 40),
            [
                "Name  │ Size",
                "──────┼─────",
                "alpha │    1",
                "b     │   20"
            ]
        );
        assert_eq!(
            rendered(table, 11),
            ["Name: alpha", "Size: 1", "", "Name: b", "Size: 20"]
        );
    }

    #[test]
    fn highlighting_keeps_the_code_intact() {
        let rows = render_markdown("```rust\nfn main() {\n\n    let a = \"b\";\n}\n```", 40);
        let text: Vec<_> = rows.iter().map(Line::text).collect();
        assert_eq!(text, ["  fn main() {", "", "      let a = \"b\";", "  }"]);
        assert!(rows
            .iter()
            .flat_map(|row| &row.spans)
            .any(|span| span.style != plain()));
    }

    #[test]
    fn boundaries_wait_for_open_lists_and_fences() {
        assert_eq!(block_boundaries("para\n\nnext"), [6]);
        assert!(block_boundaries("1. a\n\n2").is_empty());
        assert!(block_boundaries("```\na\n\nb\n\n").is_empty());
        assert_eq!(block_boundaries("```\na\n\nb\n```\n\n"), [14]);
        assert_eq!(block_boundaries("- a\n\n    code\n\ntext\n"), [15]);
    }

    #[test]
    fn reference_definitions_stay_visible() {
        assert_eq!(
            rendered("[1]: https://example.com", 40),
            ["[1]: https://example.com"]
        );
    }
}
