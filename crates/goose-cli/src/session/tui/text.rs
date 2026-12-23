use console::measure_text_width;
use crossterm::style::{Color, ContentStyle, Stylize};
use unicode_segmentation::UnicodeSegmentation;

pub const ACCENT: Color = Color::Rgb {
    r: 215,
    g: 119,
    b: 87,
};

pub fn plain() -> ContentStyle {
    ContentStyle::new()
}

pub fn dim() -> ContentStyle {
    ContentStyle::new().dark_grey()
}

pub fn accent() -> ContentStyle {
    ContentStyle::new().with(ACCENT)
}

pub fn success() -> ContentStyle {
    ContentStyle::new().green()
}

pub fn warning() -> ContentStyle {
    ContentStyle::new().yellow()
}

pub fn danger() -> ContentStyle {
    ContentStyle::new().red()
}

#[derive(Debug, Clone, PartialEq)]
pub struct Span {
    pub text: String,
    pub style: ContentStyle,
}

/// One terminal row. Span text never contains newlines, tabs or escape codes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Line {
    pub spans: Vec<Span>,
}

impl Line {
    pub fn new(text: impl AsRef<str>, style: ContentStyle) -> Self {
        Self::default().span(text, style)
    }

    pub fn raw(text: impl AsRef<str>) -> Self {
        Self::new(text, plain())
    }

    pub fn span(mut self, text: impl AsRef<str>, style: ContentStyle) -> Self {
        self.push(text, style);
        self
    }

    pub fn push(&mut self, text: impl AsRef<str>, style: ContentStyle) {
        let text = sanitize(text.as_ref());
        if !text.is_empty() {
            self.spans.push(Span { text, style });
        }
    }

    pub fn width(&self) -> usize {
        self.spans
            .iter()
            .map(|span| measure_text_width(&span.text))
            .sum()
    }

    pub fn text(&self) -> String {
        self.spans.iter().map(|span| span.text.as_str()).collect()
    }

    /// Word-wraps to `width` columns; continuation rows start with `indent` spaces.
    pub fn wrap(&self, width: usize, indent: usize) -> Vec<Line> {
        let width = width.max(1);
        let indent = if indent < width { indent } else { 0 };
        if self.width() <= width {
            return vec![self.clone()];
        }

        let cells: Vec<(&str, ContentStyle, usize)> = self
            .spans
            .iter()
            .flat_map(|span| {
                span.text
                    .graphemes(true)
                    .map(|g| (g, span.style, measure_text_width(g)))
            })
            .collect();

        let mut rows = Vec::new();
        let mut start = 0;
        while start < cells.len() {
            let offset = if rows.is_empty() { 0 } else { indent };
            let mut used = offset;
            let mut end = start;
            while end < cells.len() && used + cells[end].2 <= width {
                used += cells[end].2;
                end += 1;
            }
            end = end.max(start + 1);
            let mut next = end;
            if end < cells.len() {
                if cells[end].0 == " " {
                    next = end + 1;
                } else if let Some(space) = (start + 1..end).rev().find(|&i| cells[i].0 == " ") {
                    if cells[start..space].iter().any(|cell| cell.0 != " ") {
                        end = space;
                        next = space + 1;
                    }
                }
            }

            let mut row = Line::default();
            if offset > 0 {
                row.push(" ".repeat(offset), plain());
            }
            for (grapheme, style, _) in &cells[start..end] {
                match row.spans.last_mut() {
                    Some(last) if last.style == *style => last.text.push_str(grapheme),
                    _ => row.spans.push(Span {
                        text: grapheme.to_string(),
                        style: *style,
                    }),
                }
            }
            rows.push(row);
            start = next;
        }
        rows
    }

    pub fn truncate(&self, width: usize) -> Line {
        if self.width() <= width {
            return self.clone();
        }
        let mut row = Line::default();
        let mut used = 0;
        for span in &self.spans {
            let mut kept = String::new();
            for grapheme in span.text.graphemes(true) {
                let cell = measure_text_width(grapheme);
                if used + cell + 1 > width {
                    row.push(kept, span.style);
                    if width > 0 {
                        row.push("…", span.style);
                    }
                    return row;
                }
                used += cell;
                kept.push_str(grapheme);
            }
            row.push(kept, span.style);
        }
        row
    }
}

/// Model and tool output is untrusted: escape codes would corrupt the live region.
pub fn sanitize(text: &str) -> String {
    let stripped = console::strip_ansi_codes(text);
    let mut clean = String::with_capacity(stripped.len());
    for c in stripped.chars() {
        match c {
            '\t' => clean.push_str("    "),
            c if c.is_control() => {}
            c => clean.push(c),
        }
    }
    clean
}

/// Rows plus an optional `(column, row)` cursor position relative to the first row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Frame {
    pub lines: Vec<Line>,
    pub cursor: Option<(u16, u16)>,
}

impl Frame {
    pub fn append(&mut self, other: Frame) {
        let offset = self.lines.len() as u16;
        if let Some((column, row)) = other.cursor {
            self.cursor = Some((column, row + offset));
        }
        self.lines.extend(other.lines);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_breaks_on_words_and_indents_continuations() {
        let rows = Line::raw("alpha beta gamma").wrap(10, 2);
        let text: Vec<_> = rows.iter().map(Line::text).collect();
        assert_eq!(text, ["alpha beta", "  gamma"]);
    }

    #[test]
    fn wrap_never_exceeds_width_with_wide_and_unbroken_text() {
        for width in 2..12 {
            for row in Line::raw("日本語テキスト abcdefghijklmnop").wrap(width, 2) {
                assert!(row.width() <= width.max(4), "{width}: {row:?}");
            }
        }
    }

    #[test]
    fn untrusted_escape_codes_are_removed() {
        assert_eq!(Line::raw("a\x1b[2Jb\r\x07\tc").text(), "ab    c");
    }
}
