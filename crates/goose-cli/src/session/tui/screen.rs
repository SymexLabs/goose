use std::io::{self, Stdout, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Once;

use console::measure_text_width;
use crossterm::cursor::{Hide, MoveToColumn, MoveUp, Show};
use crossterm::event::{DisableBracketedPaste, EnableBracketedPaste};
use crossterm::style::{Print, PrintStyledContent};
use crossterm::terminal::{self, BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate};
use crossterm::{execute, queue};
use unicode_segmentation::UnicodeSegmentation;

use super::text::{Frame, Line};

/// Whether the terminal is in TUI mode. Global because the panic hook has to know.
static ACTIVE: AtomicBool = AtomicBool::new(false);
static PANIC_HOOK: Once = Once::new();

pub struct Screen {
    renderer: Renderer<Stdout>,
}

impl Screen {
    pub fn enter() -> io::Result<Self> {
        let (columns, rows) = terminal::size()?;
        PANIC_HOOK.call_once(install_panic_hook);
        activate()?;
        Ok(Self {
            renderer: Renderer::new(io::stdout(), columns, rows),
        })
    }

    pub fn width(&self) -> usize {
        self.renderer.width
    }

    pub fn height(&self) -> usize {
        self.renderer.height
    }

    pub fn commit(&mut self, lines: Vec<Line>) {
        self.renderer.pending.extend(lines);
    }

    pub fn draw(&mut self, live: &Frame) -> io::Result<()> {
        self.renderer.draw(live)
    }

    pub fn resize(&mut self, columns: u16, rows: u16) {
        self.renderer.resize(columns, rows);
    }

    pub fn suspend(&mut self) -> io::Result<()> {
        if !ACTIVE.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        let erased = self.renderer.erase();
        erased.and(restore_terminal())
    }

    pub fn resume(&mut self) -> io::Result<()> {
        if ACTIVE.load(Ordering::SeqCst) {
            return Ok(());
        }
        let (columns, rows) = terminal::size()?;
        activate()?;
        self.renderer.drawn = Frame::default();
        self.renderer.resize(columns, rows);
        Ok(())
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let _ = self.suspend();
        if !self.renderer.pending.is_empty() {
            // Other output, such as a panic message, now sits where the live region was.
            self.renderer.drawn = Frame::default();
            let _ = self.renderer.erase();
        }
    }
}

fn activate() -> io::Result<()> {
    terminal::enable_raw_mode()?;
    if let Err(error) = execute!(io::stdout(), EnableBracketedPaste) {
        let _ = terminal::disable_raw_mode();
        return Err(error);
    }
    ACTIVE.store(true, Ordering::SeqCst);
    Ok(())
}

fn restore_terminal() -> io::Result<()> {
    let modes = execute!(io::stdout(), DisableBracketedPaste, Show);
    modes.and(terminal::disable_raw_mode())
}

fn install_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if ACTIVE.swap(false, Ordering::SeqCst) {
            // The cursor is inside the live region; start the panic message on a clean row.
            let _ = execute!(
                io::stdout(),
                Print("\r\n"),
                Clear(ClearType::FromCursorDown)
            );
            let _ = restore_terminal();
        }
        previous(info);
    }));
}

struct Renderer<W: Write> {
    out: W,
    width: usize,
    height: usize,
    pending: Vec<Line>,
    /// The live region as it was last printed, after clipping.
    drawn: Frame,
    dirty: bool,
}

impl<W: Write> Renderer<W> {
    fn new(out: W, columns: u16, rows: u16) -> Self {
        let mut renderer = Self {
            out,
            width: 0,
            height: 0,
            pending: Vec::new(),
            drawn: Frame::default(),
            dirty: true,
        };
        renderer.resize(columns, rows);
        renderer
    }

    fn resize(&mut self, columns: u16, rows: u16) {
        // Pseudo-terminals without a configured size report 0x0.
        self.width = if columns == 0 { 80 } else { columns.into() };
        self.height = if rows == 0 { 24 } else { rows.into() };
        self.dirty = true;
    }

    fn draw(&mut self, live: &Frame) -> io::Result<()> {
        let frame = self.clip(live);
        if !self.dirty && self.pending.is_empty() && frame == self.drawn {
            return Ok(());
        }

        let mut buffer = Vec::new();
        self.begin(&mut buffer)?;
        for (index, line) in frame.lines.iter().enumerate() {
            if index > 0 {
                queue!(buffer, Print("\r\n"))?;
            }
            print_line(&mut buffer, line)?;
        }
        let (column, row) = cursor_position(&frame);
        let up = frame.lines.len().saturating_sub(row + 1);
        if up > 0 {
            queue!(buffer, MoveUp(up as u16))?;
        }
        queue!(buffer, MoveToColumn(column as u16))?;
        if frame.cursor.is_some() {
            queue!(buffer, Show)?;
        }
        queue!(buffer, EndSynchronizedUpdate)?;

        self.drawn = frame;
        self.dirty = false;
        self.write(&buffer)
    }

    /// Prints queued rows and removes the live region, leaving the cursor where it started.
    fn erase(&mut self) -> io::Result<()> {
        let mut buffer = Vec::new();
        self.begin(&mut buffer)?;
        queue!(buffer, Show, EndSynchronizedUpdate)?;
        self.drawn = Frame::default();
        self.dirty = true;
        self.write(&buffer)
    }

    fn begin(&mut self, buffer: &mut Vec<u8>) -> io::Result<()> {
        queue!(buffer, BeginSynchronizedUpdate, Hide)?;
        let up = self.rows_above_cursor();
        if up > 0 {
            queue!(buffer, MoveUp(up as u16))?;
        }
        queue!(buffer, MoveToColumn(0), Clear(ClearType::FromCursorDown))?;
        for line in self.pending.drain(..) {
            print_line(buffer, &line)?;
            queue!(buffer, Print("\r\n"))?;
        }
        Ok(())
    }

    fn write(&mut self, buffer: &[u8]) -> io::Result<()> {
        self.out.write_all(buffer)?;
        self.out.flush()
    }

    fn clip(&self, live: &Frame) -> Frame {
        let max_rows = (self.height - 1).max(1);
        let hidden = live.lines.len().saturating_sub(max_rows);
        Frame {
            lines: live.lines[hidden..]
                .iter()
                .map(|line| line.truncate(self.width))
                .collect(),
            cursor: live.cursor.and_then(|(column, row)| {
                let row = usize::from(row).checked_sub(hidden)?;
                let column = usize::from(column).min(self.width - 1);
                Some((column as u16, row as u16))
            }),
        }
    }

    /// Measured at the current width: the terminal has already reflowed the printed rows
    /// by the time a resize is reported.
    fn rows_above_cursor(&self) -> usize {
        let (column, row) = cursor_position(&self.drawn);
        let above: usize = self
            .drawn
            .lines
            .iter()
            .take(row)
            .map(|line| reflowed_row(line, line.width().saturating_sub(1), self.width) + 1)
            .sum();
        let within = self
            .drawn
            .lines
            .get(row)
            .map_or(0, |line| reflowed_row(line, column, self.width));
        above + within
    }
}

/// A hidden cursor is parked at the start of the last row.
fn cursor_position(frame: &Frame) -> (usize, usize) {
    match frame.cursor {
        Some((column, row)) => (column.into(), row.into()),
        None => (0, frame.lines.len().saturating_sub(1)),
    }
}

/// Index of the physical row that holds `column` of `line` once wrapped at `width`. Walks
/// graphemes because a wide character that does not fit wraps early.
fn reflowed_row(line: &Line, column: usize, width: usize) -> usize {
    let mut row = 0;
    let mut used = 0;
    let mut seen = 0;
    for grapheme in line.spans.iter().flat_map(|span| span.text.graphemes(true)) {
        let cell = measure_text_width(grapheme);
        if used + cell > width {
            row += 1;
            used = 0;
        }
        if seen + cell > column {
            return row;
        }
        used += cell;
        seen += cell;
    }
    row + (used + column - seen) / width
}

fn print_line(buffer: &mut Vec<u8>, line: &Line) -> io::Result<()> {
    for span in &line.spans {
        queue!(buffer, PrintStyledContent(span.style.apply(&span.text)))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(rows: &[&str], cursor: Option<(u16, u16)>) -> Frame {
        Frame {
            lines: rows.iter().map(Line::raw).collect(),
            cursor,
        }
    }

    fn draw(renderer: &mut Renderer<Vec<u8>>, live: &Frame) -> String {
        renderer.out.clear();
        renderer.draw(live).unwrap();
        String::from_utf8(renderer.out.clone()).unwrap()
    }

    #[test]
    fn identical_frame_writes_nothing() {
        let mut renderer = Renderer::new(Vec::new(), 20, 10);
        let live = frame(&["input"], Some((2, 0)));
        assert!(draw(&mut renderer, &live).contains("input"));
        assert_eq!(draw(&mut renderer, &live), "");
    }

    #[test]
    fn commit_is_printed_once_above_the_live_rows() {
        let mut renderer = Renderer::new(Vec::new(), 20, 10);
        let live = frame(&["top", "bottom"], None);
        draw(&mut renderer, &live);
        renderer.pending.push(Line::raw("done"));
        let output = draw(&mut renderer, &live);
        assert!(
            output.contains("\x1b[1A\x1b[1G\x1b[Jdone\r\ntop\r\nbottom"),
            "{output:?}"
        );
        assert_eq!(draw(&mut renderer, &live), "");
    }

    #[test]
    fn tall_frame_keeps_bottom_rows_and_shifts_cursor() {
        let mut renderer = Renderer::new(Vec::new(), 20, 4);
        let output = draw(
            &mut renderer,
            &frame(&["a", "b", "c", "d", "e"], Some((1, 3))),
        );
        assert!(
            output.contains("\x1b[Jc\r\nd\r\ne\x1b[1A\x1b[2G\x1b[?25h"),
            "{output:?}"
        );

        let output = draw(
            &mut renderer,
            &frame(&["a", "b", "c", "d", "e"], Some((0, 1))),
        );
        assert!(!output.contains("\x1b[?25h"), "{output:?}");
    }

    #[test]
    fn shrinking_clears_from_the_old_first_row() {
        let mut renderer = Renderer::new(Vec::new(), 20, 10);
        draw(&mut renderer, &frame(&["a", "b", "c"], None));
        let output = draw(&mut renderer, &frame(&["z"], None));
        assert!(output.contains("\x1b[2A\x1b[1G\x1b[Jz"), "{output:?}");
        let output = draw(&mut renderer, &frame(&["y"], None));
        assert!(output.contains("\x1b[?25l\x1b[1G\x1b[Jy"), "{output:?}");
    }

    #[test]
    fn narrowing_moves_up_over_reflowed_rows() {
        let mut renderer = Renderer::new(Vec::new(), 10, 10);
        draw(
            &mut renderer,
            &frame(&["aaaaaaaaaa", "bbbbbb"], Some((5, 1))),
        );
        renderer.resize(4, 10);
        let output = draw(&mut renderer, &frame(&["z"], None));
        assert!(output.contains("\x1b[4A\x1b[1G\x1b[Jz"), "{output:?}");
    }

    #[test]
    fn wide_characters_reflow_early() {
        let line = Line::raw("界界界");
        assert_eq!(reflowed_row(&line, 5, 6), 0);
        assert_eq!(reflowed_row(&line, 5, 3), 2);
    }
}
