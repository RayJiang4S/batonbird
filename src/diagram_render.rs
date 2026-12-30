//! Pure-Rust, 100% offline diagram rasterization for mobile-friendly Discord
//! rendering. Converts `mermaid` / `mmd` fences and 2D ASCII/Unicode box & flow
//! diagrams into high-DPI dark-theme PNG images with strict fail-open bounds.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Condvar, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::Duration;

use resvg::{tiny_skia, usvg};

pub const MAX_MERMAID_BYTES: usize = 16_384;
pub const MAX_MERMAID_LINES: usize = 200;
pub const MAX_BOX_BYTES: usize = 16_384;
pub const MAX_BOX_LINES: usize = 120;
pub const MAX_BOX_COLS: usize = 160;
pub const MIN_BOX_LINES: usize = 3;
pub const MIN_BOX_COLS: usize = 16;

const MAX_PNG_DIM: f32 = 2400.0;
const MAX_PNG_PIXELS: u64 = 6_000_000;
const MAX_PNG_BYTES: usize = 2 * 1024 * 1024;
#[cfg(not(debug_assertions))]
const RENDER_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(debug_assertions)]
const RENDER_TIMEOUT: Duration = Duration::from_secs(15);
#[cfg(not(debug_assertions))]
const SLOT_WAIT_TIMEOUT: Duration = Duration::from_millis(750);
#[cfg(debug_assertions)]
const SLOT_WAIT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONCURRENT_RENDERS: usize = 4;
const PNG_MAGIC: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

const DARK_BG_RGB: [u8; 3] = [0x1e, 0x1f, 0x22];
const DARK_BG_HEX: &str = "#1e1f22";

// macOS exposes `Hiragino Sans GB` and `Menlo` directly to fontdb; keep them
// ahead of `PingFang SC` (not indexed in system fontdb) and Linux CJK fallbacks.
const CJK_SANS_FAMILIES: &str = "Hiragino Sans GB, PingFang SC, Microsoft YaHei UI, Microsoft YaHei, SimHei, Noto Sans CJK SC, Noto Sans SC, WenQuanYi Micro Hei, Segoe UI, Helvetica Neue, DejaVu Sans, Liberation Sans, sans-serif";
const CJK_MONO_FAMILIES: &str = "Menlo, Monaco, Cascadia Mono, Consolas, Hiragino Sans GB, PingFang SC, Microsoft YaHei UI, Microsoft YaHei, Noto Sans CJK SC, DejaVu Sans Mono, Liberation Mono, monospace";

static FONT_RESOLVER: OnceLock<usvg::FontdbResolver> = OnceLock::new();
static RENDER_SLOTS: OnceLock<(Mutex<usize>, Condvar)> = OnceLock::new();

fn font_resolver() -> &'static usvg::FontdbResolver {
    FONT_RESOLVER.get_or_init(usvg::FontdbResolver::system)
}

fn render_slots() -> &'static (Mutex<usize>, Condvar) {
    RENDER_SLOTS.get_or_init(|| (Mutex::new(0), Condvar::new()))
}

struct RenderSlotGuard;

impl Drop for RenderSlotGuard {
    fn drop(&mut self) {
        let (lock, cvar) = render_slots();
        let mut active = lock.lock().unwrap_or_else(|p| p.into_inner());
        *active = active.saturating_sub(1);
        cvar.notify_one();
    }
}

fn acquire_render_slot() -> Option<RenderSlotGuard> {
    let (lock, cvar) = render_slots();
    let guard = lock.lock().unwrap_or_else(|p| p.into_inner());
    let (mut active, _) = cvar
        .wait_timeout_while(guard, SLOT_WAIT_TIMEOUT, |n| *n >= MAX_CONCURRENT_RENDERS)
        .unwrap_or_else(|p| p.into_inner());
    if *active >= MAX_CONCURRENT_RENDERS {
        return None;
    }
    *active += 1;
    Some(RenderSlotGuard)
}

fn run_bounded_render<F>(f: F) -> Option<Vec<u8>>
where
    F: FnOnce() -> Option<Vec<u8>> + Send + 'static,
{
    let _ = font_resolver();
    let slot = acquire_render_slot()?;
    let (tx, rx) = mpsc::sync_channel(1);
    let spawned = thread::Builder::new()
        .name("bb-diagram".to_owned())
        .spawn(move || {
            let _slot = slot;
            let result = catch_unwind(AssertUnwindSafe(f)).ok().flatten();
            let _ = tx.send(result);
        });
    if spawned.is_err() {
        return None;
    }
    let png = rx.recv_timeout(RENDER_TIMEOUT).ok().flatten()?;
    if png.len() > MAX_PNG_BYTES || !png.starts_with(PNG_MAGIC) {
        return None;
    }
    Some(png)
}

fn rasterize_svg(svg: &str, pad: f32, bg: [u8; 3]) -> Option<Vec<u8>> {
    let opt = usvg::Options {
        font_family: "Hiragino Sans GB".to_owned(),
        ..usvg::Options::default()
    };
    let resolvers = usvg::Resolvers {
        font: font_resolver(),
        ..usvg::Resolvers::default()
    };
    let tree = usvg::Tree::from_str(svg, &opt, &resolvers).ok()?;
    let sz = tree.size();
    let logical_w = sz.width() + pad * 2.0;
    let logical_h = sz.height() + pad * 2.0;
    if !logical_w.is_finite() || !logical_h.is_finite() || logical_w <= 0.0 || logical_h <= 0.0 {
        return None;
    }
    let scale = 2.0_f32.min(MAX_PNG_DIM / logical_w.max(logical_h));
    let w = (logical_w * scale).ceil().clamp(1.0, MAX_PNG_DIM) as u32;
    let h = (logical_h * scale).ceil().clamp(1.0, MAX_PNG_DIM) as u32;
    if (w as u64).saturating_mul(h as u64) > MAX_PNG_PIXELS {
        return None;
    }
    let mut pixmap = tiny_skia::Pixmap::new(w, h)?;
    pixmap.fill(tiny_skia::Color::from_rgba8(bg[0], bg[1], bg[2], 255));
    let transform = tiny_skia::Transform::from_scale(scale, scale).pre_translate(pad, pad);
    resvg::render(&tree, transform, &mut pixmap.as_mut());
    pixmap.encode_png().ok()
}

/// Render Mermaid source into a dark-theme high-DPI PNG offline.
/// Returns `None` on empty/oversized input, parse error, timeout, or saturation.
pub fn render_mermaid_to_png(src: &str) -> Option<Vec<u8>> {
    if src.trim().is_empty() || src.len() > MAX_MERMAID_BYTES {
        return None;
    }
    if src.lines().count() > MAX_MERMAID_LINES {
        return None;
    }
    let owned = src.to_owned();
    run_bounded_render(move || {
        let mut theme = mermaid_svg::Theme::by_name("dark")?;
        theme.font_family = CJK_SANS_FAMILIES.into();
        theme.bg = DARK_BG_HEX.into();
        let svg = mermaid_svg::render_with(&owned, &theme).ok()?;
        rasterize_svg(&svg, 16.0, DARK_BG_RGB)
    })
}

fn char_display_width(c: char) -> usize {
    let u = c as u32;
    if c == '\t' {
        4
    } else if matches!(
        u,
        0x1100..=0x115F
            | 0x2E80..=0xA4CF
            | 0xAC00..=0xD7A3
            | 0xF900..=0xFAFF
            | 0xFE10..=0xFE6F
            | 0xFF00..=0xFF60
            | 0xFFE0..=0xFFE6
            | 0x1F300..=0x1FAFF
            | 0x20000..=0x3FFFD
    ) {
        2
    } else {
        1
    }
}

fn display_width(s: &str) -> usize {
    s.chars().map(char_display_width).sum()
}

fn count_arrow_occurrences(line: &str) -> usize {
    const ARROWS: &[&str] = &[
        "───>",
        "──▶",
        "──►",
        "──>",
        "◀──",
        "◄──",
        "==>",
        "-->",
        "<--",
        "▼",
        "▲",
    ];
    let mut count = 0usize;
    let mut idx = 0usize;
    while idx < line.len() {
        let rest = &line[idx..];
        if let Some(pat) = ARROWS.iter().find(|p| rest.starts_with(**p)) {
            count += 1;
            idx += pat.len();
            continue;
        }
        let Some(ch) = rest.chars().next() else {
            break;
        };
        idx += ch.len_utf8();
    }
    count
}

/// Detect whether a fenced block is a 2D ASCII/Unicode box or flow diagram
/// eligible for vector-grid PNG rendering (excluding diffs, code, and 1D trees).
pub fn is_2d_box_diagram(lines: &[&str]) -> bool {
    if lines.len() < MIN_BOX_LINES || lines.len() > MAX_BOX_LINES {
        return false;
    }
    let mut total_bytes = 0usize;
    let mut non_empty = 0usize;
    let mut max_cols = 0usize;

    let mut unicode_corner_total = 0usize;
    let mut non_tree_corner_count = 0usize;
    let mut unicode_box_line_rows = 0usize;
    let mut ascii_border_rows = 0usize;
    let mut has_ascii_pipe = false;
    let mut arrow_total = 0usize;
    let mut has_vertical_conn = false;

    for &line in lines {
        total_bytes = total_bytes.saturating_add(line.len().saturating_add(1));
        if total_bytes > MAX_BOX_BYTES {
            return false;
        }
        if line.starts_with("--- a/") || line.starts_with("+++ b/") || line.starts_with("@@ ") {
            return false;
        }
        if !line.trim().is_empty() {
            non_empty += 1;
        }
        let cols = display_width(line);
        if cols > MAX_BOX_COLS {
            return false;
        }
        max_cols = max_cols.max(cols);

        let mut row_has_box_line = false;
        for c in line.chars() {
            match c {
                '┌' | '┐' | '┘' | '╔' | '╗' | '╚' | '╝' | '╭' | '╮' | '╰' | '╯' | '┬' | '┴'
                | '┼' => {
                    unicode_corner_total += 1;
                    non_tree_corner_count += 1;
                }
                '└' => {
                    unicode_corner_total += 1;
                }
                '─' | '━' | '═' => {
                    row_has_box_line = true;
                }
                '│' | '┃' | '║' => {
                    row_has_box_line = true;
                    has_vertical_conn = true;
                }
                '|' => {
                    has_ascii_pipe = true;
                    has_vertical_conn = true;
                }
                '▼' | '▲' => {
                    has_vertical_conn = true;
                }
                _ => {}
            }
        }
        if row_has_box_line {
            unicode_box_line_rows += 1;
        }
        if line.contains("+---")
            || line.contains("---+")
            || line.contains("+===")
            || line.contains("===+")
        {
            ascii_border_rows += 1;
        }
        arrow_total += count_arrow_occurrences(line);
    }

    if non_empty < MIN_BOX_LINES || max_cols < MIN_BOX_COLS {
        return false;
    }

    let unicode_box =
        unicode_corner_total >= 2 && non_tree_corner_count >= 1 && unicode_box_line_rows >= 2;
    let ascii_box = ascii_border_rows >= 2 && has_ascii_pipe;
    let flow_graph = non_empty >= 3 && arrow_total >= 2 && has_vertical_conn;

    unicode_box || ascii_box || flow_graph
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cell {
    Space,
    Char(char),
    WideTrail,
}

fn build_grid(lines: &[String]) -> (Vec<Vec<Cell>>, usize) {
    let max_cols = lines
        .iter()
        .map(|l| display_width(l))
        .max()
        .unwrap_or(1)
        .max(1);
    let mut grid = Vec::with_capacity(lines.len());
    for line in lines {
        let mut row = Vec::with_capacity(max_cols);
        for c in line.chars() {
            if c == '\t' {
                for _ in 0..4 {
                    row.push(Cell::Space);
                }
            } else if c == ' ' {
                row.push(Cell::Space);
            } else if char_display_width(c) == 2 {
                row.push(Cell::Char(c));
                row.push(Cell::WideTrail);
            } else {
                row.push(Cell::Char(c));
            }
        }
        row.resize(max_cols, Cell::Space);
        grid.push(row);
    }
    (grid, max_cols)
}

fn cell_char(grid: &[Vec<Cell>], r: isize, c: isize) -> Option<char> {
    if r < 0 || c < 0 {
        return None;
    }
    let row = grid.get(r as usize)?;
    match row.get(c as usize)? {
        Cell::Space => Some(' '),
        Cell::Char(ch) => Some(*ch),
        Cell::WideTrail => None,
    }
}

fn is_ascii_h_conn(ch: Option<char>) -> bool {
    matches!(ch, Some('-' | '=' | '+' | '─' | '━' | '═'))
}

fn is_ascii_v_conn(ch: Option<char>) -> bool {
    matches!(ch, Some('|' | '+' | '│' | '┃' | '║'))
}

fn is_space_or_edge(ch: Option<char>) -> bool {
    matches!(ch, None | Some(' '))
}

fn is_horiz_run_endpoint(ch: Option<char>) -> bool {
    matches!(
        ch,
        Some('+' | '>' | '<' | '─' | '━' | '▶' | '►' | '◀' | '◄')
    )
}

fn has_vertical_neighbor_for_pipe(grid: &[Vec<Cell>], r: usize, c: usize) -> bool {
    let ri = r as isize;
    let ci = c as isize;
    let v_glyph = |ch: Option<char>| {
        matches!(
            ch,
            Some('|' | '+' | 'v' | 'V' | '^' | '▼' | '▲' | '│' | '┃')
        )
    };
    if v_glyph(cell_char(grid, ri - 1, ci)) || v_glyph(cell_char(grid, ri + 1, ci)) {
        return true;
    }
    // Check whether this `|` sits between two `+` corners in the same column.
    let mut plus_above = false;
    for rr in (0..r).rev() {
        match cell_char(grid, rr as isize, ci) {
            Some('+') => {
                plus_above = true;
                break;
            }
            Some('|' | '│' | '┃' | ' ') => continue,
            _ => break,
        }
    }
    if !plus_above {
        return false;
    }
    for (rr, _) in grid.iter().enumerate().skip(r + 1) {
        match cell_char(grid, rr as isize, ci) {
            Some('+') => return true,
            Some('|' | '│' | '┃' | ' ') => continue,
            _ => break,
        }
    }
    false
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(c),
        }
    }
    out
}

fn build_box_svg(lines: &[String]) -> String {
    use std::fmt::Write as _;

    let cell_w: f32 = 8.8;
    let cell_h: f32 = 22.0;
    let font_size: f32 = 14.5;
    let pad_x: f32 = 22.0;
    let pad_y: f32 = 18.0;

    let (grid, max_cols) = build_grid(lines);
    let width = pad_x * 2.0 + (max_cols as f32) * cell_w;
    let height = pad_y * 2.0 + (grid.len() as f32) * cell_h;

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{width:.1}" height="{height:.1}" viewBox="0 0 {width:.1} {height:.1}">"##
    );
    let _ = writeln!(
        svg,
        r##"<rect x="0" y="0" width="{width:.1}" height="{height:.1}" rx="10" fill="{DARK_BG_HEX}" stroke="#3b3e45" stroke-width="1.5"/>"##
    );
    svg.push_str(
        "<g stroke=\"#7aa2f7\" stroke-width=\"1.8\" stroke-linecap=\"square\" fill=\"none\">\n",
    );

    let mut text_elems = String::new();

    for (r, row) in grid.iter().enumerate() {
        let top = pad_y + (r as f32) * cell_h;
        let bot = top + cell_h;
        let cy = top + cell_h * 0.5;
        let baseline = top + cell_h * 0.72;
        let ri = r as isize;

        // Precompute ASCII horizontal runs (`-` / `=`) eligible for vector rendering.
        let mut h_vector = vec![false; max_cols];
        let mut c_scan = 0usize;
        while c_scan < max_cols {
            if let Cell::Char(ch @ ('-' | '=')) = row[c_scan] {
                let start = c_scan;
                while c_scan < max_cols && row[c_scan] == Cell::Char(ch) {
                    c_scan += 1;
                }
                let run_len = c_scan - start;
                if run_len >= 2 {
                    let left = cell_char(&grid, ri, start as isize - 1);
                    let right = cell_char(&grid, ri, c_scan as isize);
                    if is_horiz_run_endpoint(left) || is_horiz_run_endpoint(right) {
                        for flag in &mut h_vector[start..c_scan] {
                            *flag = true;
                        }
                    }
                }
            } else {
                c_scan += 1;
            }
        }

        let mut c = 0usize;
        while c < max_cols {
            let x0 = pad_x + (c as f32) * cell_w;
            let cx = x0 + cell_w * 0.5;
            let x1 = x0 + cell_w;
            let ci = c as isize;

            let ch = match row[c] {
                Cell::Space | Cell::WideTrail => {
                    c += 1;
                    continue;
                }
                Cell::Char(ch) => ch,
            };

            let drawn = draw_vector_cell(
                &mut svg,
                &grid,
                r,
                c,
                ch,
                h_vector[c],
                x0,
                cx,
                x1,
                top,
                cy,
                bot,
            );
            if drawn {
                c += if char_display_width(ch) == 2 { 2 } else { 1 };
                continue;
            }

            if char_display_width(ch) == 2 {
                let s = xml_escape(&ch.to_string());
                let tx = x0 + (cell_w * 2.0 - font_size).max(0.0) * 0.5;
                let _ = write!(
                    text_elems,
                    r##"<text x="{tx:.1}" y="{baseline:.1}" font-family="{CJK_MONO_FAMILIES}" font-size="{font_size:.1}" fill="#e6e8ec">{s}</text>"##
                );
                c += 2;
                continue;
            }

            // Group contiguous narrow non-vector, non-space cells into one `<text>`.
            let start_c = c;
            let mut run = String::new();
            while c < max_cols {
                let Cell::Char(nch) = row[c] else {
                    break;
                };
                if char_display_width(nch) == 2 {
                    break;
                }
                let mut probe = String::new();
                if draw_vector_cell(
                    &mut probe,
                    &grid,
                    r,
                    c,
                    nch,
                    h_vector[c],
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                    0.0,
                ) {
                    break;
                }
                run.push(nch);
                c += 1;
            }
            if run.is_empty() {
                c = start_c + 1;
                continue;
            }
            let rx = pad_x + (start_c as f32) * cell_w;
            let esc = xml_escape(&run);
            let _ = write!(
                text_elems,
                r##"<text x="{rx:.1}" y="{baseline:.1}" font-family="{CJK_MONO_FAMILIES}" font-size="{font_size:.1}" fill="#e6e8ec">{esc}</text>"##
            );
            let _ = ri;
            let _ = ci;
        }
    }

    svg.push_str("</g>\n");
    svg.push_str(&text_elems);
    svg.push_str("\n</svg>");
    svg
}

#[allow(clippy::too_many_arguments)]
fn draw_vector_cell(
    out: &mut String,
    grid: &[Vec<Cell>],
    r: usize,
    c: usize,
    ch: char,
    in_h_run: bool,
    x0: f32,
    cx: f32,
    x1: f32,
    top: f32,
    cy: f32,
    bot: f32,
) -> bool {
    use std::fmt::Write as _;

    let ri = r as isize;
    let ci = c as isize;

    match ch {
        '─' | '━' => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/>"#
            );
            true
        }
        '═' => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{:.1}" x2="{x1:.1}" y2="{:.1}"/><line x1="{x0:.1}" y1="{:.1}" x2="{x1:.1}" y2="{:.1}"/>"#,
                cy - 2.0,
                cy - 2.0,
                cy + 2.0,
                cy + 2.0
            );
            true
        }
        '│' | '┃' => {
            let _ = write!(
                out,
                r#"<line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{bot:.1}"/>"#
            );
            true
        }
        '║' => {
            let _ = write!(
                out,
                r#"<line x1="{:.1}" y1="{top:.1}" x2="{:.1}" y2="{bot:.1}"/><line x1="{:.1}" y1="{top:.1}" x2="{:.1}" y2="{bot:.1}"/>"#,
                cx - 2.0,
                cx - 2.0,
                cx + 2.0,
                cx + 2.0
            );
            true
        }
        '┌' | '┏' | '╭' => {
            let _ = write!(
                out,
                r#"<path d="M {x1:.1} {cy:.1} L {cx:.1} {cy:.1} L {cx:.1} {bot:.1}"/>"#
            );
            true
        }
        '┐' | '┓' | '╮' => {
            let _ = write!(
                out,
                r#"<path d="M {x0:.1} {cy:.1} L {cx:.1} {cy:.1} L {cx:.1} {bot:.1}"/>"#
            );
            true
        }
        '└' | '┗' | '╰' => {
            let _ = write!(
                out,
                r#"<path d="M {cx:.1} {top:.1} L {cx:.1} {cy:.1} L {x1:.1} {cy:.1}"/>"#
            );
            true
        }
        '┘' | '┛' | '╯' => {
            let _ = write!(
                out,
                r#"<path d="M {cx:.1} {top:.1} L {cx:.1} {cy:.1} L {x0:.1} {cy:.1}"/>"#
            );
            true
        }
        '├' | '┣' => {
            let _ = write!(
                out,
                r#"<line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{bot:.1}"/><line x1="{cx:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/>"#
            );
            true
        }
        '┤' | '┫' => {
            let _ = write!(
                out,
                r#"<line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{bot:.1}"/><line x1="{x0:.1}" y1="{cy:.1}" x2="{cx:.1}" y2="{cy:.1}"/>"#
            );
            true
        }
        '┬' | '┳' => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/><line x1="{cx:.1}" y1="{cy:.1}" x2="{cx:.1}" y2="{bot:.1}"/>"#
            );
            true
        }
        '┴' | '┻' => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/><line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{cy:.1}"/>"#
            );
            true
        }
        '┼' | '╋' => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/><line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{bot:.1}"/>"#
            );
            true
        }
        '▶' | '►' => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                x0 + 1.0,
                cy - 4.5,
                x1 - 0.5,
                cy,
                x0 + 1.0,
                cy + 4.5
            );
            true
        }
        '◀' | '◄' => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                x1 - 1.0,
                cy - 4.5,
                x0 + 0.5,
                cy,
                x1 - 1.0,
                cy + 4.5
            );
            true
        }
        '▼' | '▾' => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                cx - 4.5,
                cy - 3.5,
                cx + 4.5,
                cy - 3.5,
                cx,
                cy + 4.5
            );
            true
        }
        '▲' | '▴' => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                cx - 4.5,
                cy + 3.5,
                cx + 4.5,
                cy + 3.5,
                cx,
                cy - 4.5
            );
            true
        }
        '+' => {
            let hl = is_ascii_h_conn(cell_char(grid, ri, ci - 1));
            let hr = is_ascii_h_conn(cell_char(grid, ri, ci + 1));
            let vu = is_ascii_v_conn(cell_char(grid, ri - 1, ci));
            let vd = is_ascii_v_conn(cell_char(grid, ri + 1, ci));
            if (hl || hr) && (vu || vd) {
                if hl {
                    let _ = write!(
                        out,
                        r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{cx:.1}" y2="{cy:.1}"/>"#
                    );
                }
                if hr {
                    let _ = write!(
                        out,
                        r#"<line x1="{cx:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/>"#
                    );
                }
                if vu {
                    let _ = write!(
                        out,
                        r#"<line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{cy:.1}"/>"#
                    );
                }
                if vd {
                    let _ = write!(
                        out,
                        r#"<line x1="{cx:.1}" y1="{cy:.1}" x2="{cx:.1}" y2="{bot:.1}"/>"#
                    );
                }
                true
            } else {
                false
            }
        }
        '-' if in_h_run => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{cy:.1}" x2="{x1:.1}" y2="{cy:.1}"/>"#
            );
            true
        }
        '=' if in_h_run => {
            let _ = write!(
                out,
                r#"<line x1="{x0:.1}" y1="{:.1}" x2="{x1:.1}" y2="{:.1}"/><line x1="{x0:.1}" y1="{:.1}" x2="{x1:.1}" y2="{:.1}"/>"#,
                cy - 2.0,
                cy - 2.0,
                cy + 2.0,
                cy + 2.0
            );
            true
        }
        '|' if has_vertical_neighbor_for_pipe(grid, r, c) => {
            let _ = write!(
                out,
                r#"<line x1="{cx:.1}" y1="{top:.1}" x2="{cx:.1}" y2="{bot:.1}"/>"#
            );
            true
        }
        '>' if matches!(cell_char(grid, ri, ci - 1), Some('-' | '=' | '─' | '━')) => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                x0 + 1.0,
                cy - 4.5,
                x1 - 0.5,
                cy,
                x0 + 1.0,
                cy + 4.5
            );
            true
        }
        '<' if matches!(cell_char(grid, ri, ci + 1), Some('-' | '=' | '─' | '━')) => {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                x1 - 1.0,
                cy - 4.5,
                x0 + 0.5,
                cy,
                x1 - 1.0,
                cy + 4.5
            );
            true
        }
        'v' | 'V'
            if matches!(cell_char(grid, ri - 1, ci), Some('|' | '│' | '┃'))
                && is_space_or_edge(cell_char(grid, ri, ci - 1))
                && is_space_or_edge(cell_char(grid, ri, ci + 1)) =>
        {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                cx - 4.5,
                cy - 3.5,
                cx + 4.5,
                cy - 3.5,
                cx,
                cy + 4.5
            );
            true
        }
        '^' if matches!(cell_char(grid, ri + 1, ci), Some('|' | '│' | '┃'))
            && is_space_or_edge(cell_char(grid, ri, ci - 1))
            && is_space_or_edge(cell_char(grid, ri, ci + 1)) =>
        {
            let _ = write!(
                out,
                r##"<polygon points="{:.1},{:.1} {:.1},{:.1} {:.1},{:.1}" fill="#9ece6a" stroke="none"/>"##,
                cx - 4.5,
                cy + 3.5,
                cx + 4.5,
                cy + 3.5,
                cx,
                cy - 4.5
            );
            true
        }
        _ => false,
    }
}

/// Render a validated 2D ASCII/Unicode box or flow diagram into a crisp
/// dark-theme PNG card via vector-grid SVG + `resvg`.
pub fn render_2d_box_to_png(lines: &[&str]) -> Option<Vec<u8>> {
    if !is_2d_box_diagram(lines) {
        return None;
    }
    let owned: Vec<String> = lines.iter().map(|s| (*s).to_owned()).collect();
    run_bounded_render(move || {
        let svg = build_box_svg(&owned);
        rasterize_svg(&svg, 0.0, DARK_BG_RGB)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_valid_png(bytes: &[u8]) {
        assert!(bytes.starts_with(PNG_MAGIC), "expected PNG header");
        assert!(bytes.len() > 200, "PNG unexpectedly tiny: {}", bytes.len());
        assert!(
            bytes.len() <= MAX_PNG_BYTES,
            "PNG exceeded cap: {}",
            bytes.len()
        );
    }

    #[test]
    fn renders_mermaid_cjk_flowchart() {
        let src = "\
flowchart TD
    A[Discord 移动端入口] --> B{类型判断}
    B -->|目录树| C[原生嵌套列表]
    B -->|架构图| D[离线渲染 PNG]";
        let png = render_mermaid_to_png(src).expect("flowchart should render");
        assert_valid_png(&png);
    }

    #[test]
    fn renders_mermaid_cjk_sequence_diagram() {
        let src = "\
sequenceDiagram
    participant U as User (iPhone)
    participant B as BatonBird Daemon
    U->>B: 发送消息
    B-->>U: 返回高清图片";
        let png = render_mermaid_to_png(src).expect("sequence should render");
        assert_valid_png(&png);
    }

    #[test]
    fn rejects_malformed_and_oversized_mermaid() {
        assert!(render_mermaid_to_png("   \n  ").is_none());
        assert!(render_mermaid_to_png("not a valid mermaid diagram\nfoo bar").is_none());

        let too_large = format!("flowchart TD\n{}", "A --> B\n".repeat(3000));
        assert!(too_large.len() > MAX_MERMAID_BYTES);
        assert!(render_mermaid_to_png(&too_large).is_none());

        let too_many_lines = format!(
            "flowchart TD\n{}",
            "A --> B\n".repeat(MAX_MERMAID_LINES + 5)
        );
        assert!(render_mermaid_to_png(&too_many_lines).is_none());
    }

    #[test]
    fn renders_unicode_2d_box_diagram_with_cjk() {
        let lines = [
            "┌──────────────┐      ┌──────────────────┐",
            "│ Discord 入口 │ ───▶ │ BatonBird 渲染器 │",
            "└──────────────┘      └────────┬─────────┘",
            "                               ▼",
            "                      ┌──────────────────┐",
            "                      │   高清暗色 PNG   │",
            "                      └──────────────────┘",
        ];
        assert!(is_2d_box_diagram(&lines));
        let png = render_2d_box_to_png(&lines).expect("unicode box should render");
        assert_valid_png(&png);
    }

    #[test]
    fn renders_ascii_box_diagram() {
        let lines = [
            "+-------------+       +---------------+",
            "| Client App  | ----> | Local Daemon  |",
            "+-------------+       +-------+-------+",
            "                              |",
            "                              v",
            "                      +---------------+",
            "                      | PNG Output    |",
            "                      +---------------+",
        ];
        assert!(is_2d_box_diagram(&lines));
        let png = render_2d_box_to_png(&lines).expect("ascii box should render");
        assert_valid_png(&png);
    }

    #[test]
    fn rejects_code_diff_trees_and_single_line_arrows() {
        let rust_code = [
            "fn main() {",
            "    let x = 1 + 2;",
            "    println!(\"{x}\");",
            "}",
        ];
        assert!(!is_2d_box_diagram(&rust_code));

        let diff = [
            "--- a/src/lib.rs",
            "+++ b/src/lib.rs",
            "@@ -1,3 +1,3 @@",
            "+--- heading",
            "| kept line",
            "+--- end",
        ];
        assert!(!is_2d_box_diagram(&diff));

        let tree_1d = ["project/", "├── src/", "│   └── main.rs", "└── Cargo.toml"];
        assert!(!is_2d_box_diagram(&tree_1d));

        let one_line = ["Client --> Server"];
        assert!(!is_2d_box_diagram(&one_line));
    }

    #[test]
    fn concurrent_renders_above_slot_cap_queue_cleanly_without_dropping() {
        let src = "flowchart TD\n    A[Start] --> B[End]";
        let handles: Vec<_> = (0..8)
            .map(|_| thread::spawn(move || render_mermaid_to_png(src)))
            .collect();
        for h in handles {
            let png = h
                .join()
                .expect("worker thread panicked")
                .expect("queued render should succeed");
            assert_valid_png(&png);
        }
    }
}
