//! Pure deterministic Discord presentation adapter placed strictly before
//! `split_reply_owned`. Never alters semantics or inline/short code blocks;
//! extracts overly long fenced code blocks into native Discord text
//! attachments so receipt verification stays exact.
use std::path::Path;

pub const LONG_CODE_MAX_LINES: usize = 25;
pub const LONG_CODE_MAX_CHARS: usize = 800;
pub const MAX_CODE_ATTACHMENTS: usize = 5;
pub const MAX_DIAGRAM_ATTACHMENTS: usize = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeAttachment {
    pub filename: String,
    pub content_type: &'static str,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenderedMessage {
    pub text: String,
    pub attachments: Vec<CodeAttachment>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenderEngine {
    Agy,
    /// Reserved slot for future Codex-specific formatting rules.
    Codex,
    /// Reserved slot for future Grok-specific formatting rules.
    Grok,
}

#[derive(Clone, Copy, Debug)]
pub struct RenderContext<'a> {
    pub engine: RenderEngine,
    pub workspace_root: Option<&'a Path>,
    pub home_dir: Option<&'a Path>,
}

/// Transform model output deterministically for mobile-friendly Discord display.
/// Skips fenced code blocks (` ``` ` / `~~~`) and inline code spans verbatim.
pub fn render_for_discord(text: &str, ctx: &RenderContext<'_>) -> String {
    let engine_rendered = match ctx.engine {
        RenderEngine::Agy => {
            rewrite_agy_file_links_outside_fences(text, ctx.workspace_root, ctx.home_dir)
        }
        RenderEngine::Codex | RenderEngine::Grok => text.to_owned(),
    };
    let with_tables = convert_tables_outside_fences(&engine_rendered);
    let with_trees = convert_tree_fences(&with_tables);
    normalize_markdown_outside_fences(&with_trees)
}

/// Transform model output for Discord display AND extract overly long fenced
/// code blocks (`> 25` lines or `> 800` chars, up to `MAX_CODE_ATTACHMENTS`)
/// into native text attachments.
pub fn render_for_discord_rich(text: &str, ctx: &RenderContext<'_>) -> RenderedMessage {
    let rendered = render_for_discord(text, ctx);
    extract_diagrams_and_code_blocks(&rendered, crate::i18n::Locale::ZhCn, true)
}

fn find_balanced_paren_end(s: &str) -> Option<usize> {
    let mut depth: usize = 0;
    for (i, b) in s.bytes().enumerate() {
        match b {
            b'\n' | b'\r' => return None,
            b'(' => depth += 1,
            b')' => {
                if depth == 0 {
                    return Some(i);
                }
                depth -= 1;
            }
            _ => {}
        }
    }
    None
}

fn fence_lang(open_line: &str, count: usize) -> String {
    let trimmed = open_line.trim_start_matches(' ');
    let info = trimmed[count..].trim();
    info.split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn is_mermaid_lang(lang: &str) -> bool {
    matches!(lang, "mermaid" | "mmd")
}

fn is_box_diagram_candidate_lang(lang: &str) -> bool {
    matches!(
        lang,
        "" | "text" | "txt" | "plaintext" | "plain" | "ascii" | "diagram" | "box" | "art"
    )
}

fn code_lang_meta(open_line: &str, count: usize) -> (&'static str, &'static str) {
    let lang = fence_lang(open_line, count);
    match lang.as_str() {
        "json" | "jsonc" | "json5" => ("json", "application/json; charset=utf-8"),
        "rs" | "rust" => ("rs", "text/plain; charset=utf-8"),
        "py" | "python" => ("py", "text/plain; charset=utf-8"),
        "ts" | "typescript" | "tsx" => ("ts", "text/plain; charset=utf-8"),
        "sh" | "bash" | "zsh" | "shell" => ("sh", "text/plain; charset=utf-8"),
        "diff" | "patch" => ("diff", "text/plain; charset=utf-8"),
        "md" | "markdown" => ("md", "text/markdown; charset=utf-8"),
        _ => ("txt", "text/plain; charset=utf-8"),
    }
}

fn extract_diagrams_and_code_blocks(
    text: &str,
    locale: crate::i18n::Locale,
    render_diagrams: bool,
) -> RenderedMessage {
    let trailing_nl = text.ends_with('\n');
    let lines: Vec<&str> = if trailing_nl {
        text[..text.len() - 1].split('\n').collect()
    } else {
        text.split('\n').collect()
    };
    let mut out_lines: Vec<String> = Vec::with_capacity(lines.len());
    let mut attachments: Vec<CodeAttachment> = Vec::new();
    let mut diagram_count = 0usize;
    let mut snippet_count = 0usize;
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if let Some((ch, count)) = fence_marker(line) {
            let mut close_idx = None;
            for (j, cand) in lines.iter().enumerate().skip(i + 1) {
                if is_closing_fence(cand, ch, count) {
                    close_idx = Some(j);
                    break;
                }
            }
            if let Some(end) = close_idx {
                let code_lines = &lines[i + 1..end];
                let line_count = code_lines.len();
                let body = code_lines.join("\n");
                let char_count = body.chars().count();

                if render_diagrams
                    && diagram_count < MAX_DIAGRAM_ATTACHMENTS
                    && attachments.len() < MAX_CODE_ATTACHMENTS
                {
                    let lang = fence_lang(line, count);
                    let png = if is_mermaid_lang(&lang) {
                        crate::diagram_render::render_mermaid_to_png(&body)
                    } else if is_box_diagram_candidate_lang(&lang)
                        && crate::diagram_render::is_2d_box_diagram(code_lines)
                    {
                        crate::diagram_render::render_2d_box_to_png(code_lines)
                    } else {
                        None
                    };
                    if let Some(bytes) = png {
                        diagram_count += 1;
                        attachments.push(CodeAttachment {
                            filename: format!("diagram-{diagram_count}.png"),
                            content_type: "image/png",
                            bytes,
                        });
                        out_lines
                            .push(crate::i18n::diagram_attached_caption(locale, diagram_count));
                        i = end + 1;
                        continue;
                    }
                }

                if (line_count > LONG_CODE_MAX_LINES || char_count > LONG_CODE_MAX_CHARS)
                    && attachments.len() < MAX_CODE_ATTACHMENTS
                {
                    let (ext, content_type) = code_lang_meta(line, count);
                    snippet_count += 1;
                    let filename = format!("snippet-{snippet_count}.{ext}");
                    let mut bytes = body.into_bytes();
                    if !bytes.is_empty() && !bytes.ends_with(b"\n") {
                        bytes.push(b'\n');
                    }
                    attachments.push(CodeAttachment {
                        filename: filename.clone(),
                        content_type,
                        bytes,
                    });
                    out_lines.push(match locale {
                        crate::i18n::Locale::En => format!(
                            "📎 See attachment `{filename}` ({line_count} lines — click to expand/copy)"
                        ),
                        crate::i18n::Locale::ZhCn => {
                            format!("📎 详见附件 `{filename}`（{line_count} 行，点击展开/复制）")
                        }
                    });
                } else {
                    for orig in &lines[i..=end] {
                        out_lines.push((*orig).to_owned());
                    }
                }
                i = end + 1;
                continue;
            }
            // Unclosed fence at EOF: preserve verbatim.
            for orig in &lines[i..] {
                out_lines.push((*orig).to_owned());
            }
            break;
        }
        out_lines.push(line.to_owned());
        i += 1;
    }

    let mut joined = out_lines.join("\n");
    if trailing_nl && !joined.ends_with('\n') {
        joined.push('\n');
    }
    RenderedMessage {
        text: joined,
        attachments,
    }
}

fn is_horizontal_rule(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }
    let mut marker: Option<u8> = None;
    let mut count = 0usize;
    for b in trimmed.bytes() {
        if b == b' ' || b == b'\t' {
            continue;
        }
        if !matches!(b, b'-' | b'*' | b'_') {
            return false;
        }
        match marker {
            None => marker = Some(b),
            Some(m) if m == b => {}
            Some(_) => return false,
        }
        count += 1;
    }
    count >= 3
}

fn convert_deep_heading(line: &str) -> Option<String> {
    let trimmed = line.trim_start_matches(' ');
    let leading = line.len() - trimmed.len();
    if leading > 3 {
        return None;
    }
    let hashes = trimmed.bytes().take_while(|b| *b == b'#').count();
    if !(4..=6).contains(&hashes) {
        return None;
    }
    let after = trimmed[hashes..].strip_prefix([' ', '\t'])?;
    let mut body = after.trim();
    // Strip optional ATX closing sequence (e.g. `#### Title ####`).
    let without_trailing_hashes = body.trim_end_matches('#');
    if without_trailing_hashes.len() < body.len()
        && (without_trailing_hashes.is_empty() || without_trailing_hashes.ends_with([' ', '\t']))
    {
        body = without_trailing_hashes.trim_end();
    }
    if body.is_empty() {
        return None;
    }
    if body.starts_with("**") && body.ends_with("**") && body.len() > 4 {
        Some(body.to_owned())
    } else {
        Some(format!("**{body}**"))
    }
}

fn normalize_markdown_outside_fences(text: &str) -> String {
    let trailing_nl = text.ends_with('\n');
    let mut fence: Option<(char, usize)> = None;
    let mut out_lines = Vec::new();
    for line in text.split('\n') {
        if let Some((ch, min_len)) = fence {
            out_lines.push(line.to_owned());
            if is_closing_fence(line, ch, min_len) {
                fence = None;
            }
            continue;
        }
        if let Some(open) = fence_marker(line) {
            fence = Some(open);
            out_lines.push(line.to_owned());
            continue;
        }
        if is_horizontal_rule(line) {
            out_lines.push(String::new());
        } else if let Some(bold) = convert_deep_heading(line) {
            out_lines.push(bold);
        } else {
            out_lines.push(line.to_owned());
        }
    }
    let mut joined = out_lines.join("\n");
    if trailing_nl && !joined.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

fn count_web_links_inline(line: &str) -> usize {
    let bytes = line.as_bytes();
    let mut count = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            let mut ticks = 0;
            while i + ticks < bytes.len() && bytes[i + ticks] == b'`' {
                ticks += 1;
            }
            let close_pat = &line[i..i + ticks];
            if let Some(rel_end) = line[i + ticks..].find(close_pat) {
                i = i + ticks + rel_end + ticks;
                continue;
            }
            i += ticks;
            continue;
        }
        let rest = &line[i..];
        let scheme_len = if rest.starts_with("https://") {
            Some(8)
        } else if rest.starts_with("http://") {
            Some(7)
        } else {
            None
        };
        if let Some(slen) = scheme_len {
            let prev_ok = line[..i].chars().next_back().is_none_or(|prev| {
                !prev.is_ascii_alphanumeric() && !matches!(prev, '_' | '-' | '.')
            });
            let next_ok = line[i + slen..]
                .chars()
                .next()
                .is_some_and(|c| !c.is_whitespace() && !matches!(c, ')' | '>' | ']' | '"' | '\''));
            if prev_ok && next_ok {
                count += 1;
            }
            i += slen;
            continue;
        }
        let Some(ch) = rest.chars().next() else {
            break;
        };
        i += ch.len_utf8();
    }
    count
}

/// Count `http://` / `https://` web links outside fenced code blocks and inline code.
pub fn count_web_links_outside_code(text: &str) -> usize {
    let mut fence: Option<(char, usize)> = None;
    let mut total = 0usize;
    for line in text.split('\n') {
        if let Some((ch, min_len)) = fence {
            if is_closing_fence(line, ch, min_len) {
                fence = None;
            }
            continue;
        }
        if let Some(open) = fence_marker(line) {
            fence = Some(open);
            continue;
        }
        total += count_web_links_inline(line);
    }
    total
}

/// Whether Discord `SUPPRESS_EMBEDS` (`flags |= 4`) should be applied to keep
/// messages with `>= 2` web links compact without large preview cards.
pub fn suppress_embeds_for_text(text: &str) -> bool {
    count_web_links_outside_code(text) >= 2
}

pub const OVERFLOW_TOTAL_CHARS: usize = 12_000;
pub const OVERFLOW_SINGLE_FENCE_CHARS: usize = 1500;
pub const OVERFLOW_SUMMARY_CHARS: usize = 1_500;
pub const OVERFLOW_MAX_SUMMARY_TOTAL_CHARS: usize = 1_950;
pub const OVERFLOW_TOC_MAX_ITEMS: usize = 8;
pub const OVERFLOW_TOC_ITEM_MAX_CHARS: usize = 40;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OverflowPackage {
    pub summary_text: String,
    pub attachment: CodeAttachment,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryPlan {
    pub overflow: Option<OverflowPackage>,
    pub inline: RenderedMessage,
}

fn trim_url_trailing(raw: &str) -> &str {
    let mut s = raw;
    while let Some(last) = s.chars().next_back() {
        let is_punct = matches!(
            last,
            '.' | ','
                | ';'
                | ':'
                | '!'
                | '?'
                | '\''
                | '"'
                | ']'
                | '}'
                | '>'
                | '，'
                | '。'
                | '；'
                | '：'
                | '！'
                | '？'
                | '）'
                | '】'
                | '》'
                | '」'
                | '』'
                | '、'
        );
        if is_punct {
            s = &s[..s.len() - last.len_utf8()];
            continue;
        }
        if last == ')' {
            let opens = s.bytes().filter(|&b| b == b'(').count();
            let closes = s.bytes().filter(|&b| b == b')').count();
            if closes > opens {
                s = &s[..s.len() - 1];
                continue;
            }
        }
        break;
    }
    s
}

fn extract_domain(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let host_port = rest.split(['/', '?', '#']).next()?;
    let host = if host_port.starts_with('[') {
        host_port
    } else {
        host_port.split(':').next()?
    };
    let lower = host.trim().to_ascii_lowercase();
    let clean = lower.strip_prefix("www.").unwrap_or(&lower);
    if clean.is_empty() || !clean.contains('.') {
        return None;
    }
    Some(clean.to_owned())
}

fn scan_url_end(after: &str) -> usize {
    let mut paren_depth = 0usize;
    for (idx, ch) in after.char_indices() {
        if ch.is_whitespace()
            || ch.is_control()
            || matches!(
                ch,
                '<' | '>'
                    | '"'
                    | '\''
                    | '`'
                    | '['
                    | ']'
                    | '{'
                    | '}'
                    | '|'
                    | '，'
                    | '。'
                    | '；'
                    | '：'
                    | '！'
                    | '？'
                    | '（'
                    | '）'
                    | '【'
                    | '】'
                    | '《'
                    | '》'
                    | '「'
                    | '」'
                    | '『'
                    | '』'
                    | '、'
                    | '“'
                    | '”'
                    | '‘'
                    | '’'
            )
        {
            return idx;
        }
        if ch == '(' {
            paren_depth += 1;
        } else if ch == ')' {
            if paren_depth == 0 {
                return idx;
            }
            paren_depth -= 1;
        }
    }
    after.len()
}

fn extract_links_inline(
    line: &str,
    out: &mut Vec<(String, String)>,
    seen: &mut std::collections::BTreeSet<String>,
) {
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            let mut ticks = 0;
            while i + ticks < bytes.len() && bytes[i + ticks] == b'`' {
                ticks += 1;
            }
            let close_pat = &line[i..i + ticks];
            if let Some(rel_end) = line[i + ticks..].find(close_pat) {
                i = i + ticks + rel_end + ticks;
                continue;
            }
            i += ticks;
            continue;
        }
        let rest = &line[i..];
        let scheme_len = if rest.starts_with("https://") {
            Some(8)
        } else if rest.starts_with("http://") {
            Some(7)
        } else {
            None
        };
        if let Some(slen) = scheme_len {
            let prev_ok = line[..i].chars().next_back().is_none_or(|prev| {
                !prev.is_ascii_alphanumeric() && !matches!(prev, '_' | '-' | '.')
            });
            if prev_ok {
                let after = &rest[slen..];
                let end_rel = scan_url_end(after);
                let raw_url = trim_url_trailing(&rest[..slen + end_rel]);
                if let Some(domain) = extract_domain(raw_url)
                    && seen.insert(raw_url.to_owned())
                {
                    out.push((domain, raw_url.to_owned()));
                }
                i += slen + end_rel;
                continue;
            }
            i += slen;
            continue;
        }
        let Some(ch) = rest.chars().next() else {
            break;
        };
        i += ch.len_utf8();
    }
}

/// Extract unique `(domain, url)` pairs from outside fenced and inline code blocks.
pub fn extract_unique_web_links_outside_code(text: &str) -> Vec<(String, String)> {
    let mut fence: Option<(char, usize)> = None;
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for line in text.split('\n') {
        if let Some((ch, min_len)) = fence {
            if is_closing_fence(line, ch, min_len) {
                fence = None;
            }
            continue;
        }
        if let Some(open) = fence_marker(line) {
            fence = Some(open);
            continue;
        }
        extract_links_inline(line, &mut out, &mut seen);
    }
    out
}

/// Append a compact deduplicated reference-sources subtext bar when `text`
/// contains at least 3 unique web URLs outside code blocks. Never alters a
/// single character of the original body text.
pub fn append_compact_sources_bar(text: &str, locale: crate::i18n::Locale) -> String {
    if text
        .trim_end()
        .lines()
        .last()
        .is_some_and(|l| l.trim_start().starts_with("-# 🔗 "))
    {
        return text.to_owned();
    }
    let links = extract_unique_web_links_outside_code(text);
    if links.len() < 3 {
        return text.to_owned();
    }
    let mut seen_domains = std::collections::BTreeSet::new();
    let mut unique_domains: Vec<(String, String)> = Vec::new();
    for (domain, url) in &links {
        if seen_domains.insert(domain.clone()) {
            unique_domains.push((domain.clone(), url.clone()));
        }
    }
    let shown: Vec<String> = unique_domains
        .iter()
        .take(5)
        .map(|(d, u)| format!("[{d}](<{u}>)"))
        .collect();
    let mut bar = format!(
        "{}{}",
        crate::i18n::sources_bar_prefix(locale, links.len()),
        shown.join(" · ")
    );
    if unique_domains.len() > 5 {
        bar.push_str(&format!(" · +{}", unique_domains.len() - 5));
    }
    format!("{text}\n\n{bar}")
}

fn slugify_filename(text: &str) -> String {
    let first_line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with("-# ") && !l.starts_with("```"))
        .unwrap_or("reply");
    let mut slug = String::new();
    let mut last_dash = true;
    for ch in first_line.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash && !slug.is_empty() {
            slug.push('-');
            last_dash = true;
        }
        if slug.len() >= 32 {
            break;
        }
    }
    let trimmed = slug.trim_matches('-');
    if trimmed.is_empty() {
        "reply".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn longest_fence_info(text: &str) -> (usize, String) {
    let lines: Vec<&str> = text.split('\n').collect();
    let mut max_chars = 0usize;
    let mut best_lang = String::new();
    let mut i = 0usize;
    while i < lines.len() {
        if let Some((ch, count)) = fence_marker(lines[i]) {
            let mut end = None;
            for (j, cand) in lines.iter().enumerate().skip(i + 1) {
                if is_closing_fence(cand, ch, count) {
                    end = Some(j);
                    break;
                }
            }
            let close_idx = end.unwrap_or(lines.len());
            let body = lines[i + 1..close_idx].join("\n");
            let len = body.chars().count();
            if len > max_chars {
                max_chars = len;
                let info = lines[i].trim_start_matches(' ')[count..].trim();
                best_lang = info
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();
            }
            i = if end.is_some() {
                close_idx + 1
            } else {
                lines.len()
            };
            continue;
        }
        i += 1;
    }
    (max_chars, best_lang)
}

fn build_safe_summary_excerpt(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    let mut byte_end = 0usize;
    let mut last_para = None;
    let mut last_line = None;
    let mut prev = None;
    for (count, (idx, ch)) in trimmed.char_indices().enumerate() {
        if count >= max_chars {
            break;
        }
        if ch == '\n' {
            last_line = Some(idx);
            if prev == Some('\n') {
                last_para = Some(idx);
            }
        }
        byte_end = idx + ch.len_utf8();
        prev = Some(ch);
    }
    let cut = last_para
        .filter(|&p| p >= byte_end / 3)
        .or_else(|| last_line.filter(|&l| l >= byte_end / 2))
        .unwrap_or(byte_end);
    let mut excerpt = trimmed[..cut].trim_end().to_owned();
    // Ensure any unclosed fenced code block is properly closed in the excerpt.
    let mut open_fence: Option<(char, usize)> = None;
    for line in excerpt.split('\n') {
        if let Some((ch, min_len)) = open_fence {
            if is_closing_fence(line, ch, min_len) {
                open_fence = None;
            }
        } else if let Some(open) = fence_marker(line) {
            open_fence = Some(open);
        }
    }
    if let Some((ch, len)) = open_fence {
        excerpt.push('\n');
        for _ in 0..len {
            excerpt.push(ch);
        }
    }
    excerpt
}

fn extract_markdown_toc(text: &str, max_items: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut open_fence: Option<(char, usize)> = None;
    for raw in text.lines() {
        if let Some((ch, min_len)) = open_fence {
            if is_closing_fence(raw, ch, min_len) {
                open_fence = None;
            }
            continue;
        }
        if let Some(open) = fence_marker(raw) {
            open_fence = Some(open);
            continue;
        }
        let trimmed = raw.trim_start();
        let rest = trimmed
            .strip_prefix("### ")
            .or_else(|| trimmed.strip_prefix("## "))
            .or_else(|| trimmed.strip_prefix("# "));
        let Some(heading_raw) = rest else {
            continue;
        };
        let cleaned: String = heading_raw
            .replace("**", "")
            .replace('`', "")
            .trim()
            .trim_end_matches('#')
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .collect();
        if cleaned.is_empty() {
            continue;
        }
        let clipped: String = cleaned.chars().take(OVERFLOW_TOC_ITEM_MAX_CHARS).collect();
        if seen.insert(clipped.clone()) {
            out.push(clipped);
            if out.len() >= max_items {
                break;
            }
        }
    }
    out
}

/// Pack replies exceeding `OVERFLOW_TOTAL_CHARS` (`12,000` chars) into a native
/// `.md` / `.diff` / `.txt` attachment plus a paragraph-safe excerpt, optional
/// 0-token section TOC, and visible attachment notice.
/// Long single code fences inside an otherwise normal-sized reply are left to
/// `extract_long_code_blocks` so surrounding prose remains inline.
pub fn build_overflow_package(
    full_text: &str,
    locale: crate::i18n::Locale,
) -> Option<OverflowPackage> {
    build_overflow_package_with_limit(full_text, locale, OVERFLOW_TOTAL_CHARS)
}

/// Configurable variant of `build_overflow_package`.
pub fn build_overflow_package_with_limit(
    full_text: &str,
    locale: crate::i18n::Locale,
    max_inline_chars: usize,
) -> Option<OverflowPackage> {
    let total_chars = full_text.chars().count();
    let (max_fence_chars, dominant_lang) = longest_fence_info(full_text);
    if total_chars <= max_inline_chars {
        return None;
    }
    let (ext, content_type) = if max_fence_chars > OVERFLOW_SINGLE_FENCE_CHARS
        && max_fence_chars.saturating_mul(2) >= total_chars
    {
        match dominant_lang.as_str() {
            "diff" | "patch" => ("diff", "text/plain; charset=utf-8"),
            "log" | "txt" | "text" => ("txt", "text/plain; charset=utf-8"),
            _ => ("md", "text/markdown; charset=utf-8"),
        }
    } else {
        ("md", "text/markdown; charset=utf-8")
    };
    let filename = format!("{}.{ext}", slugify_filename(full_text));
    let mut bytes = full_text.as_bytes().to_vec();
    if !bytes.is_empty() && !bytes.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    let notice = crate::i18n::overflow_attached_notice(locale, total_chars);
    let toc = extract_markdown_toc(full_text, OVERFLOW_TOC_MAX_ITEMS);
    let toc_line = (toc.len() >= 2).then(|| crate::i18n::overflow_toc_line(locale, &toc));
    let trailer = match toc_line {
        Some(ref t) => format!("{t}\n{notice}"),
        None => notice,
    };
    let trailer_chars = trailer.chars().count() + 2; // "\n\n"
    let excerpt_budget = OVERFLOW_SUMMARY_CHARS
        .min(OVERFLOW_MAX_SUMMARY_TOTAL_CHARS.saturating_sub(trailer_chars))
        .max(200);
    let excerpt = build_safe_summary_excerpt(full_text, excerpt_budget);
    let summary_text = format!("{excerpt}\n\n{trailer}");
    Some(OverflowPackage {
        summary_text,
        attachment: CodeAttachment {
            filename,
            content_type,
            bytes,
        },
    })
}

/// Full deterministic V2.2 delivery pipeline:
/// 1. Standard Discord presentation adaptation
/// 2. Compact bottom reference-sources bar (`>= 3` unique non-code URLs)
/// 3. Optional overflow `.md` / `.diff` / `.txt` attachment package
/// 4. Pre-built inline fallback (`extract_long_code_blocks`) for fail-safe delivery
pub fn render_for_discord_delivery(
    text: &str,
    ctx: &RenderContext<'_>,
    locale: crate::i18n::Locale,
) -> DeliveryPlan {
    render_for_discord_delivery_with_options(text, ctx, locale, OVERFLOW_TOTAL_CHARS, true)
}

/// Configurable variant of `render_for_discord_delivery`.
pub fn render_for_discord_delivery_with_limit(
    text: &str,
    ctx: &RenderContext<'_>,
    locale: crate::i18n::Locale,
    max_inline_chars: usize,
) -> DeliveryPlan {
    render_for_discord_delivery_with_options(text, ctx, locale, max_inline_chars, true)
}

/// Fully configurable variant of `render_for_discord_delivery` allowing callers
/// to control both overflow threshold and offline diagram PNG rendering.
pub fn render_for_discord_delivery_with_options(
    text: &str,
    ctx: &RenderContext<'_>,
    locale: crate::i18n::Locale,
    max_inline_chars: usize,
    render_diagrams: bool,
) -> DeliveryPlan {
    let base = render_for_discord(text, ctx);
    let with_sources = append_compact_sources_bar(&base, locale);
    let overflow = build_overflow_package_with_limit(&with_sources, locale, max_inline_chars);
    let inline = extract_diagrams_and_code_blocks(&with_sources, locale, render_diagrams);
    DeliveryPlan { overflow, inline }
}

fn fence_marker(line: &str) -> Option<(char, usize)> {
    let trimmed = line.trim_start_matches(' ');
    let leading_spaces = line.len() - trimmed.len();
    if leading_spaces > 3 {
        return None;
    }
    let ch = trimmed.chars().next()?;
    if ch != '`' && ch != '~' {
        return None;
    }
    let count = trimmed.chars().take_while(|c| *c == ch).count();
    (count >= 3).then_some((ch, count))
}

fn is_closing_fence(line: &str, ch: char, min_len: usize) -> bool {
    let trimmed = line.trim_start_matches(' ');
    let leading_spaces = line.len() - trimmed.len();
    if leading_spaces > 3 {
        return false;
    }
    let count = trimmed.chars().take_while(|c| *c == ch).count();
    count >= min_len && trimmed[count..].trim().is_empty()
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| raw.to_owned())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn format_line_anchor(anchor: &str) -> String {
    let a = anchor.trim_start_matches('#');
    if let Some(rest) = a.strip_prefix('L') {
        if let Some((start, end)) = rest.split_once("-L")
            && !start.is_empty()
            && !end.is_empty()
            && start.bytes().all(|b| b.is_ascii_digit())
            && end.bytes().all(|b| b.is_ascii_digit())
        {
            return format!(":{start}-{end}");
        }
        if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
            return format!(":{rest}");
        }
    }
    if !a.is_empty() {
        format!("#{a}")
    } else {
        String::new()
    }
}

fn format_file_link(
    label: &str,
    url: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> Option<String> {
    let strip_base = |decoded_path: &str, base: &Path| -> Option<String> {
        let base_norm = base.to_str()?.trim_end_matches('/');
        if base_norm.is_empty() {
            return None;
        }
        decoded_path
            .strip_prefix(base_norm)
            .and_then(|s| s.strip_prefix('/'))
            .filter(|rel| !rel.is_empty())
            .map(str::to_owned)
    };
    let (decoded_path, display_path, anchor) = if let Some(after) = url.strip_prefix("file://./") {
        let (raw_path, anchor) = match after.split_once('#') {
            Some((p, a)) => (p, Some(a)),
            None => (after, None),
        };
        let rel = percent_decode(raw_path);
        if rel.is_empty() {
            return None;
        }
        (rel.clone(), rel, anchor)
    } else if let Some(after) = url
        .strip_prefix("file://~/")
        .or_else(|| url.strip_prefix("file:///~/"))
    {
        let (raw_path, anchor) = match after.split_once('#') {
            Some((p, a)) => (p, Some(a)),
            None => (after, None),
        };
        let rel = percent_decode(raw_path);
        if rel.is_empty() {
            return None;
        }
        let home_display = format!("~/{rel}");
        let display_path = if let (Some(ws), Some(home)) = (workspace_root, home_dir)
            && let (Some(ws_s), Some(home_s)) = (ws.to_str(), home.to_str())
            && let Some(ws_rel) = ws_s
                .trim_end_matches('/')
                .strip_prefix(home_s.trim_end_matches('/'))
                .and_then(|s| s.strip_prefix('/'))
                .filter(|s| !s.is_empty())
            && let Some(inner) = rel.strip_prefix(ws_rel).and_then(|s| s.strip_prefix('/'))
            && !inner.is_empty()
        {
            inner.to_owned()
        } else {
            home_display.clone()
        };
        (home_display, display_path, anchor)
    } else {
        let after_scheme = url.strip_prefix("file:///")?;
        let (raw_path, anchor) = match after_scheme.split_once('#') {
            Some((p, a)) => (p, Some(a)),
            None => (after_scheme, None),
        };
        let decoded_path = format!("/{}", percent_decode(raw_path));
        let display_path =
            if let Some(rel) = workspace_root.and_then(|b| strip_base(&decoded_path, b)) {
                rel
            } else if let Some(rel) = home_dir.and_then(|b| strip_base(&decoded_path, b)) {
                format!("~/{rel}")
            } else {
                decoded_path.clone()
            };
        (decoded_path, display_path, anchor)
    };
    let suffix = anchor.map(format_line_anchor).unwrap_or_default();
    let full = format!("{display_path}{suffix}");
    let basename = display_path.rsplit('/').next().unwrap_or(&display_path);
    let label_trimmed = label.trim();
    let redundant = label_trimmed.is_empty()
        || label_trimmed == basename
        || label_trimmed == display_path
        || label_trimmed == decoded_path
        || label_trimmed == full
        || label_trimmed == format!("{basename}{suffix}");
    if redundant {
        Some(format!("`{full}`"))
    } else {
        Some(format!("{label_trimmed}（`{full}`）"))
    }
}

fn format_agy_internal_link(
    label: &str,
    url: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> Option<String> {
    if let Some(rewritten) = format_file_link(label, url, workspace_root, home_dir) {
        return Some(rewritten);
    }
    let target = url
        .strip_prefix("conversation://")
        .or_else(|| url.strip_prefix("sidecar://"))?;
    if target.is_empty() || target.chars().any(char::is_whitespace) {
        return None;
    }
    let label_trimmed = label.trim();
    if !label_trimmed.is_empty() {
        Some(label_trimmed.to_owned())
    } else {
        let short: String = target.chars().take(8).collect();
        Some(format!("`{short}`"))
    }
}

fn rewrite_agy_inline(
    line: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> String {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < bytes.len() {
        // Preserve inline code spans verbatim.
        if bytes[i] == b'`' {
            let mut ticks = 0;
            while i + ticks < bytes.len() && bytes[i + ticks] == b'`' {
                ticks += 1;
            }
            let close_pat = &line[i..i + ticks];
            if let Some(rel_end) = line[i + ticks..].find(close_pat) {
                let end = i + ticks + rel_end + ticks;
                out.push_str(&line[i..end]);
                i = end;
                continue;
            }
            out.push_str(close_pat);
            i += ticks;
            continue;
        }
        if bytes[i] == b'['
            && let Some(label_end_rel) = line[i + 1..].find("](")
        {
            let label_start = i + 1;
            let label_end = label_start + label_end_rel;
            let label = &line[label_start..label_end];
            if !label.contains('\n') && !label.contains('[') && !label.contains(']') {
                let url_start = label_end + 2;
                if let Some(url_end_rel) = find_balanced_paren_end(&line[url_start..]) {
                    let url_end = url_start + url_end_rel;
                    let url = &line[url_start..url_end];
                    if let Some(rewritten) =
                        format_agy_internal_link(label, url, workspace_root, home_dir)
                    {
                        out.push_str(&rewritten);
                        i = url_end + 1;
                        continue;
                    }
                }
            }
        }
        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn rewrite_agy_file_links_outside_fences(
    text: &str,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> String {
    let trailing_nl = text.ends_with('\n');
    let mut fence: Option<(char, usize)> = None;
    let mut out_lines = Vec::new();
    for line in text.split('\n') {
        if let Some((ch, min_len)) = fence {
            out_lines.push(line.to_owned());
            if is_closing_fence(line, ch, min_len) {
                fence = None;
            }
            continue;
        }
        if let Some(open) = fence_marker(line) {
            fence = Some(open);
            out_lines.push(line.to_owned());
            continue;
        }
        out_lines.push(rewrite_agy_inline(line, workspace_root, home_dir));
    }
    let mut joined = out_lines.join("\n");
    if trailing_nl && !joined.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

fn split_table_cells(line: &str) -> Vec<String> {
    let trimmed = line.trim();
    let inner = trimmed.strip_prefix('|').unwrap_or(trimmed);
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    let mut cells = Vec::new();
    let mut cur = String::new();
    let mut chars = inner.chars().peekable();
    let mut in_ticks = false;
    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek() == Some(&'|') {
            cur.push('|');
            let _ = chars.next();
            continue;
        }
        if ch == '`' {
            in_ticks = !in_ticks;
            cur.push(ch);
            continue;
        }
        if ch == '|' && !in_ticks {
            cells.push(cur.trim().to_owned());
            cur.clear();
            continue;
        }
        cur.push(ch);
    }
    cells.push(cur.trim().to_owned());
    cells
}

fn is_separator_row(line: &str, expected_cols: usize) -> bool {
    if !line.contains('|') {
        return false;
    }
    let cells = split_table_cells(line);
    if cells.len() != expected_cols || cells.is_empty() {
        return false;
    }
    cells.iter().all(|cell| {
        let s = cell.trim();
        let s = s.strip_prefix(':').unwrap_or(s);
        let s = s.strip_suffix(':').unwrap_or(s);
        s.len() >= 3 && s.bytes().all(|b| b == b'-')
    })
}

fn format_table_first_cell(cell: &str) -> String {
    let trimmed = cell.trim();
    if trimmed.is_empty() || trimmed.contains("**") {
        trimmed.to_owned()
    } else {
        format!("**{trimmed}**")
    }
}

fn convert_tables_outside_fences(text: &str) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut fence: Option<(char, usize)> = None;
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        if let Some((ch, min_len)) = fence {
            out.push(line.to_owned());
            if is_closing_fence(line, ch, min_len) {
                fence = None;
            }
            i += 1;
            continue;
        }
        if let Some(open) = fence_marker(line) {
            fence = Some(open);
            out.push(line.to_owned());
            i += 1;
            continue;
        }
        if line.contains('|') && i + 2 < lines.len() {
            let headers = split_table_cells(line);
            if headers.len() >= 2 && is_separator_row(lines[i + 1], headers.len()) {
                let mut rows = Vec::new();
                let mut j = i + 2;
                while j < lines.len() && lines[j].contains('|') && !lines[j].trim().is_empty() {
                    if fence_marker(lines[j]).is_some() {
                        break;
                    }
                    rows.push(split_table_cells(lines[j]));
                    j += 1;
                }
                if !rows.is_empty() {
                    for row in rows {
                        let first =
                            format_table_first_cell(row.first().map(String::as_str).unwrap_or(""));
                        if headers.len() == 2 {
                            let second = row.get(1).map(String::as_str).unwrap_or("");
                            out.push(format!("- {first}：{second}"));
                        } else {
                            out.push(format!("- {first}"));
                            for (col_idx, header) in headers.iter().enumerate().skip(1) {
                                let val = row.get(col_idx).map(String::as_str).unwrap_or("");
                                if !val.is_empty() {
                                    out.push(format!("  - {header}：{val}"));
                                }
                            }
                        }
                    }
                    i = j;
                    continue;
                }
            }
        }
        out.push(line.to_owned());
        i += 1;
    }
    out.join("\n")
}

#[derive(Clone, Debug)]
struct TreeNode {
    label: String,
    comment: Option<String>,
    children: Vec<usize>,
}

fn is_tree_candidate_lang(open_line: &str, count: usize) -> bool {
    let trimmed = open_line.trim_start_matches(' ');
    let info = trimmed[count..].trim();
    if info.is_empty() {
        return true;
    }
    let lang = info
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    matches!(
        lang.as_str(),
        "text" | "txt" | "plaintext" | "plain" | "tree" | "ascii"
    )
}

fn has_2d_diagram_syntax(lines: &[&str]) -> bool {
    const BOX_CHARS: &[char] = &[
        '┌', '┐', '┘', '┬', '┴', '┼', '╔', '╗', '╚', '╝', '═', '║', '╭', '╮', '╯', '╰', '▶', '◀',
        '▲', '▼',
    ];
    const ASCII_PATTERNS: &[&str] = &["+---", "---+", "+===", "-->", "<--", "==>", "──>", "<──"];
    lines.iter().any(|line| {
        line.chars().any(|c| BOX_CHARS.contains(&c))
            || ASCII_PATTERNS.iter().any(|pat| line.contains(pat))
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

fn is_guide_spacer_line(line: &str) -> bool {
    line.chars()
        .all(|c| matches!(c, ' ' | '\t' | '│' | '|' | '┃'))
}

fn parse_continuation_comment(line: &str) -> Option<&str> {
    let rest = line.trim_start_matches([' ', '\t', '│', '|', '┃']);
    let body = rest
        .strip_prefix("# ")
        .or_else(|| rest.strip_prefix("// "))
        .map(str::trim)?;
    (!body.is_empty()).then_some(body)
}

fn parse_tree_branch_line(line: &str) -> Option<(usize, &str)> {
    const CONNECTORS: &[&str] = &[
        "├──",
        "└──",
        "├─",
        "└─",
        "┣━━",
        "┗━━",
        "┣━",
        "┗━",
        "|--",
        "+--",
        "`--",
    ];
    let mut byte_idx = 0usize;
    let mut col = 0usize;
    while byte_idx < line.len() {
        let rest = &line[byte_idx..];
        for conn in CONNECTORS {
            if let Some(after) = rest.strip_prefix(conn) {
                let body = after.trim();
                return (!body.is_empty()).then_some((col, body));
            }
        }
        let ch = rest.chars().next()?;
        if matches!(ch, ' ' | '\t' | '│' | '|' | '┃') {
            col = col.saturating_add(char_display_width(ch));
            byte_idx += ch.len_utf8();
        } else {
            return None;
        }
    }
    None
}

fn looks_like_dir_path(label: &str) -> bool {
    let inner = label
        .strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .unwrap_or(label);
    inner.len() > 1 && inner.ends_with('/') && !inner.chars().any(char::is_whitespace)
}

fn looks_like_file_or_token(label: &str) -> bool {
    let trimmed = label.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return false;
    }
    if !(trimmed.is_ascii() || trimmed.starts_with('.')) {
        return false;
    }
    trimmed.contains(['.', '/', '_', '-'])
        || matches!(
            trimmed,
            "Makefile"
                | "Dockerfile"
                | "LICENSE"
                | "README"
                | "Cargo"
                | "Gemfile"
                | "Procfile"
                | "Vagrantfile"
                | "CMakeLists"
        )
}

fn split_tree_node_and_comment(raw: &str) -> (String, Option<String>) {
    let s = raw.trim();
    let mut best: Option<(usize, usize)> = None;

    let mut consider = |pos: usize, marker_len: usize| {
        if best.is_none_or(|(b, _)| pos < b) {
            best = Some((pos, marker_len));
        }
    };

    // Prefer aligned `# ` / `// ` / dash delimiters (>= 2 spaces or tab before marker).
    for (idx, _) in s.char_indices() {
        let rest = &s[idx..];
        let prev = &s[..idx];
        let aligned_gap = prev.ends_with("  ") || prev.ends_with('\t');
        if let Some(after) = rest.strip_prefix("# ")
            && !after.trim().is_empty()
        {
            let before = prev.trim_end();
            if aligned_gap
                || (!before.is_empty()
                    && prev.ends_with(' ')
                    && (looks_like_dir_path(before) || looks_like_file_or_token(before)))
            {
                consider(idx, 2);
            }
        } else if aligned_gap
            && let Some(after) = rest.strip_prefix("// ")
            && !after.trim().is_empty()
        {
            let before = prev.trim_end();
            if !before.ends_with(':') {
                consider(idx, 3);
            }
        } else if aligned_gap {
            for sep in ["— ", "– ", "- "] {
                if let Some(after) = rest.strip_prefix(sep)
                    && !after.trim().is_empty()
                {
                    consider(idx, sep.len());
                    break;
                }
            }
        }
    }

    if let Some((pos, marker_len)) = best {
        let label = s[..pos].trim_end().to_owned();
        let comment = s[pos + marker_len..].trim();
        if !label.is_empty() && !comment.is_empty() {
            return (label, Some(comment.to_owned()));
        }
    }
    (s.to_owned(), None)
}

fn compact_single_child_dirs(nodes: &mut [TreeNode], idx: usize) {
    loop {
        if !looks_like_dir_path(&nodes[idx].label)
            || nodes[idx].comment.is_some()
            || nodes[idx].children.len() != 1
        {
            break;
        }
        let child_idx = nodes[idx].children[0];
        if !looks_like_dir_path(&nodes[child_idx].label) {
            break;
        }
        let parent_clean = nodes[idx]
            .label
            .strip_prefix('`')
            .and_then(|s| s.strip_suffix('`'))
            .unwrap_or(&nodes[idx].label)
            .to_owned();
        let child_clean = nodes[child_idx]
            .label
            .strip_prefix('`')
            .and_then(|s| s.strip_suffix('`'))
            .unwrap_or(&nodes[child_idx].label)
            .to_owned();
        let child_comment = nodes[child_idx].comment.take();
        let grand_children = std::mem::take(&mut nodes[child_idx].children);
        nodes[idx].label = format!("{parent_clean}{child_clean}");
        nodes[idx].comment = child_comment;
        nodes[idx].children = grand_children;
    }
    let children = nodes[idx].children.clone();
    for c in children {
        compact_single_child_dirs(nodes, c);
    }
}

fn starts_with_visual_symbol(s: &str) -> bool {
    let Some(c) = s.chars().next() else {
        return false;
    };
    let u = c as u32;
    !c.is_ascii()
        && u >= 0x2190
        && !matches!(
            u,
            0x3000..=0x303F | 0x4E00..=0x9FFF | 0xF900..=0xFAFF | 0xFF00..=0xFFEF | 0x20000..=0x3FFFD
        )
}

fn format_tree_node_line(node: &TreeNode) -> String {
    let raw = node.label.trim();
    let unwrapped = raw
        .strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .filter(|s| !s.contains('`'));
    let has_children = !node.children.is_empty();
    let formatted_label = if starts_with_visual_symbol(raw) {
        if has_children || looks_like_dir_path(raw) {
            format!("**{raw}**")
        } else {
            raw.to_owned()
        }
    } else if looks_like_dir_path(raw) {
        let inner = unwrapped.unwrap_or(raw);
        format!("📂 **`{inner}`**")
    } else if let Some(inner) = unwrapped {
        if has_children {
            format!("**`{inner}`**")
        } else {
            format!("`{inner}`")
        }
    } else if looks_like_file_or_token(raw) {
        if has_children {
            format!("**`{raw}`**")
        } else {
            format!("`{raw}`")
        }
    } else if has_children {
        format!("**{raw}**")
    } else {
        raw.to_owned()
    };
    match node.comment.as_deref() {
        Some(c) if !c.trim().is_empty() => format!("{formatted_label} — {}", c.trim()),
        _ => formatted_label,
    }
}

fn render_tree_node(nodes: &[TreeNode], idx: usize, depth: usize, out: &mut Vec<String>) {
    let line = format_tree_node_line(&nodes[idx]);
    if depth <= 3 {
        let indent = "  ".repeat(depth);
        out.push(format!("{indent}- {line}"));
    } else {
        out.push(format!("      - ↳ {line}"));
    }
    for &child in &nodes[idx].children {
        render_tree_node(nodes, child, depth + 1, out);
    }
}

fn try_convert_tree_block(lines: &[&str]) -> Option<String> {
    if lines.is_empty() || has_2d_diagram_syntax(lines) {
        return None;
    }
    let mut nodes: Vec<TreeNode> = Vec::new();
    let mut roots: Vec<usize> = Vec::new();
    let mut stack: Vec<(isize, usize)> = Vec::new();
    let mut last_node: Option<usize> = None;
    let mut branch_count = 0usize;
    let mut max_width = 0usize;
    let mut has_comment = false;

    for &line in lines {
        if line.trim().is_empty() {
            continue;
        }
        max_width = max_width.max(display_width(line));
        if is_guide_spacer_line(line) {
            continue;
        }
        if let Some(cont) = parse_continuation_comment(line) {
            let target = last_node?;
            has_comment = true;
            match nodes[target].comment {
                Some(ref mut existing) => {
                    existing.push(' ');
                    existing.push_str(cont);
                }
                None => nodes[target].comment = Some(cont.to_owned()),
            }
            continue;
        }
        if let Some((col, body)) = parse_tree_branch_line(line) {
            branch_count += 1;
            let (label, comment) = split_tree_node_and_comment(body);
            if comment.is_some() {
                has_comment = true;
            }
            let col_i = col as isize;
            while stack.last().is_some_and(|&(c, _)| c >= col_i) {
                stack.pop();
            }
            let id = nodes.len();
            nodes.push(TreeNode {
                label,
                comment,
                children: Vec::new(),
            });
            if let Some(&(_, parent_id)) = stack.last() {
                nodes[parent_id].children.push(id);
            } else {
                roots.push(id);
            }
            stack.push((col_i, id));
            last_node = Some(id);
            continue;
        }
        // Potential top-level root line (leading indent == 0).
        if line.starts_with([' ', '\t']) {
            return None;
        }
        let (label, comment) = split_tree_node_and_comment(line);
        if label.is_empty() || label.ends_with(';') || label.contains(" = ") {
            return None;
        }
        if comment.is_some() {
            has_comment = true;
        }
        let id = nodes.len();
        nodes.push(TreeNode {
            label,
            comment,
            children: Vec::new(),
        });
        roots.push(id);
        stack.clear();
        stack.push((-1, id));
        last_node = Some(id);
    }

    if branch_count < 2 || roots.is_empty() {
        return None;
    }
    if roots.len() > 1 && roots[1..].iter().any(|&r| nodes[r].children.is_empty()) {
        return None;
    }
    if max_width <= 36 && !has_comment {
        return None;
    }

    for &r in &roots {
        compact_single_child_dirs(&mut nodes, r);
    }

    let mut out = Vec::with_capacity(nodes.len());
    if roots.len() == 1 {
        let root_id = roots[0];
        out.push(format_tree_node_line(&nodes[root_id]));
        for &child in &nodes[root_id].children {
            render_tree_node(&nodes, child, 0, &mut out);
        }
    } else {
        for &r in &roots {
            render_tree_node(&nodes, r, 0, &mut out);
        }
    }
    Some(out.join("\n"))
}

fn convert_tree_fences(text: &str) -> String {
    let trailing_nl = text.ends_with('\n');
    let lines: Vec<&str> = if trailing_nl {
        text[..text.len() - 1].split('\n').collect()
    } else {
        text.split('\n').collect()
    };
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        if let Some((ch, count)) = fence_marker(line) {
            let mut close_idx = None;
            for (j, cand) in lines.iter().enumerate().skip(i + 1) {
                if is_closing_fence(cand, ch, count) {
                    close_idx = Some(j);
                    break;
                }
            }
            if let Some(end) = close_idx {
                if is_tree_candidate_lang(line, count)
                    && let Some(rendered) = try_convert_tree_block(&lines[i + 1..end])
                {
                    out.push(rendered);
                } else {
                    for orig in &lines[i..=end] {
                        out.push((*orig).to_owned());
                    }
                }
                i = end + 1;
                continue;
            }
            for orig in &lines[i..] {
                out.push((*orig).to_owned());
            }
            break;
        }
        out.push(line.to_owned());
        i += 1;
    }
    let mut joined = out.join("\n");
    if trailing_nl && !joined.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agy_file_links_convert_cleanly_while_preserving_web_links_and_code() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: Some(Path::new("/ws/batonbird")),
            home_dir: Some(Path::new("/Users/demo")),
        };
        let input = "\
查看 [collab.rs](file:///ws/batonbird/src/collab.rs#L10-L20) 与 [中心实现](file:///ws/batonbird/src/bin/batonbird-daemon.rs#L42)。
外部路径 [notes.md](file:///Users/demo/my%20notes/%E6%B5%8B%E8%AF%95.md)。
家目录 [audience.rs](file:///Users/demo/Repositories/batonbird/src/gateway/audience.rs#L112-L310)。
网页 [Docs](https://example.com/a) 和 `file:///ws/batonbird/src/lib.rs` 以及 `[x](file:///ws/batonbird/src/lib.rs)` 不变。
```md
[skip.rs](file:///ws/batonbird/src/skip.rs#L1-L2)
```";
        let got = render_for_discord(input, &ctx);
        assert!(got.contains(
            "查看 `src/collab.rs:10-20` 与 中心实现（`src/bin/batonbird-daemon.rs:42`）。"
        ));
        assert!(got.contains("外部路径 notes.md（`~/my notes/测试.md`）。"));
        assert!(
            got.contains("家目录 `~/Repositories/batonbird/src/gateway/audience.rs:112-310`。")
        );
        assert!(got.contains("网页 [Docs](https://example.com/a)"));
        assert!(got.contains("`[x](file:///ws/batonbird/src/lib.rs)`"));
        assert!(got.contains("[skip.rs](file:///ws/batonbird/src/skip.rs#L1-L2)"));
    }

    #[test]
    fn markdown_tables_convert_losslessly_and_skip_code_fences() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: Some(Path::new("/ws/batonbird")),
            home_dir: None,
        };
        let input = "\
| 文件 | 作用 | 状态 |
| --- | --- | :---: |
| [collab.rs](file:///ws/batonbird/src/collab.rs) | 协作底座 | 通过 |
| `src/lib.rs` | 模块导出 | 已完成 |

| 项目 | 值 |
| :--- | ---: |
| 跳数上限 | 3 |

```md
| A | B |
| --- | --- |
| 1 | 2 |
```";
        let got = render_for_discord(input, &ctx);
        assert!(got.contains("- **`src/collab.rs`**\n  - 作用：协作底座\n  - 状态：通过"));
        assert!(got.contains("- **`src/lib.rs`**\n  - 作用：模块导出\n  - 状态：已完成"));
        assert!(got.contains("- **跳数上限**：3"));
        assert!(got.contains("| A | B |\n| --- | --- |\n| 1 | 2 |"));
    }

    #[test]
    fn table_first_cell_does_not_double_wrap_bold() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = "\
| 引擎 | 说明 |
| --- | --- |
| **AGY（无头）** | 直切 |
| **A**（注） | B |

| 项 | 值 | 备注 |
| --- | --- | --- |
| **Claude 池** | 100% | 正常 |";
        let got = render_for_discord(input, &ctx);
        assert!(got.contains("- **AGY（无头）**：直切"));
        assert!(got.contains("- **A**（注）：B"));
        assert!(got.contains("- **Claude 池**\n  - 值：100%\n  - 备注：正常"));
        assert!(!got.contains("****"));
    }

    #[test]
    fn codex_and_grok_slots_leave_file_links_untouched_while_converting_tables() {
        let input = "[a.rs](file:///ws/a.rs)\n\n| K | V |\n| --- | --- |\n| x | y |";
        for engine in [RenderEngine::Codex, RenderEngine::Grok] {
            let got = render_for_discord(
                input,
                &RenderContext {
                    engine,
                    workspace_root: Some(Path::new("/ws")),
                    home_dir: None,
                },
            );
            assert!(got.contains("[a.rs](file:///ws/a.rs)"));
            assert!(got.contains("- **x**：y"));
        }
    }

    #[test]
    fn agy_file_links_handle_balanced_parentheses_and_percent_decoding() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: Some(Path::new("/ws/batonbird")),
            home_dir: Some(Path::new("/Users/demo")),
        };
        let input = "参考 [report](file:///Users/demo/Notes/Health%20(2026)/%E6%B5%8B%E8%AF%95%20(1).md#L10-L20) 与 [nested](file:///Users/demo/a(b(c))/d.rs#L3)。";
        let got = render_for_discord(input, &ctx);
        assert!(got.contains("report（`~/Notes/Health (2026)/测试 (1).md:10-20`）"));
        assert!(got.contains("nested（`~/a(b(c))/d.rs:3`）"));
    }

    #[test]
    fn horizontal_rules_and_deep_headings_normalize_outside_fences_only() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = "\
# H1
## H2
### H3
#### 四级标题
##### 五级标题 ###
###### **已加粗六级**
---
***
___
- - -
```md
#### fenced heading
---
```";
        let got = render_for_discord(input, &ctx);
        assert!(got.contains("# H1\n## H2\n### H3\n"));
        assert!(got.contains("**四级标题**\n**五级标题**\n**已加粗六级**"));
        assert!(got.contains("**已加粗六级**\n\n\n\n\n```md"));
        assert!(got.contains("```md\n#### fenced heading\n---\n```"));
    }

    #[test]
    fn long_code_blocks_extract_to_attachments_while_short_blocks_stay_inline() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let long_json_lines: Vec<String> = (0..26).map(|i| format!("  \"k{i}\": {i}")).collect();
        let long_json = format!("```json\n{{\n{}\n}}\n```", long_json_lines.join(",\n"));
        let long_single_rs = format!("```rust\nlet x = \"{}\";\n```", "a".repeat(805));
        let short_py = "```py\nprint(1)\n```";
        let cases = [
            ("rs", "rs"),
            ("py", "py"),
            ("ts", "ts"),
            ("sh", "sh"),
            ("diff", "diff"),
            ("md", "md"),
            ("unknown", "txt"),
        ];
        let mut input = format!("{long_json}\n\n{long_single_rs}\n\n{short_py}");
        for (idx, (lang, _)) in cases.iter().take(4).enumerate() {
            input.push_str(&format!(
                "\n\n```{lang}\n{}\n```",
                (0..26)
                    .map(|j| format!("line {idx}-{j}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        let rendered = render_for_discord_rich(&input, &ctx);
        // Capped at MAX_CODE_ATTACHMENTS (5).
        assert_eq!(rendered.attachments.len(), MAX_CODE_ATTACHMENTS);
        assert_eq!(rendered.attachments[0].filename, "snippet-1.json");
        assert_eq!(
            rendered.attachments[0].content_type,
            "application/json; charset=utf-8"
        );
        assert!(
            rendered
                .text
                .contains("📎 详见附件 `snippet-1.json`（28 行，点击展开/复制）")
        );
        assert_eq!(rendered.attachments[1].filename, "snippet-2.rs");
        assert!(
            rendered
                .text
                .contains("📎 详见附件 `snippet-2.rs`（1 行，点击展开/复制）")
        );
        assert_eq!(rendered.attachments[2].filename, "snippet-3.rs");
        assert_eq!(rendered.attachments[3].filename, "snippet-4.py");
        assert_eq!(rendered.attachments[4].filename, "snippet-5.ts");
        assert!(rendered.text.contains("```py\nprint(1)\n```"));
        // 6th long block remains inline due to MAX_CODE_ATTACHMENTS cap.
        assert!(rendered.text.contains("```sh\nline 3-0"));

        // Verify remaining language mappings directly.
        for (lang, ext) in cases {
            assert_eq!(code_lang_meta(&format!("```{lang}"), 3).0, ext);
        }
    }

    #[test]
    fn web_link_counter_ignores_code_blocks_and_inline_code() {
        assert_eq!(count_web_links_outside_code("no links here"), 0);
        assert!(!suppress_embeds_for_text("one https://example.com/a link"));
        assert!(suppress_embeds_for_text(
            "two [a](https://example.com/a) and http://example.org/b"
        ));
        let in_code =
            "https://example.com/a `https://ignored.example/b`\n```\nhttp://ignored.example/c\n```";
        assert_eq!(count_web_links_outside_code(in_code), 1);
        assert!(!suppress_embeds_for_text(in_code));
    }

    #[test]
    fn compact_sources_bar_dedupes_caps_at_five_and_ignores_code() {
        use crate::i18n::Locale;
        let two_links = "See https://a.example.com/1 and https://b.example.com/2.";
        assert_eq!(append_compact_sources_bar(two_links, Locale::En), two_links);

        let with_code = "https://a.example.com/1 https://b.example.com/2 `https://skip.example.com`\n```\nhttps://skip2.example.com\n```";
        assert_eq!(append_compact_sources_bar(with_code, Locale::En), with_code);

        let seven = "\
Read https://www.alpha.example/p1, https://alpha.example/p2, https://beta.example/x, \
https://gamma.example/y, https://delta.example/z, https://epsilon.example/w, \
and https://zeta.example/q.";
        let en = append_compact_sources_bar(seven, Locale::En);
        assert!(en.starts_with(seven));
        assert!(en.contains("-# 🔗 Sources (7): [alpha.example](<https://www.alpha.example/p1>)"));
        assert!(en.contains("[epsilon.example](<https://epsilon.example/w>)"));
        assert!(!en.contains("[zeta.example]"));
        assert!(en.ends_with(" · +1"));
        // Idempotent when called a second time.
        assert_eq!(append_compact_sources_bar(&en, Locale::En), en);

        let zh = append_compact_sources_bar(seven, Locale::ZhCn);
        assert!(zh.contains("-# 🔗 参考来源 (7): "));
    }

    #[test]
    fn overflow_attachment_respects_thresholds_toc_and_single_fence_rule() {
        use crate::i18n::Locale;
        // 7,240-char multi-section prose stays inline (below 12,000 default).
        let medium = "a".repeat(7_240);
        assert!(build_overflow_package(&medium, Locale::ZhCn).is_none());
        let below = "a".repeat(OVERFLOW_TOTAL_CHARS);
        assert!(build_overflow_package(&below, Locale::En).is_none());

        // Single 2,000-char diff fence inside a 2,400-char reply must NOT force whole-reply overflow;
        // prose remains inline while extract_long_code_blocks extracts snippet-1.diff.
        let mixed = format!(
            "Intro prose.\n\n```diff\n{}\n```\n\nClosing notes.",
            "+line\n".repeat(350)
        );
        assert!(build_overflow_package(&mixed, Locale::En).is_none());
        let inline = extract_diagrams_and_code_blocks(&mixed, Locale::En, true);
        assert_eq!(inline.attachments.len(), 1);
        assert_eq!(inline.attachments[0].filename, "snippet-1.diff");
        assert!(inline.text.contains("Intro prose."));
        assert!(inline.text.contains("Closing notes."));

        // > 12,000-char multi-section doc overflows with TOC, visible notice, and <= 1950-char summary.
        let above = format!(
            "# V2 Release Summary\n\n## Architecture\n{}\n\n## Rollout\n{}\n\n## Risks\n{}",
            "detail line\n".repeat(400),
            "step line\n".repeat(400),
            "risk line\n".repeat(400)
        );
        let pkg = build_overflow_package(&above, Locale::En).unwrap();
        assert_eq!(pkg.attachment.filename, "v2-release-summary.md");
        assert!(pkg.summary_text.contains("📑 **4 sections in full doc**:"));
        assert!(pkg.summary_text.contains("📎 **Full output attached ("));
        assert!(pkg.summary_text.chars().count() <= OVERFLOW_MAX_SUMMARY_TOTAL_CHARS);

        let pkg_zh = build_overflow_package(&above, Locale::ZhCn).unwrap();
        assert!(pkg_zh.summary_text.contains("📑 **全文共 4 节**："));
        assert!(pkg_zh.summary_text.contains("📎 **完整内容过长（共 "));
        assert!(pkg_zh.summary_text.chars().count() <= OVERFLOW_MAX_SUMMARY_TOTAL_CHARS);

        // Dominant > 12,000-char diff still chooses .diff and closes unclosed excerpt fence.
        let big_diff = format!("```diff\n{}\n```", "+line\n".repeat(2_200));
        let diff_pkg = build_overflow_package(&big_diff, Locale::En).unwrap();
        assert!(diff_pkg.attachment.filename.ends_with(".diff"));
        assert!(diff_pkg.summary_text.contains("```diff\n"));
        assert!(diff_pkg.summary_text.contains("\n```\n\n📎"));
    }

    #[test]
    fn long_code_attachment_notice_respects_locale_without_cjk_in_en() {
        use crate::i18n::Locale;
        let big = format!("```rust\n{}\n```", "let x = 1;\n".repeat(30));
        let en = extract_diagrams_and_code_blocks(&big, Locale::En, true);
        assert!(en.text.contains("See attachment `snippet-1.rs`"));
        assert!(
            !en.text
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        );
        let zh = extract_diagrams_and_code_blocks(&big, Locale::ZhCn, true);
        assert!(zh.text.contains("详见附件 `snippet-1.rs`"));
    }

    #[test]
    fn directory_tree_fence_converts_to_nested_bullets_with_compact_folders() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = "\
```text
demo-bridge/
# 新建的独立协作中转 Git 仓库
├── README.md          # 仓库同步规则 + 云盘共享总入口说明
└── projects/
    └── reading/       # 按项目划分：阅读项目
        ├── deliverables/  # 双方共用的工程交付物（接口契约等）
        └── agents/
            └── reader-eng/  # 角色：阅读器架构师
                ├── PROFILE.md
                # 角色设定与职责边界
                ├── GOOGLE_DRIVE.md
                └── skills/
```";
        let got = render_for_discord(input, &ctx);
        assert!(
            !got.contains("```"),
            "expected tree converted out of fence: {got}"
        );
        assert!(
            got.contains("📂 **`demo-bridge/`** — 新建的独立协作中转 Git 仓库"),
            "{got}"
        );
        assert!(
            got.contains("- `README.md` — 仓库同步规则 + 云盘共享总入口说明"),
            "{got}"
        );
        assert!(
            got.contains("- 📂 **`projects/reading/`** — 按项目划分：阅读项目"),
            "{got}"
        );
        assert!(
            got.contains("  - 📂 **`deliverables/`** — 双方共用的工程交付物（接口契约等）"),
            "{got}"
        );
        assert!(
            got.contains("  - 📂 **`agents/reader-eng/`** — 角色：阅读器架构师"),
            "{got}"
        );
        assert!(
            got.contains("    - `PROFILE.md` — 角色设定与职责边界"),
            "{got}"
        );
        assert!(got.contains("    - `GOOGLE_DRIVE.md`"), "{got}");
        assert!(got.contains("    - 📂 **`skills/`**"), "{got}");
    }

    #[test]
    fn concept_hierarchy_and_ascii_tree_variants_convert_cleanly() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = "\
```tree
组织架构
|-- 研发中心  // 核心工程部门
|   +-- 平台组
|   |   `-- 基础设施
|   `-- 客户端组
`-- 产品中心
    `-- 设计组
        `-- 视觉子组
            `-- 图标规范
                `-- 移动端规范
```";
        let got = render_for_discord(input, &ctx);
        assert!(!got.contains("```"), "{got}");
        assert!(
            !got.contains("📂"),
            "concept tree must not add folder emoji: {got}"
        );
        assert!(got.contains("**组织架构**"), "{got}");
        assert!(got.contains("- **研发中心** — 核心工程部门"), "{got}");
        assert!(got.contains("  - **平台组**"), "{got}");
        assert!(got.contains("    - 基础设施"), "{got}");
        assert!(
            got.contains("      - ↳ 移动端规范"),
            "deep nodes must cap indent with ↳: {got}"
        );
    }

    #[test]
    fn tree_converter_skips_short_trees_real_code_and_2d_box_diagrams() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let short_tree = "\
```text
app/
├── main.rs
└── lib.rs
```";
        assert_eq!(render_for_discord(short_tree, &ctx), short_tree);

        let rust_code = "\
```rust
// demo/
// ├── a.rs
// └── b.rs
let x = 1;
```";
        assert_eq!(render_for_discord(rust_code, &ctx), rust_code);

        let mermaid = "\
```mermaid
flowchart LR
    A[Start] --> B[End]
```";
        assert_eq!(render_for_discord(mermaid, &ctx), mermaid);

        let box_diagram = "\
```text
┌─────────┐     ┌─────────┐
│ Client  │ ──▶ │ Server  │
└─────────┘     └─────────┘
```";
        assert_eq!(render_for_discord(box_diagram, &ctx), box_diagram);

        let ascii_box = "\
```text
+------+     +------+
| A    | --> | B    |
+------+     +------+
```";
        assert_eq!(render_for_discord(ascii_box, &ctx), ascii_box);
    }

    #[test]
    fn long_annotated_tree_converts_inline_instead_of_extracting_txt_attachment() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let mut lines = vec!["```text".to_owned(), "workspace/".to_owned()];
        for idx in 1..=28 {
            let conn = if idx == 28 { "└──" } else { "├──" };
            lines.push(format!(
                "{conn} module-{idx:02}.rs  # 模块说明编号 {idx:02}"
            ));
        }
        lines.push("```".to_owned());
        let input = lines.join("\n");
        let rendered = render_for_discord_rich(&input, &ctx);
        assert!(
            rendered.attachments.is_empty(),
            "long tree should stay inline as Markdown bullets, not become snippet-1.txt"
        );
        assert!(rendered.text.contains("📂 **`workspace/`**"));
        assert!(rendered.text.contains("- `module-28.rs` — 模块说明编号 28"));
    }

    #[test]
    fn mermaid_fence_renders_png_attachment_and_omits_source() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = "\
Before
```mermaid
flowchart TD
    A[开始] --> B[结束]
```
After";
        let zh = render_for_discord_delivery_with_options(
            input,
            &ctx,
            crate::i18n::Locale::ZhCn,
            OVERFLOW_TOTAL_CHARS,
            true,
        );
        assert_eq!(zh.inline.attachments.len(), 1);
        assert_eq!(zh.inline.attachments[0].filename, "diagram-1.png");
        assert_eq!(zh.inline.attachments[0].content_type, "image/png");
        assert!(
            zh.inline.attachments[0]
                .bytes
                .starts_with(b"\x89PNG\r\n\x1a\n")
        );
        assert!(zh.inline.text.contains("-# 🖼️ 架构图 1（点击全屏缩放）"));
        assert!(!zh.inline.text.contains("```mermaid"));

        let en = render_for_discord_delivery_with_options(
            input,
            &ctx,
            crate::i18n::Locale::En,
            OVERFLOW_TOTAL_CHARS,
            true,
        );
        assert!(en.inline.text.contains("-# 🖼️ Diagram 1 (tap to zoom)"));
    }

    #[test]
    fn unicode_2d_box_fence_renders_png_and_caps_at_two_diagrams() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let box_block = "\
```text
┌─────────┐     ┌─────────┐
│ Client  │ ──▶ │ Server  │
└─────────┘     └─────────┘
```";
        let input = format!("{box_block}\n\n{box_block}\n\n{box_block}");
        let plan = render_for_discord_delivery_with_options(
            &input,
            &ctx,
            crate::i18n::Locale::ZhCn,
            OVERFLOW_TOTAL_CHARS,
            true,
        );
        assert_eq!(plan.inline.attachments.len(), 2);
        assert_eq!(plan.inline.attachments[0].filename, "diagram-1.png");
        assert_eq!(plan.inline.attachments[1].filename, "diagram-2.png");
        assert!(plan.inline.text.contains("-# 🖼️ 架构图 1（点击全屏缩放）"));
        assert!(plan.inline.text.contains("-# 🖼️ 架构图 2（点击全屏缩放）"));
        assert!(plan.inline.text.contains("┌─────────┐"));
    }

    #[test]
    fn malformed_mermaid_and_disabled_flag_preserve_original_fence() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let bad = "\
```mermaid
not valid mermaid syntax
foo bar
```";
        let bad_plan = render_for_discord_delivery_with_options(
            bad,
            &ctx,
            crate::i18n::Locale::En,
            OVERFLOW_TOTAL_CHARS,
            true,
        );
        assert!(bad_plan.inline.attachments.is_empty());
        assert_eq!(bad_plan.inline.text, bad);

        let good = "\
```mermaid
flowchart LR
    A[Start] --> B[End]
```";
        let disabled = render_for_discord_delivery_with_options(
            good,
            &ctx,
            crate::i18n::Locale::En,
            OVERFLOW_TOTAL_CHARS,
            false,
        );
        assert!(disabled.inline.attachments.is_empty());
        assert_eq!(disabled.inline.text, good);
    }

    #[test]
    fn mixes_diagram_png_and_long_code_snippet_numbering() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let mut lines = vec![
            "```mermaid".to_owned(),
            "flowchart LR".to_owned(),
            "  A[In] --> B[Out]".to_owned(),
            "```".to_owned(),
            "```rust".to_owned(),
        ];
        for idx in 1..=28 {
            lines.push(format!("let v{idx} = {idx};"));
        }
        lines.push("```".to_owned());
        let input = lines.join("\n");
        let plan = render_for_discord_delivery_with_options(
            &input,
            &ctx,
            crate::i18n::Locale::ZhCn,
            OVERFLOW_TOTAL_CHARS,
            true,
        );
        assert_eq!(plan.inline.attachments.len(), 2);
        assert_eq!(plan.inline.attachments[0].filename, "diagram-1.png");
        assert_eq!(plan.inline.attachments[0].content_type, "image/png");
        assert_eq!(plan.inline.attachments[1].filename, "snippet-1.rs");
        assert_eq!(
            plan.inline.attachments[1].content_type,
            "text/plain; charset=utf-8"
        );
    }

    #[test]
    fn rewrites_redacted_file_links_conversation_links_and_cjk_url_bounds() {
        let ctx = RenderContext {
            engine: RenderEngine::Agy,
            workspace_root: None,
            home_dir: None,
        };
        let input = concat!(
            "Check [trace_observer.rs](file://~/Repositories/batonbird/src/daemon/trace_observer.rs#L10-L20), ",
            "[foo.rs](file://./src/foo.rs#L5), ",
            "[Team Ops](conversation://1af51022-24ec-4f4a-9c0a-a7563edd6edf), ",
            "and [](conversation://1af51022-24ec-4f4a-9c0a-a7563edd6edf)."
        );
        let plan = render_for_discord_delivery_with_options(
            input,
            &ctx,
            crate::i18n::Locale::ZhCn,
            OVERFLOW_TOTAL_CHARS,
            false,
        );
        assert_eq!(
            plan.inline.text,
            "Check `~/Repositories/batonbird/src/daemon/trace_observer.rs:10-20`, `src/foo.rs:5`, Team Ops, and `1af51022`."
        );

        let links_text = concat!(
            "Ref [Doc](https://example.com/pages/abc123)），但当前**没有阅读权限**（打开跳申请页）\n",
            "Wiki [Rust](https://en.wikipedia.org/wiki/Rust_(programming_language))，推荐\n",
            "Home https://docs.rs/serde/latest/serde/。"
        );
        let extracted = extract_unique_web_links_outside_code(links_text);
        let urls: Vec<&str> = extracted.iter().map(|(_, u)| u.as_str()).collect();
        assert_eq!(
            urls,
            vec![
                "https://example.com/pages/abc123",
                "https://en.wikipedia.org/wiki/Rust_(programming_language)",
                "https://docs.rs/serde/latest/serde/",
            ]
        );
    }
}
