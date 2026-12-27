//! Pure deterministic Discord presentation adapter placed strictly before
//! `split_reply_owned`. Never alters semantics or inline/short code blocks;
//! extracts overly long fenced code blocks into native Discord text
//! attachments so receipt verification stays exact.
use std::path::Path;

pub const LONG_CODE_MAX_LINES: usize = 25;
pub const LONG_CODE_MAX_CHARS: usize = 800;
pub const MAX_CODE_ATTACHMENTS: usize = 5;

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
    normalize_markdown_outside_fences(&with_tables)
}

/// Transform model output for Discord display AND extract overly long fenced
/// code blocks (`> 25` lines or `> 800` chars, up to `MAX_CODE_ATTACHMENTS`)
/// into native text attachments.
pub fn render_for_discord_rich(text: &str, ctx: &RenderContext<'_>) -> RenderedMessage {
    let rendered = render_for_discord(text, ctx);
    extract_long_code_blocks(&rendered, crate::i18n::Locale::ZhCn)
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

fn code_lang_meta(open_line: &str, count: usize) -> (&'static str, &'static str) {
    let trimmed = open_line.trim_start_matches(' ');
    let info = trimmed[count..].trim();
    let lang = info
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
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

fn extract_long_code_blocks(text: &str, locale: crate::i18n::Locale) -> RenderedMessage {
    let trailing_nl = text.ends_with('\n');
    let lines: Vec<&str> = if trailing_nl {
        text[..text.len() - 1].split('\n').collect()
    } else {
        text.split('\n').collect()
    };
    let mut out_lines: Vec<String> = Vec::with_capacity(lines.len());
    let mut attachments: Vec<CodeAttachment> = Vec::new();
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
                if (line_count > LONG_CODE_MAX_LINES || char_count > LONG_CODE_MAX_CHARS)
                    && attachments.len() < MAX_CODE_ATTACHMENTS
                {
                    let (ext, content_type) = code_lang_meta(line, count);
                    let idx = attachments.len() + 1;
                    let filename = format!("snippet-{idx}.{ext}");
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
                let end_rel = after
                    .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '"' | '\''))
                    .unwrap_or(after.len());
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
    render_for_discord_delivery_with_limit(text, ctx, locale, OVERFLOW_TOTAL_CHARS)
}

/// Configurable variant of `render_for_discord_delivery`.
pub fn render_for_discord_delivery_with_limit(
    text: &str,
    ctx: &RenderContext<'_>,
    locale: crate::i18n::Locale,
    max_inline_chars: usize,
) -> DeliveryPlan {
    let base = render_for_discord(text, ctx);
    let with_sources = append_compact_sources_bar(&base, locale);
    let overflow = build_overflow_package_with_limit(&with_sources, locale, max_inline_chars);
    let inline = extract_long_code_blocks(&with_sources, locale);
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
    let after_scheme = url.strip_prefix("file:///")?;
    let (raw_path, anchor) = match after_scheme.split_once('#') {
        Some((p, a)) => (p, Some(a)),
        None => (after_scheme, None),
    };
    let decoded_path = format!("/{}", percent_decode(raw_path));
    let strip_base = |base: &Path| -> Option<String> {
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
    let display_path = if let Some(rel) = workspace_root.and_then(strip_base) {
        rel
    } else if let Some(rel) = home_dir.and_then(strip_base) {
        format!("~/{rel}")
    } else {
        decoded_path.clone()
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
                    if let Some(rewritten) = format_file_link(label, url, workspace_root, home_dir)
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
        let inline = extract_long_code_blocks(&mixed, Locale::En);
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
        let en = extract_long_code_blocks(&big, Locale::En);
        assert!(en.text.contains("See attachment `snippet-1.rs`"));
        assert!(
            !en.text
                .chars()
                .any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        );
        let zh = extract_long_code_blocks(&big, Locale::ZhCn);
        assert!(zh.text.contains("详见附件 `snippet-1.rs`"));
    }
}
