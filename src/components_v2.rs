//! Zero-dependency Discord Components V2 (`IS_COMPONENTS_V2 = 1 << 15`) builders.
//!
//! Strictly used for interactive panels (`/status`, `/quota`, `/model`, `/stop`,
//! `/jobs`) and `LiveTraceCard` execution cards — NEVER for ordinary chat replies,
//! keeping mobile long-press copy and quote replies intact.
//!
//! Reminder: Discord forbids mixing `content` or `embeds` with `IS_COMPONENTS_V2`,
//! and once set on a message the flag cannot be removed. Collapsing a live card
//! therefore replaces it with a bare `Type 10` Text Display subtext (no Container).
use serde_json::{Value, json};

pub const FLAG_EPHEMERAL: u64 = 1 << 6;
pub const FLAG_IS_COMPONENTS_V2: u64 = 1 << 15;
pub const FLAGS_V2_SILENT: u64 =
    FLAG_IS_COMPONENTS_V2 | crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
pub const FLAGS_V2_EPHEMERAL: u64 = FLAG_IS_COMPONENTS_V2 | FLAG_EPHEMERAL;

const MAX_V2_TEXT_CHARS: usize = 3900;

fn clip_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

fn ensure_subtext(line: &str) -> String {
    let trimmed = line.trim();
    if trimmed.starts_with("-# ") {
        trimmed.to_owned()
    } else {
        format!("-# {trimmed}")
    }
}

pub fn text_display(content: impl Into<String>) -> Value {
    json!({
        "type": 10,
        "content": content.into()
    })
}

pub fn separator(divider: bool) -> Value {
    json!({
        "type": 14,
        "divider": divider,
        "spacing": 1
    })
}

pub fn container(accent_color: u32, children: Vec<Value>) -> Value {
    json!({
        "type": 17,
        "accent_color": accent_color,
        "components": children
    })
}

/// Collapsed 1-line gray subtext with no Container, Separator, or buttons.
/// Keeps `IS_COMPONENTS_V2` valid when finalizing a live trace card.
pub fn collapsed_subtext(summary: &str) -> Value {
    let line = clip_chars(&ensure_subtext(summary), 1900);
    json!([text_display(line)])
}

/// Build a modern Components V2 container card with optional top provenance
/// subtext, `### title` header, body text, optional footer subtext, and embedded
/// ActionRows (`type: 1`). Enforces a safe total text budget below Discord's
/// 4000-character Components V2 ceiling.
pub fn card_container(
    accent_color: u32,
    header_note: Option<&str>,
    title: &str,
    body: &str,
    footer: Option<&str>,
    action_rows: &[Value],
) -> Value {
    let mut top = Vec::new();
    let mut used_chars = 0usize;

    if let Some(note) = header_note.map(str::trim).filter(|s| !s.is_empty()) {
        let sub = clip_chars(&ensure_subtext(note), 220);
        used_chars += sub.chars().count();
        top.push(text_display(sub));
    }

    let footer_text = footer
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|f| clip_chars(&ensure_subtext(f), 260));
    if let Some(ref f) = footer_text {
        used_chars += f.chars().count();
    }

    let clean_title = title.trim();
    let main_budget = MAX_V2_TEXT_CHARS.saturating_sub(used_chars).max(120);
    let heading = if clean_title.is_empty() {
        String::new()
    } else if clean_title.starts_with("### ") {
        clean_title.to_owned()
    } else {
        format!("### {clean_title}")
    };
    let clean_body = body.trim();
    let main_content = match (heading.is_empty(), clean_body.is_empty()) {
        (true, true) => "-".to_owned(),
        (false, true) => clip_chars(&heading, main_budget),
        (true, false) => clip_chars(clean_body, main_budget),
        (false, false) => {
            let head_len = heading.chars().count() + 1;
            let body_budget = main_budget.saturating_sub(head_len);
            if body_budget > 1 {
                format!("{heading}\n{}", clip_chars(clean_body, body_budget))
            } else {
                clip_chars(&heading, main_budget)
            }
        }
    };

    let mut inner = vec![text_display(main_content)];
    let mut added_separator = false;
    if let Some(f) = footer_text {
        inner.push(separator(true));
        inner.push(text_display(f));
        added_separator = true;
    }

    let valid_rows: Vec<Value> = action_rows
        .iter()
        .filter(|row| row["type"].as_u64() == Some(1))
        .cloned()
        .collect();
    if !valid_rows.is_empty() {
        if !added_separator {
            inner.push(separator(true));
        }
        inner.extend(valid_rows);
    }

    top.push(container(accent_color, inner));
    Value::Array(top)
}

/// Convert a structured Embed JSON object plus optional ActionRow array into
/// a Components V2 card while preserving title, accent color, description,
/// fields, footer, and embedded buttons/selects.
pub fn embed_to_v2_components(embed: &Value, action_rows: &Value) -> Value {
    let color = embed["color"].as_u64().unwrap_or(0x3498DB) as u32;
    let title = embed["title"].as_str().unwrap_or("");
    let mut body_parts = Vec::new();
    if let Some(desc) = embed["description"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body_parts.push(desc.to_owned());
    }
    if let Some(fields) = embed["fields"].as_array() {
        for field in fields {
            let name = field["name"].as_str().unwrap_or("").trim();
            let val = field["value"].as_str().unwrap_or("").trim();
            if name.is_empty() && val.is_empty() {
                continue;
            }
            if name.is_empty() {
                body_parts.push(val.to_owned());
            } else {
                body_parts.push(format!("**{name}**\n{val}"));
            }
        }
    }
    let body = body_parts.join("\n\n");
    let footer = embed
        .pointer("/footer/text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let rows_slice = action_rows.as_array().map(Vec::as_slice).unwrap_or(&[]);
    card_container(color, None, title, &body, footer, rows_slice)
}

/// Compact Components V2 ephemeral notice card (used for `/stop` and alerts).
pub fn status_notice_card(accent_color: u32, title: &str, message: &str, footer: &str) -> Value {
    card_container(accent_color, None, title, message, Some(footer), &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn total_text_len(components: &Value) -> usize {
        match components {
            Value::Array(arr) => arr.iter().map(total_text_len).sum(),
            Value::Object(map) => {
                let self_len = if map.get("type").and_then(Value::as_u64) == Some(10) {
                    map.get("content")
                        .and_then(Value::as_str)
                        .map_or(0, |s| s.chars().count())
                } else {
                    0
                };
                let child_len = map.get("components").map_or(0, total_text_len);
                self_len + child_len
            }
            _ => 0,
        }
    }

    #[test]
    fn card_container_builds_v2_structure_with_embedded_rows() {
        let row = json!({
            "type": 1,
            "components": [{
                "type": 2,
                "style": 4,
                "label": "Stop",
                "custom_id": "bb:stop:lane:1"
            }]
        });
        let v2 = card_container(
            0x3498DB,
            Some("from lead-main"),
            "⚙️ Running",
            "▸ Reading files",
            Some("Elapsed 5s"),
            &[row],
        );
        let top = v2.as_array().unwrap();
        assert_eq!(top.len(), 2);
        assert_eq!(top[0]["type"], 10);
        assert_eq!(top[0]["content"], "-# from lead-main");
        assert_eq!(top[1]["type"], 17);
        assert_eq!(top[1]["accent_color"], 0x3498DB);
        let inner = top[1]["components"].as_array().unwrap();
        assert_eq!(inner[0]["type"], 10);
        assert!(
            inner[0]["content"]
                .as_str()
                .unwrap()
                .starts_with("### ⚙️ Running")
        );
        assert_eq!(inner[1]["type"], 14);
        assert_eq!(inner[2]["type"], 10);
        assert_eq!(inner[2]["content"], "-# Elapsed 5s");
        assert_eq!(inner[3]["type"], 1);
    }

    #[test]
    fn collapsed_subtext_omits_container_and_clips_long_embed_under_4000_chars() {
        let collapsed = collapsed_subtext("✅ Done · 3s");
        let arr = collapsed.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["type"], 10);
        assert_eq!(arr[0]["content"], "-# ✅ Done · 3s");
        assert!(collapsed.get("type").is_none());

        let huge_embed = json!({
            "title": "Big Card",
            "color": 0x2ECC71,
            "description": "x".repeat(6000),
            "fields": [{"name": "F1", "value": "y".repeat(2000)}],
            "footer": {"text": "0-Token"}
        });
        let v2 = embed_to_v2_components(&huge_embed, &json!([]));
        assert!(total_text_len(&v2) <= 3950);
    }
}
