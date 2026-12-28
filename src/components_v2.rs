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
pub const MAX_V2_COMPONENTS: usize = 40;
pub const OVERFLOW_STYLE_DEFAULT: u8 = 1;
pub const OVERFLOW_STYLE_DANGER: u8 = 2;
pub const OVERFLOW_STYLE_LINK: u8 = 3;

const MAX_V2_TEXT_CHARS: usize = 3900;
const MAX_COLLAPSIBLE_ITEMS: usize = 10;
const MAX_OVERFLOW_ITEMS: usize = 8;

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

/// Components V2 `Section` (`type: 9`) grouping 1..=3 text displays with a
/// right-side accessory (e.g. an `Overflow Menu`).
pub fn section(text_displays: Vec<Value>, accessory: Value) -> Value {
    let items: Vec<Value> = text_displays.into_iter().take(3).collect();
    json!({
        "type": 9,
        "components": if items.is_empty() { vec![text_display("-")] } else { items },
        "accessory": accessory
    })
}

/// One expandable entry inside a Components V2 `Collapsible` (`type: 24`).
#[derive(Clone, Debug)]
pub struct CollapsibleItem {
    pub label: String,
    pub description: Option<String>,
    pub expanded: bool,
    pub components: Vec<Value>,
}

/// Components V2 `Collapsible` (`type: 24`, up to 10 expandable items).
pub fn collapsible(items: Vec<CollapsibleItem>) -> Option<Value> {
    collapsible_inner(None, items)
}

/// Components V2 `Collapsible` (`type: 24`) with an explicit positive component `id`
/// so Discord clients keep each drawer's expand/collapse state isolated across edits.
pub fn collapsible_with_id(id: u32, items: Vec<CollapsibleItem>) -> Option<Value> {
    collapsible_inner((id > 0).then_some(id), items)
}

fn collapsible_inner(id: Option<u32>, items: Vec<CollapsibleItem>) -> Option<Value> {
    let built: Vec<Value> = items
        .into_iter()
        .take(MAX_COLLAPSIBLE_ITEMS)
        .filter_map(|item| {
            let label = clip_chars(item.label.trim(), 100);
            if label.is_empty() || item.components.is_empty() {
                return None;
            }
            let mut obj = json!({
                "label": label,
                "expanded": item.expanded,
                "components": item.components,
            });
            if let Some(desc) = item
                .description
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                obj["description"] = json!(clip_chars(desc, 100));
            }
            Some(obj)
        })
        .collect();
    (!built.is_empty()).then(|| {
        let mut val = json!({
            "type": 24,
            "items": built
        });
        if let Some(cid) = id {
            val["id"] = json!(cid);
        }
        val
    })
}

/// One entry inside an `Overflow Menu` (`type: 26`).
#[derive(Clone, Debug)]
pub struct MenuActionItem {
    pub style: u8,
    pub label: String,
    pub description: Option<String>,
    pub custom_id: Option<String>,
    pub url: Option<String>,
    pub disabled: bool,
}

/// Group of action items inside an `Overflow Menu` (`type: 25`).
#[derive(Clone, Debug)]
pub struct MenuActionGroup {
    pub label: Option<String>,
    pub items: Vec<MenuActionItem>,
}

/// Components V2 `Overflow Menu` (`type: 25`, up to 8 total `type: 26` items).
pub fn overflow_menu(groups: Vec<MenuActionGroup>) -> Option<Value> {
    let mut remaining = MAX_OVERFLOW_ITEMS;
    let mut built_groups = Vec::new();
    for group in groups {
        if remaining == 0 {
            break;
        }
        let mut built_items = Vec::new();
        for item in group.items {
            if remaining == 0 {
                break;
            }
            let label = clip_chars(item.label.trim(), 80);
            if label.is_empty() {
                continue;
            }
            let style = match item.style {
                OVERFLOW_STYLE_DANGER => OVERFLOW_STYLE_DANGER,
                OVERFLOW_STYLE_LINK => OVERFLOW_STYLE_LINK,
                _ => OVERFLOW_STYLE_DEFAULT,
            };
            let mut obj = json!({
                "type": 26,
                "style": style,
                "label": label,
            });
            if style == OVERFLOW_STYLE_LINK {
                let Some(url) = item.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
                    continue;
                };
                obj["url"] = json!(url);
            } else {
                let Some(cid) = item
                    .custom_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && s.len() <= 100)
                else {
                    continue;
                };
                obj["custom_id"] = json!(cid);
            }
            if let Some(desc) = item
                .description
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                obj["description"] = json!(clip_chars(desc, 100));
            }
            if item.disabled {
                obj["disabled"] = json!(true);
            }
            built_items.push(obj);
            remaining -= 1;
        }
        if built_items.is_empty() {
            continue;
        }
        let mut g_obj = json!({ "components": built_items });
        if let Some(lbl) = group
            .label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            g_obj["label"] = json!(clip_chars(lbl, 80));
        }
        built_groups.push(g_obj);
    }
    (!built_groups.is_empty()).then(|| {
        json!({
            "type": 25,
            "groups": built_groups
        })
    })
}

/// Recursively count Discord component nodes (objects carrying `"type"`).
pub fn count_v2_components(val: &Value) -> usize {
    match val {
        Value::Array(arr) => arr.iter().map(count_v2_components).sum(),
        Value::Object(map) => {
            let self_count = usize::from(map.contains_key("type"));
            let children: usize = ["components", "items", "groups"]
                .iter()
                .filter_map(|k| map.get(*k))
                .map(count_v2_components)
                .sum();
            let acc = map.get("accessory").map_or(0, count_v2_components);
            self_count + children + acc
        }
        _ => 0,
    }
}

fn strip_separators(val: &mut Value) {
    match val {
        Value::Array(arr) => {
            arr.retain(|v| v["type"].as_u64() != Some(14));
            for item in arr.iter_mut() {
                strip_separators(item);
            }
        }
        Value::Object(map) => {
            for key in ["components", "items", "groups"] {
                if let Some(child) = map.get_mut(key) {
                    strip_separators(child);
                }
            }
        }
        _ => {}
    }
}

fn trim_collapsible_items(val: &mut Value) -> bool {
    match val {
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                if trim_collapsible_items(item) {
                    return true;
                }
            }
            false
        }
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_u64) == Some(24)
                && let Some(items) = map.get_mut("items").and_then(Value::as_array_mut)
                && items.len() > 1
            {
                items.pop();
                return true;
            }
            for key in ["components", "items", "groups"] {
                if let Some(child) = map.get_mut(key)
                    && trim_collapsible_items(child)
                {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

fn flatten_collapsibles(val: &mut Value) {
    let replace_slice = |arr: &mut Vec<Value>| {
        let mut next = Vec::with_capacity(arr.len());
        for mut item in arr.drain(..) {
            if item["type"].as_u64() == Some(24) {
                let mut lines = Vec::new();
                if let Some(c_items) = item["items"].as_array() {
                    for ci in c_items {
                        if let Some(lbl) = ci["label"].as_str().filter(|s| !s.trim().is_empty()) {
                            lines.push(format!("**{}**", lbl.trim()));
                        }
                        if let Some(children) = ci["components"].as_array() {
                            for ch in children {
                                if ch["type"].as_u64() == Some(10)
                                    && let Some(t) = ch["content"].as_str()
                                {
                                    lines.push(t.trim().to_owned());
                                }
                            }
                        }
                    }
                }
                if !lines.is_empty() {
                    next.push(text_display(clip_chars(&lines.join("\n"), 1200)));
                }
            } else {
                flatten_collapsibles(&mut item);
                next.push(item);
            }
        }
        *arr = next;
    };
    match val {
        Value::Array(arr) => replace_slice(arr),
        Value::Object(map) => {
            if let Some(arr) = map.get_mut("components").and_then(Value::as_array_mut) {
                replace_slice(arr);
            }
        }
        _ => {}
    }
}

fn total_v2_text_chars(components: &Value) -> usize {
    match components {
        Value::Array(arr) => arr.iter().map(total_v2_text_chars).sum(),
        Value::Object(map) => {
            let self_len = if map.get("type").and_then(Value::as_u64) == Some(10) {
                map.get("content")
                    .and_then(Value::as_str)
                    .map_or(0, |s| s.chars().count())
            } else {
                0
            };
            let child_len: usize = ["components", "items", "groups"]
                .iter()
                .filter_map(|k| map.get(*k))
                .map(total_v2_text_chars)
                .sum();
            self_len + child_len
        }
        _ => 0,
    }
}

/// Hard safety guard ensuring any Components V2 payload stays at or below
/// Discord's 40-component limit (drops redundant separators, trims excess
/// collapsible items, then flattens collapsibles into compact text if needed).
pub fn enforce_component_budget(mut components: Value) -> Value {
    if count_v2_components(&components) <= MAX_V2_COMPONENTS {
        return components;
    }
    strip_separators(&mut components);
    if count_v2_components(&components) <= MAX_V2_COMPONENTS {
        return components;
    }
    while count_v2_components(&components) > MAX_V2_COMPONENTS {
        if !trim_collapsible_items(&mut components) {
            break;
        }
    }
    if count_v2_components(&components) <= MAX_V2_COMPONENTS {
        return components;
    }
    flatten_collapsibles(&mut components);
    if count_v2_components(&components) > MAX_V2_COMPONENTS
        && let Some(arr) = components.as_array_mut()
    {
        while count_v2_components(&Value::Array(arr.clone())) > MAX_V2_COMPONENTS && arr.len() > 1 {
            arr.pop();
        }
    }
    let _ = total_v2_text_chars(&components);
    components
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
    enforce_component_budget(Value::Array(top))
}

/// Extended Components V2 card supporting optional `Section (9)` header
/// accessory (e.g. `Overflow Menu (25)`) and nested extra blocks (e.g.
/// `Collapsible (24)`), guarded to stay `<= 40` total components and under the
/// 4000-character V2 ceiling.
#[allow(clippy::too_many_arguments)]
pub fn card_container_v2(
    accent_color: u32,
    header_note: Option<&str>,
    title: &str,
    body: &str,
    header_accessory: Option<Value>,
    extra_blocks: Vec<Value>,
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

    let extra_text: usize = extra_blocks.iter().map(total_v2_text_chars).sum();
    used_chars += extra_text;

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

    let mut inner = Vec::new();
    if let Some(acc) = header_accessory {
        inner.push(section(vec![text_display(main_content)], acc));
    } else {
        inner.push(text_display(main_content));
    }

    let non_empty_extras: Vec<Value> = extra_blocks
        .into_iter()
        .filter(|b| b.is_object() && b.get("type").is_some())
        .collect();
    if !non_empty_extras.is_empty() {
        inner.push(separator(true));
        inner.extend(non_empty_extras);
    }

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
    enforce_component_budget(Value::Array(top))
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

    #[test]
    fn collapsible_overflow_and_budget_guard_enforce_40_component_cap() {
        let menu = overflow_menu(vec![MenuActionGroup {
            label: Some("Ops".to_owned()),
            items: vec![
                MenuActionItem {
                    style: OVERFLOW_STYLE_DEFAULT,
                    label: "Compact".to_owned(),
                    description: Some("Trim context".to_owned()),
                    custom_id: Some("bb:lane_compact:demo".to_owned()),
                    url: None,
                    disabled: false,
                },
                MenuActionItem {
                    style: OVERFLOW_STYLE_DANGER,
                    label: "Rotate".to_owned(),
                    description: None,
                    custom_id: Some("bb:lane_rotate:demo".to_owned()),
                    url: None,
                    disabled: false,
                },
                MenuActionItem {
                    style: OVERFLOW_STYLE_LINK,
                    label: "Docs".to_owned(),
                    description: None,
                    custom_id: None,
                    url: Some("https://example.com".to_owned()),
                    disabled: false,
                },
            ],
        }])
        .unwrap();
        assert_eq!(menu["type"], 25);
        assert_eq!(menu["groups"][0]["components"].as_array().unwrap().len(), 3);

        let coll = collapsible(vec![CollapsibleItem {
            label: "Details".to_owned(),
            description: Some("Click".to_owned()),
            expanded: false,
            components: vec![text_display("Line 1")],
        }])
        .unwrap();
        let card = card_container_v2(
            0x3498DB,
            None,
            "Status",
            "All good",
            Some(menu),
            vec![coll],
            Some("0-Token"),
            &[],
        );
        assert!(count_v2_components(&card) <= MAX_V2_COMPONENTS);
        assert_eq!(card[0]["components"][0]["type"], 9);
        assert_eq!(card[0]["components"][0]["accessory"]["type"], 25);

        // Overflowing payload (>40 components) must be capped to <= 40.
        let mut many_items = Vec::new();
        for i in 0..10 {
            many_items.push(CollapsibleItem {
                label: format!("Item {i}"),
                description: None,
                expanded: false,
                components: vec![
                    text_display(format!("a-{i}")),
                    text_display(format!("b-{i}")),
                    text_display(format!("c-{i}")),
                    text_display(format!("d-{i}")),
                    text_display(format!("e-{i}")),
                ],
            });
        }
        let huge_coll = collapsible(many_items).unwrap();
        let raw = json!([container(0x3498DB, vec![separator(true), huge_coll])]);
        assert!(count_v2_components(&raw) > MAX_V2_COMPONENTS);
        let guarded = enforce_component_budget(raw);
        assert!(count_v2_components(&guarded) <= MAX_V2_COMPONENTS);
    }
}
