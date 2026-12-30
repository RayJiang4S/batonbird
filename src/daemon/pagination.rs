//! Generic 0-token in-memory pagination store for Components V2 list cards.
//!
//! Features:
//! - Namespace isolation (`bb:page:<namespace>:<token>:<page>`)
//! - TTL automatic expiration & bounded memory cap
//! - Single-page cards omit the navigation row automatically
use crate::{components_v2, i18n::Locale};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub const DEFAULT_PAGE_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_PAGINATION_SESSIONS: usize = 256;

#[derive(Clone, Debug)]
pub struct PagedCardSession {
    pub namespace: String,
    pub title: String,
    pub color: u32,
    pub header_block: Option<String>,
    pub header_accessory: Option<Value>,
    pub items: Vec<String>,
    pub page_size: usize,
    pub footer: Option<String>,
    pub extra_rows: Vec<Value>,
    pub locale: Locale,
    expires_at: Instant,
}

impl PagedCardSession {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        namespace: impl Into<String>,
        title: impl Into<String>,
        color: u32,
        header_block: Option<String>,
        items: Vec<String>,
        page_size: usize,
        footer: Option<String>,
        extra_rows: Vec<Value>,
        locale: Locale,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            title: title.into(),
            color,
            header_block,
            header_accessory: None,
            items,
            page_size: page_size.max(1),
            footer,
            extra_rows,
            locale,
            expires_at: Instant::now() + DEFAULT_PAGE_TTL,
        }
    }

    pub fn with_header_accessory(mut self, header_accessory: Option<Value>) -> Self {
        self.header_accessory = header_accessory;
        self
    }

    pub fn total_pages(&self) -> usize {
        if self.items.is_empty() {
            1
        } else {
            self.items.len().div_ceil(self.page_size)
        }
    }

    pub fn render_v2(&self, token: &str, requested_page: usize) -> Value {
        let total = self.total_pages();
        let page = requested_page.clamp(1, total);
        let start = (page - 1) * self.page_size;
        let end = (start + self.page_size).min(self.items.len());
        let slice = if start < self.items.len() {
            &self.items[start..end]
        } else {
            &[]
        };

        let mut body_parts = Vec::new();
        if let Some(ref hdr) = self.header_block
            && !hdr.trim().is_empty()
        {
            body_parts.push(hdr.trim().to_owned());
        }
        if !slice.is_empty() {
            body_parts.push(slice.join("\n"));
        }
        let body = body_parts.join("\n\n");

        let mut rows = self.extra_rows.clone();
        if total > 1 {
            rows.push(build_pagination_row(
                &self.namespace,
                token,
                page,
                total,
                self.locale,
            ));
        }

        components_v2::card_container_v2(
            self.color,
            None,
            &self.title,
            &body,
            self.header_accessory.clone(),
            Vec::new(),
            self.footer.as_deref(),
            &rows,
        )
    }
}

pub fn build_pagination_row(
    namespace: &str,
    token: &str,
    page: usize,
    total_pages: usize,
    locale: Locale,
) -> Value {
    let total = total_pages.max(1);
    let cur = page.clamp(1, total);
    let (prev_label, indicator_label, next_label) =
        crate::i18n::pagination_labels(locale, cur, total);
    let prev_page = cur.saturating_sub(1).max(1);
    let next_page = (cur + 1).min(total);
    json!({
        "type": 1,
        "components": [
            {
                "type": 2,
                "style": 2,
                "label": prev_label,
                "custom_id": format!("bb:page:{namespace}:{token}:{prev_page}"),
                "disabled": cur <= 1
            },
            {
                "type": 2,
                "style": 2,
                "label": indicator_label,
                "custom_id": format!("bb:page:{namespace}:{token}:0"),
                "disabled": true
            },
            {
                "type": 2,
                "style": 2,
                "label": next_label,
                "custom_id": format!("bb:page:{namespace}:{token}:{next_page}"),
                "disabled": cur >= total
            }
        ]
    })
}

pub struct PaginationStore {
    sessions: Mutex<BTreeMap<String, PagedCardSession>>,
    next_id: AtomicU64,
    ttl: Duration,
}

impl Default for PaginationStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PaginationStore {
    pub fn new() -> Self {
        Self::with_ttl(DEFAULT_PAGE_TTL)
    }

    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            sessions: Mutex::new(BTreeMap::new()),
            next_id: AtomicU64::new(1),
            ttl,
        }
    }

    pub fn register(&self, mut session: PagedCardSession) -> String {
        let now = Instant::now();
        session.expires_at = now + self.ttl;
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        let token = format!("p{seq:x}");
        if let Ok(mut map) = self.sessions.lock() {
            map.retain(|_, s| s.expires_at > now);
            while map.len() >= MAX_PAGINATION_SESSIONS {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, s)| s.expires_at)
                    .map(|(k, _)| k.clone());
                match oldest {
                    Some(k) => {
                        map.remove(&k);
                    }
                    None => break,
                }
            }
            map.insert(token.clone(), session);
        }
        token
    }

    pub fn render_page(
        &self,
        namespace: &str,
        token: &str,
        requested_page: usize,
    ) -> Option<Value> {
        let now = Instant::now();
        let mut map = self.sessions.lock().ok()?;
        map.retain(|_, s| s.expires_at > now);
        let session = map.get(token)?;
        if session.namespace != namespace {
            return None;
        }
        Some(session.render_v2(token, requested_page))
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.sessions.lock().map(|m| m.len()).unwrap_or(0)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pagination_store_navigates_isolates_namespaces_and_expires_by_ttl() {
        let store = PaginationStore::with_ttl(Duration::from_millis(60));
        let items: Vec<String> = (1..=23).map(|i| format!("item-{i}")).collect();
        let tok = store.register(PagedCardSession::new(
            "jobs",
            "Jobs",
            0x2ECC71,
            Some("Header".to_owned()),
            items,
            10,
            Some("Footer".to_owned()),
            Vec::new(),
            Locale::En,
        ));

        // Page 1 has Prev disabled, Next enabled, Page 1/3.
        let p1 = store.render_page("jobs", &tok, 1).unwrap();
        let inner1 = p1[0]["components"].as_array().unwrap();
        let main1 = inner1[0]["content"].as_str().unwrap();
        assert!(main1.contains("item-1"));
        assert!(main1.contains("item-10"));
        assert!(!main1.contains("item-11"));
        let nav1 = inner1.last().unwrap()["components"].as_array().unwrap();
        assert_eq!(nav1[0]["disabled"], true);
        assert_eq!(nav1[1]["label"], "Page 1/3");
        assert_eq!(nav1[2]["disabled"], false);
        assert_eq!(nav1[2]["custom_id"], format!("bb:page:jobs:{tok}:2"));

        // Page 3 clamps out-of-range page=99 to 3 and disables Next.
        let p3 = store.render_page("jobs", &tok, 99).unwrap();
        let inner3 = p3[0]["components"].as_array().unwrap();
        let main3 = inner3[0]["content"].as_str().unwrap();
        assert!(main3.contains("item-21"));
        assert!(main3.contains("item-23"));
        let nav3 = inner3.last().unwrap()["components"].as_array().unwrap();
        assert_eq!(nav3[0]["disabled"], false);
        assert_eq!(nav3[1]["label"], "Page 3/3");
        assert_eq!(nav3[2]["disabled"], true);

        // Namespace mismatch rejected.
        assert!(store.render_page("other", &tok, 1).is_none());

        // Single-page session omits nav row.
        let single = store.register(PagedCardSession::new(
            "jobs",
            "Short",
            0x2ECC71,
            None,
            vec!["only-one".to_owned()],
            10,
            None,
            Vec::new(),
            Locale::ZhCn,
        ));
        let ps = store.render_page("jobs", &single, 1).unwrap();
        let inner_s = ps[0]["components"].as_array().unwrap();
        assert_eq!(inner_s.len(), 1);

        // TTL expiry cleans up both sessions.
        std::thread::sleep(Duration::from_millis(80));
        assert!(store.render_page("jobs", &tok, 1).is_none());
        assert!(store.is_empty());
    }
}
