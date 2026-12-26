//! Persistent `0600` per-lane runtime override store kept strictly separate
//! from declarative `daemon.json`, plus route engine/sibling resolution helpers.
use super::engines::ActiveEngine;
use crate::{
    daemon_config::{CompiledRoute, DaemonRuntimeSpec, ValidatedDaemon},
    lane_runtime::{Result, ensure_private_dir},
    live_trace::now_epoch_secs,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
};

pub(crate) const OVERRIDES_FILE: &str = "runtime-overrides.json";

pub(crate) fn clean_session_id(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    (!trimmed.is_empty() && trimmed != super::clone::PLACEHOLDER_AGY_CONV_ID).then_some(trimmed)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneRuntimeOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<ActiveEngine>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub engine_sessions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fresh_engines: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_active_engine: Option<ActiveEngine>,
    pub updated_epoch: i64,
}

/// Persistent `0600` per-lane runtime override store kept strictly separate
/// from declarative `daemon.json`.
pub struct RuntimeOverridesStore {
    path: PathBuf,
    state: Mutex<BTreeMap<String, LaneRuntimeOverride>>,
}

impl RuntimeOverridesStore {
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(OVERRIDES_FILE);
        let state = if path.exists() {
            fs::read(&path)
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };
        Self {
            path,
            state: Mutex::new(state),
        }
    }

    pub fn get(&self, lane_key: &str) -> Option<LaneRuntimeOverride> {
        self.state.lock().ok()?.get(lane_key).cloned()
    }

    pub fn set_for_lanes(&self, lane_keys: &[String], mut ov: LaneRuntimeOverride) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        // Preserve per-engine sessions, fresh markers & last_active_engine if caller constructed a fresh struct.
        if let Some(existing) = lane_keys.first().and_then(|k| map.get(k)) {
            if ov.engine_sessions.is_empty() && !existing.engine_sessions.is_empty() {
                ov.engine_sessions = existing.engine_sessions.clone();
            }
            if ov.fresh_engines.is_empty() && !existing.fresh_engines.is_empty() {
                ov.fresh_engines = existing.fresh_engines.clone();
            }
            if ov.last_active_engine.is_none() {
                ov.last_active_engine = existing.last_active_engine;
            }
        }
        for k in lane_keys {
            map.insert(k.clone(), ov.clone());
        }
        self.persist_locked(&map)
    }

    /// Persist a single engine's session ID and mark it as `last_active_engine`
    /// without disturbing other engines' saved sessions or active model overrides.
    pub fn record_engine_session(
        &self,
        lane_keys: &[String],
        engine: ActiveEngine,
        session_id: Option<&str>,
    ) -> Result<()> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let now = now_epoch_secs();
        let clean_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        for k in lane_keys {
            let entry = map.entry(k.clone()).or_insert_with(|| LaneRuntimeOverride {
                updated_epoch: now,
                ..LaneRuntimeOverride::default()
            });
            if let Some(sid) = clean_sid {
                entry
                    .engine_sessions
                    .insert(engine.as_str().to_owned(), sid.to_owned());
                entry.fresh_engines.remove(engine.as_str());
            }
            entry.last_active_engine = Some(engine);
            entry.updated_epoch = now;
        }
        self.persist_locked(&map)
    }

    /// Mark `engine` to start a fresh clean session on the next turn while
    /// preserving all other engines' saved sessions and active model overrides.
    /// Returns the previously recorded override session ID if one existed.
    pub fn rotate_engine_session(
        &self,
        lane_keys: &[String],
        engine: ActiveEngine,
    ) -> Result<Option<String>> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let now = now_epoch_secs();
        let eng_key = engine.as_str();
        let mut prev_sid = None;
        for k in lane_keys {
            let entry = map.entry(k.clone()).or_insert_with(|| LaneRuntimeOverride {
                updated_epoch: now,
                ..LaneRuntimeOverride::default()
            });
            if let Some(old) = entry.engine_sessions.remove(eng_key)
                && prev_sid.is_none()
            {
                prev_sid = Some(old);
            }
            entry.fresh_engines.insert(eng_key.to_owned());
            entry.updated_epoch = now;
        }
        self.persist_locked(&map)?;
        Ok(prev_sid)
    }

    /// Reset active engine/model/effort/fast overrides to route defaults while
    /// preserving saved `engine_sessions` and `fresh_engines` markers.
    pub fn reset_for_lanes(&self, lane_keys: &[String]) -> Result<bool> {
        let mut map = self.state.lock().map_err(|_| "override_lock")?;
        let mut changed = false;
        let now = now_epoch_secs();
        for k in lane_keys {
            let Some(existing) = map.get(k).cloned() else {
                continue;
            };
            let had_active = existing.engine.is_some()
                || existing.model.is_some()
                || existing.planner.is_some()
                || existing.effort.is_some()
                || existing.fast.is_some();
            if !had_active {
                continue;
            }
            changed = true;
            if existing.engine_sessions.is_empty() && existing.fresh_engines.is_empty() {
                map.remove(k);
            } else {
                map.insert(
                    k.clone(),
                    LaneRuntimeOverride {
                        engine: None,
                        model: None,
                        planner: None,
                        effort: None,
                        fast: None,
                        engine_sessions: existing.engine_sessions,
                        fresh_engines: existing.fresh_engines,
                        last_active_engine: existing.last_active_engine,
                        updated_epoch: now,
                    },
                );
            }
        }
        if changed {
            self.persist_locked(&map)?;
        }
        Ok(changed)
    }

    fn persist_locked(&self, map: &BTreeMap<String, LaneRuntimeOverride>) -> Result<()> {
        let parent = self.path.parent().ok_or("override_path")?;
        ensure_private_dir(parent)?;
        let bytes = serde_json::to_vec_pretty(map).map_err(|_| "override_encode")?;
        let tmp = parent.join(format!(
            ".{OVERRIDES_FILE}.{}.{}.tmp",
            std::process::id(),
            now_epoch_secs()
        ));
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|_| "override_write")?;
            file.write_all(&bytes).map_err(|_| "override_write")?;
            file.write_all(b"\n").map_err(|_| "override_write")?;
            file.sync_all().map_err(|_| "override_write")?;
        }
        fs::rename(&tmp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            "override_rename"
        })
    }
}

pub fn default_engine_for_route(route: &CompiledRoute) -> ActiveEngine {
    match &route.spec.runtime {
        DaemonRuntimeSpec::Codex { .. } => ActiveEngine::Codex,
        _ => ActiveEngine::Agy,
    }
}

pub fn effective_engine_for_route(
    route: &CompiledRoute,
    ov: Option<&LaneRuntimeOverride>,
) -> ActiveEngine {
    ov.and_then(|o| o.engine)
        .unwrap_or_else(|| default_engine_for_route(route))
}

pub fn has_active_override(route: &CompiledRoute, ov: Option<&LaneRuntimeOverride>) -> bool {
    let Some(o) = ov else {
        return false;
    };
    let default_eng = default_engine_for_route(route);
    o.engine.is_some_and(|e| e != default_eng)
        || o.model.is_some()
        || o.planner.is_some()
        || o.effort.is_some()
        || o.fast.is_some()
}

pub(crate) fn sibling_lane_keys(daemon: &ValidatedDaemon, target: &CompiledRoute) -> Vec<String> {
    let target_conv = match &target.spec.runtime {
        DaemonRuntimeSpec::Agy { conversation, .. } => {
            clean_session_id(conversation).map(|s| ("agy", s))
        }
        DaemonRuntimeSpec::Codex {
            session_id: Some(s),
            ..
        } => clean_session_id(s).map(|s| ("codex", s)),
        _ => None,
    };
    let Some((kind, conv)) = target_conv else {
        return vec![target.spec.lane_key.clone()];
    };
    let siblings: Vec<String> = daemon
        .routes
        .iter()
        .filter(|r| {
            r.bot.actor_key == target.bot.actor_key
                && match (&r.spec.runtime, kind) {
                    (DaemonRuntimeSpec::Agy { conversation, .. }, "agy") => conversation == conv,
                    (
                        DaemonRuntimeSpec::Codex {
                            session_id: Some(s),
                            ..
                        },
                        "codex",
                    ) => s == conv,
                    _ => false,
                }
        })
        .map(|r| r.spec.lane_key.clone())
        .collect();
    if siblings.is_empty() {
        vec![target.spec.lane_key.clone()]
    } else {
        siblings
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_overrides_rotate_marks_fresh_preserves_other_engines_and_clears_on_record() {
        let dir = std::env::temp_dir().join(format!("batonbird-rot-ov-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = RuntimeOverridesStore::open(&dir);
        let lanes = vec!["bot-a-solo".to_owned()];
        store
            .record_engine_session(&lanes, ActiveEngine::Agy, Some("old-agy-uuid"))
            .unwrap();
        store
            .record_engine_session(&lanes, ActiveEngine::Codex, Some("old-codex-tid"))
            .unwrap();

        let prev = store
            .rotate_engine_session(&lanes, ActiveEngine::Agy)
            .unwrap();
        assert_eq!(prev.as_deref(), Some("old-agy-uuid"));

        // Reopen from disk to prove 0600 persistence.
        let reopened = RuntimeOverridesStore::open(&dir);
        let ov = reopened.get("bot-a-solo").unwrap();
        assert!(ov.fresh_engines.contains("agy"));
        assert!(!ov.engine_sessions.contains_key("agy"));
        assert_eq!(
            ov.engine_sessions.get("codex").map(String::as_str),
            Some("old-codex-tid")
        );

        // Recording the newly minted session clears fresh_engines automatically.
        reopened
            .record_engine_session(&lanes, ActiveEngine::Agy, Some("new-agy-uuid"))
            .unwrap();
        let after = reopened.get("bot-a-solo").unwrap();
        assert!(!after.fresh_engines.contains("agy"));
        assert_eq!(
            after.engine_sessions.get("agy").map(String::as_str),
            Some("new-agy-uuid")
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
