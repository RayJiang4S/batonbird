//! Private-root binding checks only. A matching binding does not authenticate
//! a caller, establish thread membership or grant permission to execute.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Engine {
    Codex,
    Antigravity,
    Grok,
}

/// Trusted identifiers for one grant, including the version of the resolved
/// configuration. The adapter must change the version on any policy change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grant {
    pub owner: u64,
    pub guild: u64,
    pub parent: u64,
    pub channel: u64,
    pub engine: Engine,
    pub worker: u64,
    pub version: u64,
}

/// Current evidence for a private parent. Absence of any evidence blocks.
#[derive(Debug, Clone, Copy, Default)]
pub struct Root {
    pub grant: Option<Grant>,
    pub enabled: bool,
    pub unique: bool,
    pub owner_only: bool,
    pub inherits_threads: bool,
    pub isolated: bool,
    pub worker_enabled: bool,
}

impl Grant {
    /// Compare a previously bound grant with a fresh snapshot. Repeat before
    /// accepting results even when the earlier launch check succeeded.
    pub fn still_bound(self, current: Root) -> bool {
        ![
            self.owner,
            self.guild,
            self.parent,
            self.channel,
            self.worker,
            self.version,
        ]
        .contains(&0)
            && self.parent != self.worker
            && current.grant == Some(self)
            && current.enabled
            && current.unique
            && current.owner_only
            && current.inherits_threads
            && current.isolated
            && current.worker_enabled
    }
}

pub mod shadow;
