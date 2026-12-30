//! Project fresh Discord guild, bot membership and channel responses into
//! the private root proof. Do not infer the audience from bot access alone.
use crate::discord_projection::decimal;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

const ADMIN: u64 = 1 << 3;
const VIEW: u64 = 1 << 10;
const ACCESS: u64 = VIEW | (1 << 11) | (1 << 16);
const MANAGE_THREADS: u64 = 1 << 34;

const FORBIDDEN_ADMIN_TAG_KEYS: [&str; 5] = [
    "integration_id",
    "premium_subscriber",
    "subscription_listing_id",
    "available_for_purchase",
    "guild_connections",
];

static EMPTY_ADMIN_BOTS: LazyLock<BTreeSet<u64>> = LazyLock::new(BTreeSet::new);

/// Explicit guild-level audience policy for fail-closed Discord scope checks.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AudiencePolicy<'a> {
    pub(crate) guild_owner: u64,
    pub(crate) trusted_admin_bots: &'a BTreeSet<u64>,
    pub(crate) allowed_delegates: &'a BTreeSet<u64>,
}

impl<'a> AudiencePolicy<'a> {
    pub(crate) fn strict(guild_owner: u64) -> Self {
        Self {
            guild_owner,
            trusted_admin_bots: &EMPTY_ADMIN_BOTS,
            allowed_delegates: &EMPTY_ADMIN_BOTS,
        }
    }
}

/// Non-sensitive structured reason why an audience scope check failed closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ScopeDenyReason {
    InvalidInputs,
    ServerOrMemberMismatch,
    UnpinnedAdminRole {
        role_id: u64,
        managed: bool,
        bot_id: Option<u64>,
    },
    DuplicatePinnedAdminRole {
        role_id: u64,
        bot_id: u64,
    },
    RoleStructureInvalid,
    MemberRoleInvalid,
    AdminOverwrite,
    ExtraOverwrite {
        target_id: u64,
        target_type: u64,
    },
    OverwriteInvalid,
    MissingEveryoneDeny,
    InsufficientBotAccess,
    UnpinnedManageThreadsRole {
        role_id: u64,
    },
    ManageThreadsOverwrite {
        role_id: u64,
    },
    ThreadMetadataOrMembersInvalid,
}

impl ScopeDenyReason {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::InvalidInputs => "invalid_inputs",
            Self::ServerOrMemberMismatch => "server_or_member_mismatch",
            Self::UnpinnedAdminRole { .. } => "unpinned_admin_role",
            Self::DuplicatePinnedAdminRole { .. } => "duplicate_pinned_admin_role",
            Self::RoleStructureInvalid => "role_structure_invalid",
            Self::MemberRoleInvalid => "member_role_invalid",
            Self::AdminOverwrite => "admin_overwrite",
            Self::ExtraOverwrite { .. } => "extra_overwrite",
            Self::OverwriteInvalid => "overwrite_invalid",
            Self::MissingEveryoneDeny => "missing_everyone_deny",
            Self::InsufficientBotAccess => "insufficient_bot_access",
            Self::UnpinnedManageThreadsRole { .. } => "unpinned_manage_threads_role",
            Self::ManageThreadsOverwrite { .. } => "manage_threads_overwrite",
            Self::ThreadMetadataOrMembersInvalid => "thread_metadata_or_members_invalid",
        }
    }

    pub(crate) fn to_diagnostic_json(&self) -> Value {
        match self {
            Self::UnpinnedAdminRole {
                role_id,
                managed,
                bot_id,
            } => json!({
                "reason": self.code(),
                "role_id": role_id.to_string(),
                "managed": managed,
                "bot_id": bot_id.map(|id| id.to_string()),
            }),
            Self::DuplicatePinnedAdminRole { role_id, bot_id } => json!({
                "reason": self.code(),
                "role_id": role_id.to_string(),
                "bot_id": bot_id.to_string(),
            }),
            Self::ExtraOverwrite {
                target_id,
                target_type,
            } => json!({
                "reason": self.code(),
                "target_id": target_id.to_string(),
                "target_type": target_type,
            }),
            Self::UnpinnedManageThreadsRole { role_id }
            | Self::ManageThreadsOverwrite { role_id } => json!({
                "reason": self.code(),
                "role_id": role_id.to_string(),
            }),
            _ => json!({"reason": self.code()}),
        }
    }
}

fn id(value: &Value) -> Option<u64> {
    decimal::<u64>(value.as_str()?).filter(|n| *n != 0)
}

fn has_forbidden_admin_tag(tags: &Value) -> bool {
    tags.as_object().is_some_and(|obj| {
        FORBIDDEN_ADMIN_TAG_KEYS
            .iter()
            .any(|k| obj.contains_key(*k))
    })
}

/// Verify all 6 invariants for a Discord role carrying `ADMIN` (or a pinned managed bot role):
/// 1. Non-`@everyone` (`role_key != guild`)
/// 2. `managed == true`
/// 3. `tags.bot_id` parses to non-zero `bot_id` present in `trusted_admin_bots`
/// 4. `tags` contains no non-bot managed keys
/// 5. At most one pinned managed role per `bot_id`
/// 6. Any unpinned role fails closed via `UnpinnedAdminRole`
fn verify_pinned_admin_role(
    guild: u64,
    role_key: u64,
    role: &Value,
    trusted_admin_bots: &BTreeSet<u64>,
    seen_admin_bots: &mut BTreeSet<u64>,
) -> Result<u64, ScopeDenyReason> {
    let managed = role["managed"] == true;
    let bot_id = role["tags"].get("bot_id").and_then(id);
    if role_key == guild || !managed || has_forbidden_admin_tag(&role["tags"]) {
        return Err(ScopeDenyReason::UnpinnedAdminRole {
            role_id: role_key,
            managed,
            bot_id,
        });
    }
    let Some(bot_id) = bot_id else {
        return Err(ScopeDenyReason::UnpinnedAdminRole {
            role_id: role_key,
            managed,
            bot_id: None,
        });
    };
    if !trusted_admin_bots.contains(&bot_id) {
        return Err(ScopeDenyReason::UnpinnedAdminRole {
            role_id: role_key,
            managed,
            bot_id: Some(bot_id),
        });
    }
    if !seen_admin_bots.insert(bot_id) {
        return Err(ScopeDenyReason::DuplicatePinnedAdminRole {
            role_id: role_key,
            bot_id,
        });
    }
    Ok(bot_id)
}

#[cfg(test)]
pub(crate) fn channel(
    guild: u64,
    channel: u64,
    owner: u64,
    bot: u64,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Option<Value> {
    channel_with_guild_owner(guild, channel, owner, owner, bot, server, member, room)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn channel_with_guild_owner(
    guild: u64,
    channel: u64,
    owner: u64,
    guild_owner: u64,
    bot: u64,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Option<Value> {
    channel_with_policy_diagnosed(
        guild,
        channel,
        owner,
        bot,
        AudiencePolicy::strict(guild_owner),
        server,
        member,
        room,
    )
    .ok()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn channel_with_policy_diagnosed(
    guild: u64,
    channel: u64,
    owner: u64,
    bot: u64,
    policy: AudiencePolicy<'_>,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Result<Value, ScopeDenyReason> {
    let guild_owner = policy.guild_owner;
    let pins = BTreeSet::from([guild, channel, owner, bot]);
    if pins.len() != 4
        || pins.contains(&0)
        || guild_owner == 0
        || guild_owner == guild
        || guild_owner == channel
        || guild_owner == bot
        || policy.trusted_admin_bots.contains(&0)
        || policy.trusted_admin_bots.contains(&guild)
        || policy.trusted_admin_bots.contains(&channel)
        || policy.trusted_admin_bots.contains(&owner)
        || policy.trusted_admin_bots.contains(&guild_owner)
        || policy.allowed_delegates.contains(&0)
        || policy.allowed_delegates.contains(&guild)
        || policy.allowed_delegates.contains(&channel)
        || policy.allowed_delegates.contains(&owner)
        || policy.allowed_delegates.contains(&bot)
        || policy
            .allowed_delegates
            .iter()
            .any(|id| policy.trusted_admin_bots.contains(id))
    {
        return Err(ScopeDenyReason::InvalidInputs);
    }
    if id(&server["id"]) != Some(guild)
        || id(&server["owner_id"]) != Some(guild_owner)
        || server.get("unavailable").is_some_and(|v| v != false)
        || id(&room["guild_id"]) != Some(guild)
        || id(&room["id"]) != Some(channel)
        || room["type"].as_u64() != Some(0)
        || id(&member["user"]["id"]) != Some(bot)
        || member["user"]["bot"] != true
        || member.get("pending").is_some_and(|v| v != false)
        || !member["communication_disabled_until"].is_null()
    {
        return Err(ScopeDenyReason::ServerOrMemberMismatch);
    }

    // Any unpinned administrator role bypasses channel privacy and fails closed.
    // Only explicitly pinned single-bot managed roles (`managed: true` + `tags.bot_id`)
    // may hold ADMIN. Overwrites remain strictly forbidden from granting ADMIN or extra VIEW.
    let mut roles = BTreeMap::new();
    let mut bot_role = None;
    let mut seen_admin_bots = BTreeSet::new();
    let mut pinned_admin_role_owners = BTreeMap::new();
    let server_roles = server["roles"]
        .as_array()
        .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
    for role in server_roles {
        let key = id(&role["id"]).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        let bits = role["permissions"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        if (key != guild && (pins.contains(&key) || key == guild_owner))
            || roles.insert(key, bits).is_some()
        {
            return Err(ScopeDenyReason::RoleStructureInvalid);
        }
        if bits & ADMIN != 0 {
            let admin_bot_id = verify_pinned_admin_role(
                guild,
                key,
                role,
                policy.trusted_admin_bots,
                &mut seen_admin_bots,
            )?;
            pinned_admin_role_owners.insert(key, admin_bot_id);
        }
        if let Some(tag) = role["tags"].get("bot_id") {
            let tag_bot = id(tag).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
            if tag_bot == bot {
                if key == guild || role["managed"] != true || bot_role.is_some() {
                    return Err(ScopeDenyReason::RoleStructureInvalid);
                }
                bot_role = Some(key);
            }
        }
    }
    let mut permissions = *roles
        .get(&guild)
        .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
    let mut assigned = BTreeSet::new();
    let member_roles = member["roles"]
        .as_array()
        .ok_or(ScopeDenyReason::MemberRoleInvalid)?;
    for item in member_roles {
        let key = id(item).ok_or(ScopeDenyReason::MemberRoleInvalid)?;
        if key == guild || !assigned.insert(key) {
            return Err(ScopeDenyReason::MemberRoleInvalid);
        }
        if let Some(&admin_owner) = pinned_admin_role_owners.get(&key)
            && admin_owner != bot
        {
            return Err(ScopeDenyReason::MemberRoleInvalid);
        }
        permissions |= roles.get(&key).ok_or(ScopeDenyReason::MemberRoleInvalid)?;
    }

    // Apply @everyone first, aggregate assigned roles (allow wins across
    // roles), then apply the bot member overwrite, regardless of wire order.
    let mut seen = BTreeSet::new();
    let mut layers = [(0u64, 0u64); 3];
    let overwrites = room["permission_overwrites"]
        .as_array()
        .ok_or(ScopeDenyReason::OverwriteInvalid)?;
    for item in overwrites {
        let key = id(&item["id"]).ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let deny = item["deny"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let allow = item["allow"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        if !seen.insert(key) || deny & allow != 0 {
            return Err(ScopeDenyReason::OverwriteInvalid);
        }
        if allow & ADMIN != 0 {
            return Err(ScopeDenyReason::AdminOverwrite);
        }
        let target_type = item["type"]
            .as_u64()
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let layer = match target_type {
            0 if key == guild => 0,
            0 if roles.contains_key(&key) => {
                if allow & VIEW != 0 && (bot_role != Some(key) || !assigned.contains(&key)) {
                    return Err(ScopeDenyReason::ExtraOverwrite {
                        target_id: key,
                        target_type,
                    });
                }
                if !assigned.contains(&key) {
                    continue;
                }
                1
            }
            1 if key == owner || policy.allowed_delegates.contains(&key) => continue,
            1 if key == bot => 2,
            _ => {
                return Err(ScopeDenyReason::ExtraOverwrite {
                    target_id: key,
                    target_type,
                });
            }
        };
        layers[layer].0 |= deny;
        layers[layer].1 |= allow;
    }
    if layers[0].0 & VIEW == 0 {
        return Err(ScopeDenyReason::MissingEveryoneDeny);
    }
    // Discord grants ADMIN implicit full channel access regardless of channel denies.
    let has_pinned_admin = permissions & ADMIN != 0;
    for (deny, allow) in layers {
        permissions = (permissions & !deny) | allow;
    }
    if (permissions & ACCESS == ACCESS) || has_pinned_admin {
        Ok(json!({
            "guild":guild.to_string(), "id":channel.to_string(),
            "kind":0, "private":true, "permissions":permissions.to_string()
        }))
    } else {
        Err(ScopeDenyReason::InsufficientBotAccess)
    }
}

/// Verify an authorized multi-bot private collaboration channel (`type == 0`).
/// Only `owner` and bots in `allowed_bots` (>= 2, containing `self_bot`) may
/// hold view grants; any unpinned admin role or extra human/bot overwrite fails closed.
#[allow(clippy::too_many_arguments)]
pub fn private_collab_channel(
    guild: u64,
    channel: u64,
    owner: u64,
    self_bot: u64,
    allowed_bots: &BTreeSet<u64>,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Option<Value> {
    private_collab_channel_with_guild_owner(
        guild,
        channel,
        owner,
        owner,
        self_bot,
        allowed_bots,
        server,
        member,
        room,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn private_collab_channel_with_guild_owner(
    guild: u64,
    channel: u64,
    owner: u64,
    guild_owner: u64,
    self_bot: u64,
    allowed_bots: &BTreeSet<u64>,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Option<Value> {
    private_collab_channel_with_policy_diagnosed(
        guild,
        channel,
        owner,
        self_bot,
        allowed_bots,
        AudiencePolicy::strict(guild_owner),
        server,
        member,
        room,
    )
    .ok()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn private_collab_channel_with_policy_diagnosed(
    guild: u64,
    channel: u64,
    owner: u64,
    self_bot: u64,
    allowed_bots: &BTreeSet<u64>,
    policy: AudiencePolicy<'_>,
    server: &Value,
    member: &Value,
    room: &Value,
) -> Result<Value, ScopeDenyReason> {
    let guild_owner = policy.guild_owner;
    let base_pins = BTreeSet::from([guild, channel, owner]);
    if base_pins.len() != 3
        || base_pins.contains(&0)
        || guild_owner == 0
        || guild_owner == guild
        || guild_owner == channel
        || allowed_bots.contains(&guild_owner)
        || allowed_bots.len() < 2
        || !allowed_bots.contains(&self_bot)
        || allowed_bots.contains(&0)
        || allowed_bots.iter().any(|b| base_pins.contains(b))
        || policy.trusted_admin_bots.contains(&0)
        || policy.trusted_admin_bots.contains(&guild)
        || policy.trusted_admin_bots.contains(&channel)
        || policy.trusted_admin_bots.contains(&owner)
        || policy.trusted_admin_bots.contains(&guild_owner)
        || !policy.allowed_delegates.is_empty()
    {
        return Err(ScopeDenyReason::InvalidInputs);
    }
    if id(&server["id"]) != Some(guild)
        || id(&server["owner_id"]) != Some(guild_owner)
        || server.get("unavailable").is_some_and(|v| v != false)
        || id(&room["guild_id"]) != Some(guild)
        || id(&room["id"]) != Some(channel)
        || room["type"].as_u64() != Some(0)
        || id(&member["user"]["id"]) != Some(self_bot)
        || member["user"]["bot"] != true
        || member.get("pending").is_some_and(|v| v != false)
        || !member["communication_disabled_until"].is_null()
    {
        return Err(ScopeDenyReason::ServerOrMemberMismatch);
    }

    let mut roles = BTreeMap::new();
    let mut bot_roles: BTreeMap<u64, u64> = BTreeMap::new();
    let mut seen_admin_bots = BTreeSet::new();
    let mut pinned_admin_role_owners = BTreeMap::new();
    let server_roles = server["roles"]
        .as_array()
        .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
    for role in server_roles {
        let key = id(&role["id"]).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        let bits = role["permissions"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        if (key != guild
            && (base_pins.contains(&key) || allowed_bots.contains(&key) || key == guild_owner))
            || roles.insert(key, bits).is_some()
        {
            return Err(ScopeDenyReason::RoleStructureInvalid);
        }
        if bits & ADMIN != 0 {
            let admin_bot_id = verify_pinned_admin_role(
                guild,
                key,
                role,
                policy.trusted_admin_bots,
                &mut seen_admin_bots,
            )?;
            pinned_admin_role_owners.insert(key, admin_bot_id);
        }
        if let Some(tag) = role["tags"].get("bot_id") {
            let tag_bot = id(tag).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
            if allowed_bots.contains(&tag_bot) {
                if key == guild || role["managed"] != true || bot_roles.contains_key(&tag_bot) {
                    return Err(ScopeDenyReason::RoleStructureInvalid);
                }
                bot_roles.insert(tag_bot, key);
            }
        }
    }
    let self_bot_role = bot_roles.get(&self_bot).copied();
    let mut permissions = *roles
        .get(&guild)
        .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
    let mut assigned = BTreeSet::new();
    let member_roles = member["roles"]
        .as_array()
        .ok_or(ScopeDenyReason::MemberRoleInvalid)?;
    for item in member_roles {
        let key = id(item).ok_or(ScopeDenyReason::MemberRoleInvalid)?;
        if key == guild || !assigned.insert(key) {
            return Err(ScopeDenyReason::MemberRoleInvalid);
        }
        if let Some(&admin_owner) = pinned_admin_role_owners.get(&key)
            && admin_owner != self_bot
        {
            return Err(ScopeDenyReason::MemberRoleInvalid);
        }
        permissions |= roles.get(&key).ok_or(ScopeDenyReason::MemberRoleInvalid)?;
    }

    let mut seen = BTreeSet::new();
    let mut layers = [(0u64, 0u64); 3];
    let overwrites = room["permission_overwrites"]
        .as_array()
        .ok_or(ScopeDenyReason::OverwriteInvalid)?;
    for item in overwrites {
        let key = id(&item["id"]).ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let deny = item["deny"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let allow = item["allow"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        if !seen.insert(key) || deny & allow != 0 {
            return Err(ScopeDenyReason::OverwriteInvalid);
        }
        if allow & ADMIN != 0 {
            return Err(ScopeDenyReason::AdminOverwrite);
        }
        let target_type = item["type"]
            .as_u64()
            .ok_or(ScopeDenyReason::OverwriteInvalid)?;
        let layer = match target_type {
            0 if key == guild => 0,
            0 if roles.contains_key(&key) => {
                if allow & VIEW != 0 {
                    let is_allowed_managed = bot_roles.values().any(|r| *r == key);
                    if !is_allowed_managed {
                        return Err(ScopeDenyReason::ExtraOverwrite {
                            target_id: key,
                            target_type,
                        });
                    }
                    if self_bot_role == Some(key) && !assigned.contains(&key) {
                        return Err(ScopeDenyReason::ExtraOverwrite {
                            target_id: key,
                            target_type,
                        });
                    }
                }
                if !assigned.contains(&key) {
                    continue;
                }
                1
            }
            1 if key == owner => continue,
            1 if key == self_bot => 2,
            1 if allowed_bots.contains(&key) => continue,
            _ => {
                return Err(ScopeDenyReason::ExtraOverwrite {
                    target_id: key,
                    target_type,
                });
            }
        };
        layers[layer].0 |= deny;
        layers[layer].1 |= allow;
    }
    if layers[0].0 & VIEW == 0 {
        return Err(ScopeDenyReason::MissingEveryoneDeny);
    }
    let has_pinned_admin = permissions & ADMIN != 0;
    for (deny, allow) in layers {
        permissions = (permissions & !deny) | allow;
    }
    if (permissions & ACCESS == ACCESS) || has_pinned_admin {
        Ok(json!({
            "guild": guild.to_string(),
            "id": channel.to_string(),
            "kind": 0,
            "private": true,
            "collab": true,
            "allowed_bots": allowed_bots.iter().map(u64::to_string).collect::<Vec<_>>(),
            "permissions": permissions.to_string()
        }))
    } else {
        Err(ScopeDenyReason::InsufficientBotAccess)
    }
}

/// Verify an active, unlocked, non-invitable private collaboration thread (`type == 12`)
/// whose parent is a valid `private_collab_channel`, with no non-whitelisted
/// `MANAGE_THREADS` grant on the parent and an exact `{owner} ∪ allowed_bots` member set.
#[allow(clippy::too_many_arguments)]
pub fn private_collab_thread(
    guild: u64,
    parent_channel: u64,
    thread: u64,
    owner: u64,
    self_bot: u64,
    allowed_bots: &BTreeSet<u64>,
    server: &Value,
    member: &Value,
    parent_room: &Value,
    thread_room: &Value,
    thread_members: &[Value],
) -> Option<Value> {
    private_collab_thread_with_policy_diagnosed(
        guild,
        parent_channel,
        thread,
        owner,
        self_bot,
        allowed_bots,
        AudiencePolicy::strict(owner),
        server,
        member,
        parent_room,
        thread_room,
        thread_members,
    )
    .ok()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn private_collab_thread_with_policy_diagnosed(
    guild: u64,
    parent_channel: u64,
    thread: u64,
    owner: u64,
    self_bot: u64,
    allowed_bots: &BTreeSet<u64>,
    policy: AudiencePolicy<'_>,
    server: &Value,
    member: &Value,
    parent_room: &Value,
    thread_room: &Value,
    thread_members: &[Value],
) -> Result<Value, ScopeDenyReason> {
    if thread == 0
        || thread == guild
        || thread == parent_channel
        || thread == owner
        || thread == policy.guild_owner
        || allowed_bots.contains(&thread)
    {
        return Err(ScopeDenyReason::InvalidInputs);
    }
    private_collab_channel_with_policy_diagnosed(
        guild,
        parent_channel,
        owner,
        self_bot,
        allowed_bots,
        policy,
        server,
        member,
        parent_room,
    )?;

    // Reject any non-whitelisted role carrying MANAGE_THREADS on guild or parent overwrites.
    // Verified pinned managed admin-bot roles may carry MANAGE_THREADS on the guild role table,
    // but parent channel overwrites still admit only `allowed_bots` managed roles.
    let mut allowed_managed_roles = BTreeSet::new();
    let mut seen_pinned_manage_bots = BTreeSet::new();
    let server_roles = server["roles"]
        .as_array()
        .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
    for role in server_roles {
        let key = id(&role["id"]).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        let bits = role["permissions"]
            .as_str()
            .and_then(decimal::<u64>)
            .ok_or(ScopeDenyReason::RoleStructureInvalid)?;
        if let Some(tag) = role["tags"].get("bot_id") {
            let tag_bot = id(tag).ok_or(ScopeDenyReason::RoleStructureInvalid)?;
            if allowed_bots.contains(&tag_bot) {
                if key == guild || role["managed"] != true {
                    return Err(ScopeDenyReason::RoleStructureInvalid);
                }
                allowed_managed_roles.insert(key);
                continue;
            }
        }
        if bits & MANAGE_THREADS != 0 {
            if verify_pinned_admin_role(
                guild,
                key,
                role,
                policy.trusted_admin_bots,
                &mut seen_pinned_manage_bots,
            )
            .is_err()
            {
                return Err(ScopeDenyReason::UnpinnedManageThreadsRole { role_id: key });
            }
            continue;
        }
    }
    let parent_overwrites = parent_room["permission_overwrites"]
        .as_array()
        .ok_or(ScopeDenyReason::OverwriteInvalid)?;
    for item in parent_overwrites {
        if item["type"].as_u64() == Some(0) {
            let key = id(&item["id"]).ok_or(ScopeDenyReason::OverwriteInvalid)?;
            let allow = item["allow"]
                .as_str()
                .and_then(decimal::<u64>)
                .ok_or(ScopeDenyReason::OverwriteInvalid)?;
            if allow & MANAGE_THREADS != 0 && !allowed_managed_roles.contains(&key) {
                return Err(ScopeDenyReason::ManageThreadsOverwrite { role_id: key });
            }
        }
    }

    let meta = thread_room
        .get("thread_metadata")
        .ok_or(ScopeDenyReason::ThreadMetadataOrMembersInvalid)?;
    if id(&thread_room["id"]) != Some(thread)
        || id(&thread_room["guild_id"]) != Some(guild)
        || id(&thread_room["parent_id"]) != Some(parent_channel)
        || thread_room["type"].as_u64() != Some(12)
        || meta["archived"] != false
        || meta["locked"] != false
        || meta["invitable"] != false
    {
        return Err(ScopeDenyReason::ThreadMetadataOrMembersInvalid);
    }

    let mut seen_members = BTreeSet::new();
    for entry in thread_members {
        let uid = id(&entry["user_id"]).ok_or(ScopeDenyReason::ThreadMetadataOrMembersInvalid)?;
        if !seen_members.insert(uid) || (uid != owner && !allowed_bots.contains(&uid)) {
            return Err(ScopeDenyReason::ThreadMetadataOrMembersInvalid);
        }
    }
    if !seen_members.contains(&owner) || !seen_members.contains(&self_bot) {
        return Err(ScopeDenyReason::ThreadMetadataOrMembersInvalid);
    }

    Ok(json!({
        "guild": guild.to_string(),
        "parent_id": parent_channel.to_string(),
        "id": thread.to_string(),
        "kind": 12,
        "private": true,
        "collab": true,
        "invitable": false,
        "members": seen_members.iter().map(u64::to_string).collect::<Vec<_>>()
    }))
}

#[cfg(test)]
pub(super) fn fixture(guild: u64, channel: u64, owner: u64, bot: u64) -> [Value; 3] {
    let (guild, channel, owner, bot) = (
        guild.to_string(),
        channel.to_string(),
        owner.to_string(),
        bot.to_string(),
    );
    [
        json!({"id":guild,"owner_id":owner,"roles":[{"id":guild,"permissions":ACCESS.to_string()}]}),
        json!({"user":{"id":bot,"bot":true},"roles":[]}),
        json!({"id":channel,"guild_id":guild,"type":0,"permission_overwrites":[
            {"id":guild,"type":0,"deny":"1024","allow":"0"},
            {"id":bot,"type":1,"allow":"1024","deny":"0"}
        ]}),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn project(data: &[Value; 3]) -> Option<Value> {
        channel(11, 22, 33, 44, &data[0], &data[1], &data[2])
    }

    #[test]
    fn only_the_pinned_private_root_is_admitted() {
        let good = fixture(11, 22, 33, 44);
        assert_eq!(
            project(&good),
            Some(json!({
                "guild":"11","id":"22","kind":0,"private":true,"permissions":"68608"
            }))
        );
        for (which, path, value) in [
            (0, "/id", json!("99")),
            (0, "/owner_id", json!("99")),
            (0, "/roles/0/id", json!("12")),
            (0, "/roles/0/permissions", json!(68608)),
            (0, "/roles/0/permissions", json!("18446744073709551616")),
            (1, "/user/id", json!("99")),
            (1, "/user/bot", json!(false)),
            (1, "/roles", json!(["99"])),
            (1, "/roles", json!(["11"])),
            (2, "/type", json!(12)),
            (2, "/guild_id", json!("99")),
            (2, "/id", json!("99")),
            (2, "/permission_overwrites/0/deny", json!("0")),
            (2, "/permission_overwrites/1/type", json!("1")),
            (2, "/permission_overwrites/1/type", json!(0)),
            (2, "/permission_overwrites/1/id", json!("044")),
            (2, "/permission_overwrites/1/deny", json!("1024")),
            (2, "/permission_overwrites/1/deny", json!("65536")),
        ] {
            let mut data = good.clone();
            *data[which].pointer_mut(path).unwrap() = value;
            assert!(project(&data).is_none(), "{path}");
        }
    }

    #[test]
    fn effective_access_does_not_prove_privacy() {
        let mut good = fixture(11, 22, 33, 44);
        good[0]["roles"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"55","permissions":"0"}));
        for extra in [
            json!({"id":"66","type":1,"allow":"1024","deny":"0"}),
            json!({"id":"55","type":0,"allow":"1024","deny":"0"}),
            json!({"id":"99","type":0,"allow":"0","deny":"1024"}),
            json!({"id":"44","type":1,"allow":"0","deny":"0"}),
        ] {
            let mut data = good.clone();
            data[2]["permission_overwrites"]
                .as_array_mut()
                .unwrap()
                .push(extra);
            assert!(project(&data).is_none());
        }
        good[0]["roles"][1]["permissions"] = json!("8");
        assert!(project(&good).is_none());
    }

    #[test]
    fn managed_bot_grant_and_overwrite_order_preserve_high_bits() {
        let mut data = fixture(11, 22, 33, 44);
        let high = 1u64 << 46;
        data[0]["roles"] = json!([
            {"id":"11","permissions":"0"},
            {"id":"55","permissions":high.to_string(),"managed":true,"tags":{"bot_id":"44"}},
            {"id":"66","permissions":"0"}
        ]);
        data[1]["roles"] = json!(["55", "66"]);
        data[2]["permission_overwrites"] = json!([
            {"id":"44","type":1,"allow":"65536","deny":"0"},
            {"id":"55","type":0,"allow":"3072","deny":"0"},
            {"id":"66","type":0,"allow":"0","deny":"67584"},
            {"id":"11","type":0,"allow":"0","deny":"1024"}
        ]);
        assert_eq!(
            project(&data).unwrap()["permissions"],
            json!((high | ACCESS).to_string())
        );
        for (index, path, value) in [
            (0, "/roles/1/managed", json!(false)),
            (0, "/roles/1/tags/bot_id", json!("88")),
            (0, "/roles/2/id", json!("55")),
            (1, "/roles", json!(["55", "55"])),
            (2, "/permission_overwrites/0/deny", json!("2048")),
        ] {
            let mut changed = data.clone();
            *changed[index].pointer_mut(path).unwrap() = value;
            assert!(project(&changed).is_none(), "{path}");
        }
    }

    #[test]
    fn private_collab_channel_admits_only_whitelisted_bots() {
        let bots = BTreeSet::from([44, 55]);
        let server = json!({
            "id": "11",
            "owner_id": "33",
            "roles": [{"id": "11", "permissions": ACCESS.to_string()}]
        });
        let member = json!({"user": {"id": "44", "bot": true}, "roles": []});
        let room = json!({
            "id": "22",
            "guild_id": "11",
            "type": 0,
            "permission_overwrites": [
                {"id": "11", "type": 0, "deny": "1024", "allow": "0"},
                {"id": "33", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "44", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "55", "type": 1, "allow": "1024", "deny": "0"}
            ]
        });
        let ok = private_collab_channel(11, 22, 33, 44, &bots, &server, &member, &room).unwrap();
        assert_eq!(ok["collab"], true);
        assert_eq!(ok["allowed_bots"], json!(["44", "55"]));

        // Fewer than 2 bots rejected.
        let single = BTreeSet::from([44]);
        assert!(private_collab_channel(11, 22, 33, 44, &single, &server, &member, &room).is_none());

        // Second human or unknown bot overwrite rejected.
        let mut extra_user = room.clone();
        extra_user["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "77", "type": 1, "allow": "1024", "deny": "0"}));
        assert!(
            private_collab_channel(11, 22, 33, 44, &bots, &server, &member, &extra_user).is_none()
        );

        // Admin role anywhere in guild rejected.
        let mut admin_server = server.clone();
        admin_server["roles"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "88", "permissions": ADMIN.to_string()}));
        assert!(
            private_collab_channel(11, 22, 33, 44, &bots, &admin_server, &member, &room).is_none()
        );

        // @everyone without VIEW deny rejected.
        let mut open_room = room;
        open_room["permission_overwrites"][0]["deny"] = json!("0");
        assert!(
            private_collab_channel(11, 22, 33, 44, &bots, &server, &member, &open_room).is_none()
        );
    }

    #[test]
    fn private_collab_thread_blocks_invitable_archive_and_manage_threads() {
        let bots = BTreeSet::from([44, 55]);
        let server = json!({
            "id": "11",
            "owner_id": "33",
            "roles": [
                {"id": "11", "permissions": ACCESS.to_string()},
                {"id": "90", "permissions": "0"}
            ]
        });
        let member = json!({"user": {"id": "44", "bot": true}, "roles": []});
        let parent_room = json!({
            "id": "22",
            "guild_id": "11",
            "type": 0,
            "permission_overwrites": [
                {"id": "11", "type": 0, "deny": "1024", "allow": "0"},
                {"id": "44", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "55", "type": 1, "allow": "1024", "deny": "0"}
            ]
        });
        let thread_room = json!({
            "id": "66",
            "guild_id": "11",
            "parent_id": "22",
            "type": 12,
            "thread_metadata": {"archived": false, "locked": false, "invitable": false}
        });
        let members = vec![
            json!({"user_id": "33"}),
            json!({"user_id": "44"}),
            json!({"user_id": "55"}),
        ];
        assert!(
            private_collab_thread(
                11,
                22,
                66,
                33,
                44,
                &bots,
                &server,
                &member,
                &parent_room,
                &thread_room,
                &members
            )
            .is_some()
        );

        for bad_meta in [
            json!({"archived": true, "locked": false, "invitable": false}),
            json!({"archived": false, "locked": true, "invitable": false}),
            json!({"archived": false, "locked": false, "invitable": true}),
        ] {
            let mut tr = thread_room.clone();
            tr["thread_metadata"] = bad_meta;
            assert!(
                private_collab_thread(
                    11,
                    22,
                    66,
                    33,
                    44,
                    &bots,
                    &server,
                    &member,
                    &parent_room,
                    &tr,
                    &members
                )
                .is_none()
            );
        }

        // Extra member rejected.
        let mut extra_members = members.clone();
        extra_members.push(json!({"user_id": "77"}));
        assert!(
            private_collab_thread(
                11,
                22,
                66,
                33,
                44,
                &bots,
                &server,
                &member,
                &parent_room,
                &thread_room,
                &extra_members
            )
            .is_none()
        );

        // Non-whitelisted role with MANAGE_THREADS rejected.
        let mut mt_server = server;
        mt_server["roles"][1]["permissions"] = json!(MANAGE_THREADS.to_string());
        assert!(
            private_collab_thread(
                11,
                22,
                66,
                33,
                44,
                &bots,
                &mt_server,
                &member,
                &parent_room,
                &thread_room,
                &members
            )
            .is_none()
        );
    }

    #[test]
    fn shared_guild_owner_anchors_server_only_and_keeps_overwrites_strict() {
        let mut data = fixture(11, 22, 33, 44);
        // server.owner_id is 99 (guild_owner), while route owner is 33.
        data[0]["owner_id"] = json!("99");
        // Default single-owner check rejects server.owner_id != owner.
        assert!(channel(11, 22, 33, 44, &data[0], &data[1], &data[2]).is_none());
        // With guild_owner = 99 and overwrites containing only @everyone deny + bot, succeeds.
        assert!(
            channel_with_guild_owner(11, 22, 33, 99, 44, &data[0], &data[1], &data[2]).is_some()
        );
        // Allowing route owner 33 explicitly in overwrites also succeeds.
        let mut with_owner = data.clone();
        with_owner[2]["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "33", "type": 1, "allow": "1024", "deny": "0"}));
        assert!(
            channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &with_owner[0],
                &with_owner[1],
                &with_owner[2]
            )
            .is_some()
        );
        // Mismatched server.owner_id (even when equal to route owner 33!) is rejected.
        let mut owner_as_server = data.clone();
        owner_as_server[0]["owner_id"] = json!("33");
        assert!(
            channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &owner_as_server[0],
                &owner_as_server[1],
                &owner_as_server[2]
            )
            .is_none()
        );
        // Placing guild_owner (99) or any extra human/role into overwrites fails closed.
        for extra in [
            json!({"id": "99", "type": 1, "allow": "1024", "deny": "0"}),
            json!({"id": "77", "type": 1, "allow": "1024", "deny": "0"}),
        ] {
            let mut bad = data.clone();
            bad[2]["permission_overwrites"]
                .as_array_mut()
                .unwrap()
                .push(extra);
            assert!(
                channel_with_guild_owner(11, 22, 33, 99, 44, &bad[0], &bad[1], &bad[2]).is_none()
            );
        }
        // Admin role anywhere in guild and missing @everyone VIEW deny still fail closed.
        let mut admin_srv = data.clone();
        admin_srv[0]["roles"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "88", "permissions": ADMIN.to_string()}));
        assert!(
            channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &admin_srv[0],
                &admin_srv[1],
                &admin_srv[2]
            )
            .is_none()
        );
        let mut open_room = data;
        open_room[2]["permission_overwrites"][0]["deny"] = json!("0");
        assert!(
            channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &open_room[0],
                &open_room[1],
                &open_room[2]
            )
            .is_none()
        );

        // private_collab_channel_with_guild_owner honors guild_owner and rejects overwrites/mismatch.
        let bots = BTreeSet::from([44, 55]);
        let collab_srv = json!({
            "id": "11",
            "owner_id": "99",
            "roles": [{"id": "11", "permissions": ACCESS.to_string()}]
        });
        let member = json!({"user": {"id": "44", "bot": true}, "roles": []});
        let collab_room = json!({
            "id": "22",
            "guild_id": "11",
            "type": 0,
            "permission_overwrites": [
                {"id": "11", "type": 0, "deny": "1024", "allow": "0"},
                {"id": "33", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "44", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "55", "type": 1, "allow": "1024", "deny": "0"}
            ]
        });
        assert!(
            private_collab_channel(11, 22, 33, 44, &bots, &collab_srv, &member, &collab_room)
                .is_none()
        );
        assert!(
            private_collab_channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &bots,
                &collab_srv,
                &member,
                &collab_room
            )
            .is_some()
        );
        let mut collab_bad_srv = collab_srv.clone();
        collab_bad_srv["owner_id"] = json!("33");
        assert!(
            private_collab_channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &bots,
                &collab_bad_srv,
                &member,
                &collab_room
            )
            .is_none()
        );
        let mut collab_extra = collab_room;
        collab_extra["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "99", "type": 1, "allow": "1024", "deny": "0"}));
        assert!(
            private_collab_channel_with_guild_owner(
                11,
                22,
                33,
                99,
                44,
                &bots,
                &collab_srv,
                &member,
                &collab_extra
            )
            .is_none()
        );
    }

    #[test]
    fn trusted_admin_bots_enforces_six_invariants_and_three_pitfalls() {
        let pinned_one = BTreeSet::from([88]);
        let pinned_two = BTreeSet::from([88, 99]);
        let policy_one = AudiencePolicy {
            guild_owner: 33,
            trusted_admin_bots: &pinned_one,
            allowed_delegates: &EMPTY_ADMIN_BOTS,
        };
        let policy_two = AudiencePolicy {
            guild_owner: 33,
            trusted_admin_bots: &pinned_two,
            allowed_delegates: &EMPTY_ADMIN_BOTS,
        };

        // Default empty policy rejects any ADMIN role with UnpinnedAdminRole.
        let mut data = fixture(11, 22, 33, 44);
        data[0]["roles"].as_array_mut().unwrap().push(json!({
            "id": "501",
            "permissions": ADMIN.to_string(),
            "managed": true,
            "tags": {"bot_id": "88"}
        }));
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                AudiencePolicy::strict(33),
                &data[0],
                &data[1],
                &data[2]
            )
            .unwrap_err(),
            ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: true,
                bot_id: Some(88),
            }
        );

        // One pinned managed ADMIN bot passes for another bot's PrivateSolo.
        assert!(
            channel_with_policy_diagnosed(11, 22, 33, 44, policy_one, &data[0], &data[1], &data[2])
                .is_ok()
        );

        // Two pinned managed ADMIN bots pass.
        let mut two_srv = data[0].clone();
        two_srv["roles"].as_array_mut().unwrap().push(json!({
            "id": "502",
            "permissions": (ADMIN | MANAGE_THREADS).to_string(),
            "managed": true,
            "tags": {"bot_id": "99"}
        }));
        assert!(
            channel_with_policy_diagnosed(11, 22, 33, 44, policy_two, &two_srv, &data[1], &data[2])
                .is_ok()
        );

        // Admin bot's own PrivateSolo passes with only ADMIN role + @everyone deny VIEW (no explicit bot overwrite).
        let self_member = json!({"user": {"id": "88", "bot": true}, "roles": ["501"]});
        let self_room = json!({
            "id": "22",
            "guild_id": "11",
            "type": 0,
            "permission_overwrites": [{"id": "11", "type": 0, "deny": "1024", "allow": "0"}]
        });
        assert!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                88,
                policy_one,
                &data[0],
                &self_member,
                &self_room
            )
            .is_ok()
        );

        // Missing @everyone deny VIEW fails closed even for pinned admin bot's own channel.
        let mut no_deny_room = self_room.clone();
        no_deny_room["permission_overwrites"][0]["deny"] = json!("0");
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                88,
                policy_one,
                &data[0],
                &self_member,
                &no_deny_room
            )
            .unwrap_err(),
            ScopeDenyReason::MissingEveryoneDeny
        );

        // Unpinned human custom ADMIN role fails closed.
        let mut human_admin = data.clone();
        human_admin[0]["roles"].as_array_mut().unwrap().push(json!({
            "id": "600",
            "permissions": ADMIN.to_string(),
            "managed": false
        }));
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_one,
                &human_admin[0],
                &human_admin[1],
                &human_admin[2]
            )
            .unwrap_err(),
            ScopeDenyReason::UnpinnedAdminRole {
                role_id: 600,
                managed: false,
                bot_id: None,
            }
        );

        // Unpinned second managed bot with ADMIN fails closed.
        assert_eq!(
            channel_with_policy_diagnosed(11, 22, 33, 44, policy_one, &two_srv, &data[1], &data[2])
                .unwrap_err(),
            ScopeDenyReason::UnpinnedAdminRole {
                role_id: 502,
                managed: true,
                bot_id: Some(99),
            }
        );

        // Spoofed tags.bot_id matching whitelist with managed=false fails closed.
        let mut spoofed = data.clone();
        spoofed[0]["roles"][1]["managed"] = json!(false);
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_one,
                &spoofed[0],
                &spoofed[1],
                &spoofed[2]
            )
            .unwrap_err(),
            ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: false,
                bot_id: Some(88),
            }
        );

        // @everyone carrying ADMIN fails closed.
        let mut everyone_admin = data.clone();
        everyone_admin[0]["roles"][0]["permissions"] = json!((ACCESS | ADMIN).to_string());
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_one,
                &everyone_admin[0],
                &everyone_admin[1],
                &everyone_admin[2]
            )
            .unwrap_err(),
            ScopeDenyReason::UnpinnedAdminRole {
                role_id: 11,
                managed: false,
                bot_id: None,
            }
        );

        // Forbidden non-bot managed tag keys on pinned role fail closed.
        for bad_key in FORBIDDEN_ADMIN_TAG_KEYS {
            let mut tagged = data.clone();
            tagged[0]["roles"][1]["tags"][bad_key] = json!("123");
            assert_eq!(
                channel_with_policy_diagnosed(
                    11, 22, 33, 44, policy_one, &tagged[0], &tagged[1], &tagged[2]
                )
                .unwrap_err(),
                ScopeDenyReason::UnpinnedAdminRole {
                    role_id: 501,
                    managed: true,
                    bot_id: Some(88),
                },
                "{bad_key}"
            );
        }

        // Duplicate managed ADMIN role for same bot_id fails closed.
        let mut dup_srv = data[0].clone();
        dup_srv["roles"].as_array_mut().unwrap().push(json!({
            "id": "503",
            "permissions": ADMIN.to_string(),
            "managed": true,
            "tags": {"bot_id": "88"}
        }));
        assert_eq!(
            channel_with_policy_diagnosed(11, 22, 33, 44, policy_one, &dup_srv, &data[1], &data[2])
                .unwrap_err(),
            ScopeDenyReason::DuplicatePinnedAdminRole {
                role_id: 503,
                bot_id: 88,
            }
        );

        // Anomalous payload assigning Bot 88's managed ADMIN role to Bot 44 fails closed.
        let mut stolen_role = data[1].clone();
        stolen_role["roles"] = json!(["501"]);
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_one,
                &data[0],
                &stolen_role,
                &data[2]
            )
            .unwrap_err(),
            ScopeDenyReason::MemberRoleInvalid
        );

        // Channel overwrite granting ADMIN fails closed unconditionally.
        let mut ow_admin = data[2].clone();
        ow_admin["permission_overwrites"][1]["allow"] = json!((ACCESS | ADMIN).to_string());
        assert_eq!(
            channel_with_policy_diagnosed(
                11, 22, 33, 44, policy_one, &data[0], &data[1], &ow_admin
            )
            .unwrap_err(),
            ScopeDenyReason::AdminOverwrite
        );

        // Placing pinned admin bot's managed role in another bot's PrivateSolo VIEW overwrite fails closed.
        let mut extra_view = data[2].clone();
        extra_view["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "501", "type": 0, "allow": "1024", "deny": "0"}));
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_one,
                &data[0],
                &data[1],
                &extra_view
            )
            .unwrap_err(),
            ScopeDenyReason::ExtraOverwrite {
                target_id: 501,
                target_type: 0,
            }
        );

        // PrivateCollab and PrivateCollabThread succeed with distinct guild_owner and pinned ADMIN|MANAGE_THREADS bot.
        let collab_bots = BTreeSet::from([44, 55]);
        let collab_policy = AudiencePolicy {
            guild_owner: 77,
            trusted_admin_bots: &pinned_one,
            allowed_delegates: &EMPTY_ADMIN_BOTS,
        };
        let collab_srv = json!({
            "id": "11",
            "owner_id": "77",
            "roles": [
                {"id": "11", "permissions": ACCESS.to_string()},
                {
                    "id": "501",
                    "permissions": (ADMIN | MANAGE_THREADS).to_string(),
                    "managed": true,
                    "tags": {"bot_id": "88"}
                }
            ]
        });
        let collab_member = json!({"user": {"id": "44", "bot": true}, "roles": []});
        let parent_room = json!({
            "id": "22",
            "guild_id": "11",
            "type": 0,
            "permission_overwrites": [
                {"id": "11", "type": 0, "deny": "1024", "allow": "0"},
                {"id": "44", "type": 1, "allow": "1024", "deny": "0"},
                {"id": "55", "type": 1, "allow": "1024", "deny": "0"}
            ]
        });
        let thread_room = json!({
            "id": "66",
            "guild_id": "11",
            "parent_id": "22",
            "type": 12,
            "thread_metadata": {"archived": false, "locked": false, "invitable": false}
        });
        let thread_members = vec![
            json!({"user_id": "33"}),
            json!({"user_id": "44"}),
            json!({"user_id": "55"}),
        ];
        assert!(
            private_collab_channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                &collab_bots,
                collab_policy,
                &collab_srv,
                &collab_member,
                &parent_room
            )
            .is_ok()
        );
        assert!(
            private_collab_thread_with_policy_diagnosed(
                11,
                22,
                66,
                33,
                44,
                &collab_bots,
                collab_policy,
                &collab_srv,
                &collab_member,
                &parent_room,
                &thread_room,
                &thread_members
            )
            .is_ok()
        );

        // Unpinned guild MANAGE_THREADS role fails closed.
        let mut bad_mt_srv = collab_srv.clone();
        bad_mt_srv["roles"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "700", "permissions": MANAGE_THREADS.to_string()}));
        assert_eq!(
            private_collab_thread_with_policy_diagnosed(
                11,
                22,
                66,
                33,
                44,
                &collab_bots,
                collab_policy,
                &bad_mt_srv,
                &collab_member,
                &parent_room,
                &thread_room,
                &thread_members
            )
            .unwrap_err(),
            ScopeDenyReason::UnpinnedManageThreadsRole { role_id: 700 }
        );

        // Pinned admin role placed in parent channel permission_overwrites with MANAGE_THREADS fails closed.
        let mut bad_parent = parent_room;
        bad_parent["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(
                json!({"id": "501", "type": 0, "allow": MANAGE_THREADS.to_string(), "deny": "0"}),
            );
        assert_eq!(
            private_collab_thread_with_policy_diagnosed(
                11,
                22,
                66,
                33,
                44,
                &collab_bots,
                collab_policy,
                &collab_srv,
                &collab_member,
                &bad_parent,
                &thread_room,
                &thread_members
            )
            .unwrap_err(),
            ScopeDenyReason::ManageThreadsOverwrite { role_id: 501 }
        );
    }

    #[test]
    fn allowed_delegates_permits_only_declared_member_overwrite_and_blocks_admin() {
        let delegates = BTreeSet::from([77]);
        let policy_with_delegate = AudiencePolicy {
            guild_owner: 33,
            trusted_admin_bots: &EMPTY_ADMIN_BOTS,
            allowed_delegates: &delegates,
        };
        let mut data = fixture(11, 22, 33, 44);
        data[2]["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "77", "type": 1, "allow": ACCESS.to_string(), "deny": "0"}));

        // Strict policy without delegate rejects extra member overwrite.
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                AudiencePolicy::strict(33),
                &data[0],
                &data[1],
                &data[2]
            )
            .unwrap_err(),
            ScopeDenyReason::ExtraOverwrite {
                target_id: 77,
                target_type: 1
            }
        );

        // Policy declaring delegate 77 succeeds.
        assert!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_with_delegate,
                &data[0],
                &data[1],
                &data[2]
            )
            .is_ok()
        );

        // Undeclared extra human 78 still fails closed.
        let mut extra = data.clone();
        extra[2]["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "78", "type": 1, "allow": VIEW.to_string(), "deny": "0"}));
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_with_delegate,
                &extra[0],
                &extra[1],
                &extra[2]
            )
            .unwrap_err(),
            ScopeDenyReason::ExtraOverwrite {
                target_id: 78,
                target_type: 1
            }
        );

        // Delegate overwrite granting ADMIN still fails closed.
        let mut bad_admin = fixture(11, 22, 33, 44);
        bad_admin[2]["permission_overwrites"]
            .as_array_mut()
            .unwrap()
            .push(
                json!({"id": "77", "type": 1, "allow": (ACCESS | ADMIN).to_string(), "deny": "0"}),
            );
        assert_eq!(
            channel_with_policy_diagnosed(
                11,
                22,
                33,
                44,
                policy_with_delegate,
                &bad_admin[0],
                &bad_admin[1],
                &bad_admin[2]
            )
            .unwrap_err(),
            ScopeDenyReason::AdminOverwrite
        );
    }
}
