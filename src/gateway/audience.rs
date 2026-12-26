//! Project fresh Discord guild, bot membership and channel responses into
//! the private root proof. Do not infer the audience from bot access alone.
use crate::discord_projection::decimal;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const ADMIN: u64 = 1 << 3;
const VIEW: u64 = 1 << 10;
const ACCESS: u64 = VIEW | (1 << 11) | (1 << 16);
const MANAGE_THREADS: u64 = 1 << 34;

fn id(value: &Value) -> Option<u64> {
    decimal::<u64>(value.as_str()?).filter(|n| *n != 0)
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
    let pins = BTreeSet::from([guild, channel, owner, bot]);
    if pins.len() != 4
        || pins.contains(&0)
        || guild_owner == 0
        || guild_owner == guild
        || guild_owner == channel
        || guild_owner == bot
        || id(&server["id"])? != guild
        || id(&server["owner_id"])? != guild_owner
        || server.get("unavailable").is_some_and(|v| v != false)
        || id(&room["guild_id"])? != guild
        || id(&room["id"])? != channel
        || room["type"].as_u64()? != 0
        || id(&member["user"]["id"])? != bot
        || member["user"]["bot"] != true
        || member.get("pending").is_some_and(|v| v != false)
        || !member["communication_disabled_until"].is_null()
    {
        return None;
    }

    // Any administrator bypasses channel privacy, even if the caller's
    // bot isn't assigned that role. Only its own managed role can grant view.
    let mut roles = BTreeMap::new();
    let mut bot_role = None;
    for role in server["roles"].as_array()? {
        let key = id(&role["id"])?;
        let bits = decimal::<u64>(role["permissions"].as_str()?)?;
        if (key != guild && (pins.contains(&key) || key == guild_owner))
            || bits & ADMIN != 0
            || roles.insert(key, bits).is_some()
        {
            return None;
        }
        if let Some(tag) = role["tags"].get("bot_id")
            && id(tag)? == bot
        {
            if key == guild || role["managed"] != true || bot_role.is_some() {
                return None;
            }
            bot_role = Some(key);
        }
    }
    let mut permissions = *roles.get(&guild)?;
    let mut assigned = BTreeSet::new();
    for item in member["roles"].as_array()? {
        let key = id(item)?;
        if key == guild || !assigned.insert(key) {
            return None;
        }
        permissions |= roles.get(&key)?;
    }

    // Apply @everyone first, aggregate assigned roles (allow wins across
    // roles), then apply the bot member overwrite, regardless of wire order.
    let mut seen = BTreeSet::new();
    let mut layers = [(0u64, 0u64); 3];
    for item in room["permission_overwrites"].as_array()? {
        let key = id(&item["id"])?;
        let deny = decimal::<u64>(item["deny"].as_str()?)?;
        let allow = decimal::<u64>(item["allow"].as_str()?)?;
        if !seen.insert(key) || deny & allow != 0 || allow & ADMIN != 0 {
            return None;
        }
        let layer = match item["type"].as_u64()? {
            0 if key == guild => 0,
            0 if roles.contains_key(&key) => {
                if allow & VIEW != 0 && (bot_role != Some(key) || !assigned.contains(&key)) {
                    return None;
                }
                if !assigned.contains(&key) {
                    continue;
                }
                1
            }
            1 if key == owner => continue,
            1 if key == bot => 2,
            _ => return None,
        };
        layers[layer].0 |= deny;
        layers[layer].1 |= allow;
    }
    if layers[0].0 & VIEW == 0 {
        return None;
    }
    for (deny, allow) in layers {
        permissions = (permissions & !deny) | allow;
    }
    (permissions & ACCESS == ACCESS).then(|| {
        json!({
            "guild":guild.to_string(), "id":channel.to_string(),
            "kind":0, "private":true, "permissions":permissions.to_string()
        })
    })
}

/// Verify an authorized multi-bot private collaboration channel (`type == 0`).
/// Only `owner` and bots in `allowed_bots` (>= 2, containing `self_bot`) may
/// hold view grants; any admin role or extra human/bot overwrite fails closed.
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
        || id(&server["id"])? != guild
        || id(&server["owner_id"])? != guild_owner
        || server.get("unavailable").is_some_and(|v| v != false)
        || id(&room["guild_id"])? != guild
        || id(&room["id"])? != channel
        || room["type"].as_u64()? != 0
        || id(&member["user"]["id"])? != self_bot
        || member["user"]["bot"] != true
        || member.get("pending").is_some_and(|v| v != false)
        || !member["communication_disabled_until"].is_null()
    {
        return None;
    }

    let mut roles = BTreeMap::new();
    let mut bot_roles: BTreeMap<u64, u64> = BTreeMap::new();
    for role in server["roles"].as_array()? {
        let key = id(&role["id"])?;
        let bits = decimal::<u64>(role["permissions"].as_str()?)?;
        if (key != guild
            && (base_pins.contains(&key) || allowed_bots.contains(&key) || key == guild_owner))
            || bits & ADMIN != 0
            || roles.insert(key, bits).is_some()
        {
            return None;
        }
        if let Some(tag) = role["tags"].get("bot_id") {
            let tag_bot = id(tag)?;
            if allowed_bots.contains(&tag_bot) {
                if key == guild || role["managed"] != true || bot_roles.contains_key(&tag_bot) {
                    return None;
                }
                bot_roles.insert(tag_bot, key);
            }
        }
    }
    let self_bot_role = bot_roles.get(&self_bot).copied();
    let mut permissions = *roles.get(&guild)?;
    let mut assigned = BTreeSet::new();
    for item in member["roles"].as_array()? {
        let key = id(item)?;
        if key == guild || !assigned.insert(key) {
            return None;
        }
        permissions |= roles.get(&key)?;
    }

    let mut seen = BTreeSet::new();
    let mut layers = [(0u64, 0u64); 3];
    for item in room["permission_overwrites"].as_array()? {
        let key = id(&item["id"])?;
        let deny = decimal::<u64>(item["deny"].as_str()?)?;
        let allow = decimal::<u64>(item["allow"].as_str()?)?;
        if !seen.insert(key) || deny & allow != 0 || allow & ADMIN != 0 {
            return None;
        }
        let layer = match item["type"].as_u64()? {
            0 if key == guild => 0,
            0 if roles.contains_key(&key) => {
                if allow & VIEW != 0 {
                    let is_allowed_managed = bot_roles.values().any(|r| *r == key);
                    if !is_allowed_managed {
                        return None;
                    }
                    if self_bot_role == Some(key) && !assigned.contains(&key) {
                        return None;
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
            _ => return None,
        };
        layers[layer].0 |= deny;
        layers[layer].1 |= allow;
    }
    if layers[0].0 & VIEW == 0 {
        return None;
    }
    for (deny, allow) in layers {
        permissions = (permissions & !deny) | allow;
    }
    (permissions & ACCESS == ACCESS).then(|| {
        json!({
            "guild": guild.to_string(),
            "id": channel.to_string(),
            "kind": 0,
            "private": true,
            "collab": true,
            "allowed_bots": allowed_bots.iter().map(u64::to_string).collect::<Vec<_>>(),
            "permissions": permissions.to_string()
        })
    })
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
    if thread == 0
        || thread == guild
        || thread == parent_channel
        || thread == owner
        || allowed_bots.contains(&thread)
    {
        return None;
    }
    private_collab_channel(
        guild,
        parent_channel,
        owner,
        self_bot,
        allowed_bots,
        server,
        member,
        parent_room,
    )?;

    // Reject any non-whitelisted role carrying MANAGE_THREADS on guild or parent overwrites.
    let mut allowed_managed_roles = BTreeSet::new();
    for role in server["roles"].as_array()? {
        let key = id(&role["id"])?;
        if let Some(tag) = role["tags"].get("bot_id")
            && let Ok(tag_bot) = id(tag).ok_or(())
            && allowed_bots.contains(&tag_bot)
        {
            allowed_managed_roles.insert(key);
            continue;
        }
        let bits = decimal::<u64>(role["permissions"].as_str()?)?;
        if bits & MANAGE_THREADS != 0 {
            return None;
        }
    }
    for item in parent_room["permission_overwrites"].as_array()? {
        if item["type"].as_u64()? == 0 {
            let key = id(&item["id"])?;
            let allow = decimal::<u64>(item["allow"].as_str()?)?;
            if allow & MANAGE_THREADS != 0 && !allowed_managed_roles.contains(&key) {
                return None;
            }
        }
    }

    let meta = thread_room.get("thread_metadata")?;
    if id(&thread_room["id"])? != thread
        || id(&thread_room["guild_id"])? != guild
        || id(&thread_room["parent_id"])? != parent_channel
        || thread_room["type"].as_u64()? != 12
        || meta["archived"] != false
        || meta["locked"] != false
        || meta["invitable"] != false
    {
        return None;
    }

    let mut seen_members = BTreeSet::new();
    for entry in thread_members {
        let uid = id(&entry["user_id"])?;
        if !seen_members.insert(uid) {
            return None;
        }
        if uid != owner && !allowed_bots.contains(&uid) {
            return None;
        }
    }
    if !seen_members.contains(&owner) || !seen_members.contains(&self_bot) {
        return None;
    }

    Some(json!({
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
}
