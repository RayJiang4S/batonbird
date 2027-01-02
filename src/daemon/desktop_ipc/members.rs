use super::send::resolve_desktop_clone_target;
use super::{DesktopIpcContext, resolve_desktop_target_route};
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::RouteSurfaceSpec;
use crate::lane_runtime::Result;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::sync::Arc;

const MAX_MEMBERS_LOOKUP: usize = 32;
const MEMBER_LOOKUP_CONCURRENCY: usize = 4;

#[derive(Clone)]
struct MemberCandidate {
    uid: u64,
    is_owner: bool,
    is_delegate: bool,
    is_allowed_sender: bool,
    is_bot: bool,
    actor_key: Option<String>,
}

fn push_member_candidate(list: &mut Vec<MemberCandidate>, cand: MemberCandidate) {
    if cand.uid == 0 {
        return;
    }
    if let Some(existing) = list.iter_mut().find(|c| c.uid == cand.uid) {
        existing.is_owner |= cand.is_owner;
        existing.is_delegate |= cand.is_delegate;
        existing.is_allowed_sender |= cand.is_allowed_sender;
        existing.is_bot |= cand.is_bot;
        if existing.actor_key.is_none() {
            existing.actor_key = cand.actor_key;
        }
    } else {
        list.push(cand);
    }
}

fn resolve_members_target<'a>(
    ctx: &'a DesktopIpcContext,
    actor: &str,
    channel_arg: Option<&str>,
) -> Result<(
    &'a Arc<DiscordPreview>,
    CompiledRoute,
    Option<super::super::clone::CloneRecord>,
    &'static str,
)> {
    let trimmed_ch = channel_arg.map(str::trim).filter(|s| !s.is_empty());
    // 1. Active clone ID directly.
    if let Some(rec) = ctx.clones.get(actor)
        && rec.status == super::super::clone::CloneStatus::Active
    {
        if let Some(ch_raw) = trimmed_ch {
            let matches_clone = ch_raw
                .parse::<u64>()
                .map(|n| n == rec.thread_id)
                .unwrap_or_else(|_| ch_raw.eq_ignore_ascii_case(&rec.clone_id));
            if !matches_clone {
                return Err("route_not_found");
            }
        }
        let api = ctx
            .clients
            .get(&rec.owner_bot)
            .ok_or("desktop_bot_unknown")?;
        let synth = super::super::clone::synthesize_compiled_route(&ctx.daemon, &rec)
            .ok_or("route_not_found")?;
        return Ok((api, synth, Some(rec), "clone_thread"));
    }
    // 2. Desktop clone actor.
    if let Some((rec, owner_api, synth, _)) =
        resolve_desktop_clone_target(ctx, actor, trimmed_ch, None)
    {
        return Ok((owner_api, synth, Some(rec), "clone_thread"));
    }
    // 3. Configured bot actor (optionally targeting one of its active clones or routes).
    let api = ctx.clients.get(actor).ok_or("actor_not_found")?;
    if let Some(ch_raw) = trimmed_ch {
        let matched_clone = ctx.clones.list(Some(actor), false).into_iter().find(|c| {
            ch_raw
                .parse::<u64>()
                .map(|n| n == c.thread_id)
                .unwrap_or_else(|_| ch_raw.eq_ignore_ascii_case(&c.clone_id))
        });
        if let Some(rec) = matched_clone {
            let synth = super::super::clone::synthesize_compiled_route(&ctx.daemon, &rec)
                .ok_or("route_not_found")?;
            return Ok((api, synth, Some(rec), "clone_thread"));
        }
    }
    let route =
        resolve_desktop_target_route(&ctx.daemon, actor, trimmed_ch, None).map_err(|e| {
            if e == "ambiguous_channel" {
                e
            } else {
                "route_not_found"
            }
        })?;
    let surface_label = match route.spec.surface {
        RouteSurfaceSpec::PrivateSolo => "private_solo",
        RouteSurfaceSpec::SharedLocked { .. } => "shared_locked",
        RouteSurfaceSpec::PrivateCollab { .. } => "private_collab",
    };
    Ok((api, route.clone(), None, surface_label))
}

/// Read-only scoped member lookup (`batonbird members`, Scheme 1A).
/// Resolves route-authorized members via targeted `GET /guilds/{guild}/members/{uid}`
/// REST calls without requiring privileged `GUILD_MEMBERS` intent.
pub(super) fn handle_members(
    ctx: &DesktopIpcContext,
    actor: &str,
    channel_arg: Option<&str>,
    include_bots: bool,
    refresh: bool,
) -> Value {
    let actor = actor.trim();
    if actor.is_empty() {
        return json!({"ok": false, "error": "missing_actor"});
    }
    let (api, route, clone_rec, surface_label) =
        match resolve_members_target(ctx, actor, channel_arg) {
            Ok(v) => v,
            Err(e) => return json!({"ok": false, "error": e}),
        };
    let owner_uid = ctx.daemon.config.owner.get();
    let guild_id = ctx.daemon.config.guild.get();
    let self_bot_uid = route.bot.bot.get();
    let mut candidates: Vec<MemberCandidate> = Vec::new();
    match &clone_rec {
        Some(rec) => {
            push_member_candidate(
                &mut candidates,
                MemberCandidate {
                    uid: owner_uid,
                    is_owner: true,
                    is_delegate: false,
                    is_allowed_sender: true,
                    is_bot: false,
                    actor_key: None,
                },
            );
            if let Some(owner_solo) = ctx.daemon.routes.iter().find(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == rec.owner_bot
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            }) {
                for did in ctx.daemon.delegates_for_route(owner_solo) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: did,
                            is_owner: false,
                            is_delegate: true,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
            }
            if include_bots {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: self_bot_uid,
                        is_owner: false,
                        is_delegate: false,
                        is_allowed_sender: false,
                        is_bot: true,
                        actor_key: Some(rec.owner_bot.clone()),
                    },
                );
            }
        }
        None => match &route.spec.surface {
            RouteSurfaceSpec::PrivateSolo => {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: owner_uid,
                        is_owner: true,
                        is_delegate: false,
                        is_allowed_sender: true,
                        is_bot: false,
                        actor_key: None,
                    },
                );
                for did in ctx.daemon.delegates_for_route(&route) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: did,
                            is_owner: false,
                            is_delegate: true,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if include_bots {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: self_bot_uid,
                            is_owner: false,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: true,
                            actor_key: Some(route.bot.actor_key.clone()),
                        },
                    );
                }
            }
            RouteSurfaceSpec::SharedLocked {
                allowed_senders, ..
            } => {
                for sid in allowed_senders {
                    let uid = sid.get();
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid,
                            is_owner: uid == owner_uid,
                            is_delegate: false,
                            is_allowed_sender: true,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if !candidates.iter().any(|c| c.uid == owner_uid) {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: owner_uid,
                            is_owner: true,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: false,
                            actor_key: None,
                        },
                    );
                }
                if include_bots {
                    push_member_candidate(
                        &mut candidates,
                        MemberCandidate {
                            uid: self_bot_uid,
                            is_owner: false,
                            is_delegate: false,
                            is_allowed_sender: false,
                            is_bot: true,
                            actor_key: Some(route.bot.actor_key.clone()),
                        },
                    );
                }
            }
            RouteSurfaceSpec::PrivateCollab { .. } => {
                push_member_candidate(
                    &mut candidates,
                    MemberCandidate {
                        uid: owner_uid,
                        is_owner: true,
                        is_delegate: false,
                        is_allowed_sender: true,
                        is_bot: false,
                        actor_key: None,
                    },
                );
                if let Some(cr) = &route.collab {
                    for &bid in &cr.allowed_bots {
                        if bid == self_bot_uid && !include_bots {
                            continue;
                        }
                        let ak = ctx
                            .daemon
                            .bots
                            .values()
                            .find(|b| b.bot.get() == bid)
                            .map(|b| b.actor_key.clone())
                            .or_else(|| {
                                cr.peers
                                    .iter()
                                    .find(|(_, p)| p.transport_bot_id == bid)
                                    .map(|(k, _)| k.clone())
                            });
                        push_member_candidate(
                            &mut candidates,
                            MemberCandidate {
                                uid: bid,
                                is_owner: false,
                                is_delegate: false,
                                is_allowed_sender: true,
                                is_bot: true,
                                actor_key: ak,
                            },
                        );
                    }
                }
            }
        },
    }
    let truncated = candidates.len() > MAX_MEMBERS_LOOKUP;
    candidates.truncate(MAX_MEMBERS_LOOKUP);

    let mut members_out: Vec<Value> = Vec::with_capacity(candidates.len());
    let mut all_cached = !candidates.is_empty();
    let mut latest_epoch = 0i64;
    type MemberFetchOutcome =
        std::result::Result<(crate::preview::GuildMemberProfile, bool, i64), &'static str>;
    for chunk in candidates.chunks(MEMBER_LOOKUP_CONCURRENCY) {
        let results: Vec<(&MemberCandidate, MemberFetchOutcome)> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|cand| {
                    scope.spawn(move || {
                        (
                            cand,
                            api.fetch_guild_member_profile(guild_id, cand.uid, refresh),
                        )
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        for (cand, res) in results {
            match res {
                Ok((profile, from_cache, ep)) => {
                    all_cached &= from_cache;
                    latest_epoch = latest_epoch.max(ep);
                    let display = profile
                        .display_name()
                        .map(str::to_owned)
                        .or_else(|| cand.actor_key.clone())
                        .unwrap_or_else(|| cand.uid.to_string());
                    let mut obj = json!({
                        "uid": cand.uid.to_string(),
                        "mention": format!("<@{}>", cand.uid),
                        "username": profile.username,
                        "global_name": profile.global_name,
                        "server_nick": profile.server_nick,
                        "display_name": display,
                        "is_owner": cand.is_owner,
                        "is_delegate": cand.is_delegate,
                        "is_allowed_sender": cand.is_allowed_sender,
                        "is_bot": cand.is_bot || profile.is_bot,
                        "in_guild": profile.in_guild,
                    });
                    if let Some(ref ak) = cand.actor_key {
                        obj["actor_key"] = json!(ak);
                    }
                    members_out.push(obj);
                }
                Err(err @ ("member_lookup_denied" | "member_lookup_rate_limited")) => {
                    return json!({"ok": false, "error": err});
                }
                Err(_) => {
                    all_cached = false;
                    let mut obj = json!({
                        "uid": cand.uid.to_string(),
                        "mention": format!("<@{}>", cand.uid),
                        "username": Value::Null,
                        "global_name": Value::Null,
                        "server_nick": Value::Null,
                        "display_name": cand.actor_key.clone().unwrap_or_else(|| cand.uid.to_string()),
                        "is_owner": cand.is_owner,
                        "is_delegate": cand.is_delegate,
                        "is_allowed_sender": cand.is_allowed_sender,
                        "is_bot": cand.is_bot,
                        "in_guild": Value::Null,
                        "lookup_error": "transient",
                    });
                    if let Some(ref ak) = cand.actor_key {
                        obj["actor_key"] = json!(ak);
                    }
                    members_out.push(obj);
                }
            }
        }
    }
    if latest_epoch == 0 {
        latest_epoch = crate::live_trace::now_epoch_secs();
    }
    json!({
        "ok": true,
        "actor": actor,
        "lane_key": route.spec.lane_key,
        "channel_id": route.spec.channel.get().to_string(),
        "surface": surface_label,
        "trust_domain": route.spec.trust_domain,
        "source": "route_config+discord_member_rest",
        "cached": all_cached,
        "fetched_at_epoch": latest_epoch,
        "truncated": truncated,
        "members": members_out,
    })
}
