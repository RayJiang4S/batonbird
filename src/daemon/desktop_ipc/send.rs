use super::{DesktopIpcContext, resolve_desktop_target_route};
use crate::collab::OutboundDirective;
use crate::daemon_config::CompiledRoute;
use crate::daemon_config::DaemonRuntimeSpec;
use crate::daemon_config::RouteSurfaceSpec;
use crate::desktop_pull::DesktopHub;
use crate::desktop_pull::DesktopQueueItem;
use crate::discord::ReservedFollowup;
use crate::discord::ReservedHomeSegment;
use crate::discord::ReservedReply;
use crate::discord_projection::FLAG_SUPPRESS_EMBEDS;
use crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS;
use crate::discord_projection::SplitReplyError;
use crate::discord_projection::post_collab_with_flags;
use crate::discord_projection::post_followup_with_flags;
use crate::discord_projection::post_reply_with_mentions;
use crate::discord_projection::post_with_options;
use crate::discord_projection::split_reply_typed;
use crate::discord_projection::split_reply_typed_with_first_limit;
use crate::lane_runtime::MAX_USER_MENTIONS;
use crate::lane_runtime::Result;
use crate::lane_runtime::append_user_subtext_mentions;
use crate::lane_runtime::append_user_subtext_to_first_segment;
use crate::lane_runtime::dedup_mention_users;
use crate::lane_runtime::discord_jump_url;
use crate::lane_runtime::ensure_mention_prefix;
use crate::lane_runtime::extract_deterministic_summary;
use crate::lane_runtime::format_bridge_receipt;
use crate::lane_runtime::format_home_collab_header;
use crate::lane_runtime::leading_terminal_prefix;
use crate::lane_runtime::parse_collab_handoff;
use crate::lane_runtime::strip_peer_bot_mentions;
use crate::lane_runtime::users_subtext_mention;
use crate::lane_runtime::wire_text;
use crate::presentation::CodeAttachment;
use crate::presentation::RenderContext;
use crate::presentation::RenderEngine;
use crate::presentation::render_for_discord_delivery_with_options;
use crate::presentation::suppress_embeds_for_text;
use crate::preview::DiscordPreview;
use serde_json::Value;
use serde_json::json;
use std::num::NonZeroU64 as Id;
use std::sync::Arc;

pub(super) fn resolve_desktop_clone_target<'a>(
    ctx: &'a DesktopIpcContext,
    bot: &str,
    channel_arg: Option<&str>,
    in_flight: Option<&DesktopQueueItem>,
) -> Option<(
    super::super::clone::CloneRecord,
    &'a Arc<DiscordPreview>,
    CompiledRoute,
    Option<&'a CompiledRoute>,
)> {
    let candidates = ctx.clones.find_active_by_desktop_actor(bot);
    if candidates.is_empty() {
        return None;
    }
    let matched = if let Some(raw) = channel_arg.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(ch_num) = raw.parse::<u64>() {
            candidates.into_iter().find(|c| c.thread_id == ch_num)
        } else {
            candidates
                .into_iter()
                .find(|c| c.clone_id.eq_ignore_ascii_case(raw))
        }
    } else if let Some(item) = in_flight {
        candidates
            .into_iter()
            .find(|c| c.thread_id == item.channel || c.clone_id == item.lane_key)
    } else if !ctx.clients.contains_key(bot) && candidates.len() == 1 {
        candidates.into_iter().next()
    } else {
        None
    }?;
    let api = ctx.clients.get(&matched.owner_bot)?;
    let synth = super::super::clone::synthesize_compiled_route(&ctx.daemon, &matched)?;
    let owner_solo = ctx.daemon.routes.iter().find(|r| {
        r.spec.mode.is_live()
            && r.bot.actor_key == matched.owner_bot
            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
    });
    Some((matched, api, synth, owner_solo))
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) fn handle_desktop_send(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_opt: Option<u64>,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    let owner_uid = ctx.daemon.config.owner.get();
    let is_owner = mention_opt == Some(owner_uid);
    handle_desktop_send_ex(
        ctx,
        hub,
        bot,
        channel_arg,
        reply_to_arg,
        text_opt,
        react_opt,
        if is_owner { None } else { mention_opt },
        is_owner,
        false,
        silent_opt,
        plain,
        is_reply,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_desktop_send_ex(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_bot_opt: Option<u64>,
    mention_owner_opt: bool,
    badge_only: bool,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    handle_desktop_send_with_mentions(
        ctx,
        hub,
        bot,
        channel_arg,
        reply_to_arg,
        text_opt,
        react_opt,
        mention_bot_opt,
        &[],
        mention_owner_opt,
        badge_only,
        silent_opt,
        plain,
        is_reply,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_desktop_send_with_mentions(
    ctx: &DesktopIpcContext,
    hub: &DesktopHub,
    bot: &str,
    channel_arg: Option<&str>,
    reply_to_arg: Option<u64>,
    text_opt: Option<&str>,
    react_opt: Option<&str>,
    mention_bot_opt: Option<u64>,
    mention_users_opt: &[u64],
    mention_owner_opt: bool,
    badge_only: bool,
    silent_opt: bool,
    plain: bool,
    is_reply: bool,
) -> Result<Value> {
    let active_item = hub.in_flight(bot);
    let cached_item = reply_to_arg.and_then(|mid| hub.recent_item(bot, mid));
    let route_hint = is_reply
        .then_some(active_item.as_ref().or(cached_item.as_ref()))
        .flatten();
    let clone_target = resolve_desktop_clone_target(ctx, bot, channel_arg, route_hint);
    let (api, route_owned, scope_route_opt, clone_rec): (
        &Arc<DiscordPreview>,
        CompiledRoute,
        Option<&CompiledRoute>,
        Option<super::super::clone::CloneRecord>,
    ) = if let Some((rec, owner_api, synth_route, owner_solo)) = clone_target {
        let scope_route = owner_solo.ok_or("scope")?;
        if !super::super::check::check_route_scope(&ctx.daemon, owner_api, scope_route) {
            return Err("scope");
        }
        (owner_api, synth_route, Some(scope_route), Some(rec))
    } else {
        let api = ctx.clients.get(bot).ok_or("desktop_bot_unknown")?;
        let route = resolve_desktop_target_route(&ctx.daemon, bot, channel_arg, route_hint)?;
        if !super::super::check::check_route_scope(&ctx.daemon, api, route) {
            return Err("scope");
        }
        (api, route.clone(), None, None)
    };
    let route = &route_owned;
    let scope_route = scope_route_opt.unwrap_or(route);
    let ch = route.spec.channel;
    let target_msg_id = reply_to_arg
        .or_else(|| {
            is_reply
                .then_some(active_item.as_ref())
                .flatten()
                .filter(|item| item.channel == ch.get())
                .map(|item| item.msg_id)
        })
        .and_then(Id::new);

    let mut reacted = false;
    if let Some(emoji) = react_opt.filter(|s| !s.is_empty()) {
        let msg_id = target_msg_id.ok_or("missing_reply_to")?;
        reacted = api.add_reaction(ch, msg_id, emoji);
        if text_opt.is_none_or(|s| s.trim().is_empty()) {
            return Ok(json!({
                "ok": reacted,
                "bot": bot,
                "channel": ch,
                "reacted": emoji,
                "message_id": msg_id,
            }));
        }
    }

    let raw_text = text_opt.ok_or("missing_text")?;
    if raw_text.trim().is_empty() {
        return Err("missing_text");
    }
    let home_dir = crate::platform::paths::user_home_dir();
    let ws_root = match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull { workspace_root, .. } => workspace_root.as_deref(),
        DaemonRuntimeSpec::Agy { cwd, .. } => Some(cwd.as_path()),
        DaemonRuntimeSpec::Codex { cwd, .. } => Some(cwd.as_path()),
    };
    let (formatted, attachments, overflow_pkg) = if plain {
        (raw_text.trim().to_owned(), Vec::new(), None)
    } else {
        let plan = render_for_discord_delivery_with_options(
            raw_text,
            &RenderContext {
                engine: RenderEngine::Agy,
                workspace_root: ws_root,
                home_dir: home_dir.as_deref(),
            },
            ctx.daemon.default_locale,
            ctx.daemon.config.delivery.max_inline_chars,
            ctx.daemon.config.delivery.render_diagrams,
        );
        (plan.inline.text, plan.inline.attachments, plan.overflow)
    };

    // Resolve explicit human `--mention` targets (L1 by default, L2 with `--badge-only`,
    // stripped under `--silent`) and keep `--mention-bot` strictly for L3 peer-bot handoffs.
    let owner_uid = ctx.daemon.config.owner.get();
    let strict_silent = silent_opt && !badge_only;
    let mut raw_humans: Vec<u64> = Vec::new();
    if mention_owner_opt || (badge_only && mention_users_opt.is_empty()) {
        raw_humans.push(owner_uid);
    }
    for &uid in mention_users_opt {
        if uid != 0 && !raw_humans.contains(&uid) {
            raw_humans.push(uid);
        }
    }
    if raw_humans.len() > MAX_USER_MENTIONS {
        return Err("too_many_mentions");
    }
    if !raw_humans.is_empty() {
        let mut allowed_humans = std::collections::BTreeSet::from([owner_uid]);
        match &scope_route.spec.surface {
            RouteSurfaceSpec::PrivateSolo => {
                allowed_humans.extend(ctx.daemon.delegates_for_route(scope_route));
            }
            RouteSurfaceSpec::SharedLocked {
                allowed_senders, ..
            } => {
                allowed_humans.extend(allowed_senders.iter().map(|id| id.get()));
            }
            RouteSurfaceSpec::PrivateCollab { .. } => {}
        }
        let configured_bot_ids: std::collections::BTreeSet<u64> =
            ctx.daemon.bots.values().map(|b| b.bot.get()).collect();
        if raw_humans
            .iter()
            .any(|uid| configured_bot_ids.contains(uid) || !allowed_humans.contains(uid))
        {
            return Err("mention_target_not_allowed");
        }
    }
    let effective_human_mentions: Vec<u64> = if strict_silent {
        Vec::new()
    } else {
        raw_humans
    };
    let has_human_mention = !effective_human_mentions.is_empty();
    let want_owner_badge = (mention_owner_opt || badge_only) && !strict_silent;
    let mut allowed_bot_mention = mention_bot_opt.filter(|id| *id != 0);
    if strict_silent && allowed_bot_mention == Some(owner_uid) {
        allowed_bot_mention = None;
    }
    let is_collab = route.collab.is_some();
    if let Some(cr) = &route.collab
        && let Some(mid) = allowed_bot_mention
        && !cr.allowed_bots.contains(&mid)
    {
        allowed_bot_mention = None;
    }
    let terminal_prefix = leading_terminal_prefix(&formatted);
    let is_terminal = terminal_prefix.is_some();
    let base_flags = if silent_opt || badge_only {
        FLAG_SUPPRESS_NOTIFICATIONS
    } else {
        0
    };

    let mut sent_ids: Vec<Id> = Vec::new();
    let mut home_first_id: Option<Id> = None;

    let badge_dec: Option<super::super::model_badge::BadgeDecoration> =
        if !strict_silent && !is_collab {
            let ov = ctx.overrides.get(&scope_route.spec.lane_key);
            let eff_tp = match scope_route.spec.runtime {
                DaemonRuntimeSpec::DesktopPull { .. } => {
                    super::super::overrides::effective_route_desktop_transcript_path(
                        scope_route,
                        ov.as_ref(),
                    )
                }
                _ => None,
            };
            let base_dec = eff_tp
                .as_deref()
                .and_then(crate::desktop_pull::read_latest_transcript_model_observation)
                .and_then(|obs| {
                    super::super::model_badge::format_agy_badge_model(
                        &obs.info.model,
                        obs.info.effort.as_deref(),
                    )
                })
                .map(|executed| {
                    let cfg_m = match &scope_route.spec.runtime {
                        DaemonRuntimeSpec::DesktopPull { desktop_model, .. } => {
                            ctx.daemon.effective_route_desktop_model(
                                &scope_route.spec.lane_key,
                                desktop_model.as_deref(),
                            )
                        }
                        _ => None,
                    };
                    let expected = ov
                        .as_ref()
                        .and_then(|o| o.model.clone())
                        .filter(|m| crate::neon::is_valid_desktop_model(m))
                        .or(cfg_m)
                        .and_then(|m| super::super::model_badge::format_agy_badge_model(&m, None));
                    super::super::model_badge::evaluate_turn(
                        &format!("route:{}", scope_route.spec.lane_key),
                        ctx.daemon
                            .effective_route_model_badge(&scope_route.spec.lane_key),
                        &executed,
                        expected.as_deref(),
                        ctx.daemon.default_locale,
                    )
                });
            let img_notice = eff_tp.as_deref().and_then(|tp| {
                ctx.image_guard.evaluate_reply_footer(
                    &format!("route:{}", scope_route.spec.lane_key),
                    tp,
                    true,
                    false,
                    &ctx.daemon.hot_media().image_guard,
                    ctx.daemon.default_locale,
                    crate::live_trace::now_epoch_secs(),
                )
            });
            super::super::model_badge::BadgeDecoration::with_footer_notice(base_dec, img_notice)
        } else {
            None
        };

    let matching_item = active_item
        .as_ref()
        .filter(|i| target_msg_id.is_some_and(|m| m.get() == i.msg_id && i.channel == ch.get()));
    let collab_home_item = active_item
        .as_ref()
        .or(cached_item.as_ref())
        .filter(|i| target_msg_id.is_some_and(|m| m.get() == i.msg_id && i.channel == ch.get()));

    // Reply path with deliver_to_home for collab turns.
    if is_collab
        && let Some(cr) = &route.collab
        && cr.deliver_to_home
        && let Some(item) = collab_home_item
        && let Some((home_ch, home_dir_state, home_wm)) = ctx.homes.get(bot)
        && let Some(orig) = Id::new(item.msg_id)
        && let Some(sender_id) = Id::new(item.sender_id)
    {
        let (parsed_target, _) = parse_collab_handoff(&formatted, cr);
        let target_peer = parsed_target.or_else(|| {
            allowed_bot_mention
                .and_then(|uid| cr.peers.values().find(|p| p.transport_bot_id == uid))
        });
        let initiator_bot = item.sender_is_bot.then_some(item.sender_id);
        let out_mention = if terminal_prefix == Some("[完结]") {
            initiator_bot
        } else {
            allowed_bot_mention.or_else(|| target_peer.map(|p| p.transport_bot_id))
        };
        let home_base_flags = if !want_owner_badge
            && !has_human_mention
            && (item.sender_is_bot || (!is_terminal && out_mention.is_some()))
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        let bridge_url = discord_jump_url(ctx.daemon.config.guild, ch, orig);
        let hop_badge = (item.hop >= 1).then_some((item.hop, item.effective_max_hops));
        let home_header = format_home_collab_header(&item.sender_label, &bridge_url, hop_badge);
        let safe_body = strip_peer_bot_mentions(&formatted, cr);
        let full_home = format!("{home_header}\n\n{}", safe_body.trim());
        let parts = split_reply_typed(wire_text(&full_home)).map_err(SplitReplyError::as_code)?;
        let mut prev_home = orig;
        for (idx, part) in parts.iter().enumerate() {
            let seg_flags = super::super::turn::segment_flags(home_base_flags, idx, part);
            let seg_att: &[CodeAttachment] = if idx == 0 { &attachments } else { &[] };
            let req = post_followup_with_flags(home_ch.get(), part, seg_flags);
            let receipt = ReservedHomeSegment {
                bot: route.bot.bot,
                guild: ctx.daemon.config.guild,
                source_channel: ch,
                home_channel: *home_ch,
                sender: sender_id,
                original: orig,
                after_id: prev_home,
                part_index: idx,
                question: &item.content,
                answer: part,
            }
            .deliver_with_options(
                api,
                &json!({"bot": route.bot.bot.get(), "request": req}),
                item.sender_is_bot,
                seg_flags,
                seg_att,
                || super::super::check::check_route_scope(&ctx.daemon, api, scope_route),
            )?;
            let hid: Id = receipt["receipt"]["id"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or("receipt_id")?;
            if idx == 0 {
                home_first_id = Some(hid);
            }
            prev_home = hid;
        }
        super::super::turn::bump_watermark(home_wm, home_dir_state, prev_home);
        let jump_url =
            home_first_id.map(|hid| discord_jump_url(ctx.daemon.config.guild, *home_ch, hid));
        let directive = OutboundDirective {
            mention_bot: if is_terminal { None } else { out_mention },
            silent: home_base_flags & FLAG_SUPPRESS_NOTIFICATIONS != 0,
            cap_reached: false,
            append_notice: None,
        };
        let summary = extract_deterministic_summary(&formatted, 140);
        let bridge_text = format_bridge_receipt(
            *home_ch,
            jump_url.as_deref(),
            target_peer,
            &directive,
            hop_badge,
            terminal_prefix,
            &summary,
            None,
            initiator_bot,
        );
        let bridge_flags = home_base_flags
            | if suppress_embeds_for_text(&bridge_text) {
                FLAG_SUPPRESS_EMBEDS
            } else {
                0
            };
        let bridge_req = post_collab_with_flags(
            ch.get(),
            orig.get(),
            &bridge_text,
            bridge_flags,
            out_mention,
        );
        let bridge_receipt = ReservedReply {
            bot: route.bot.bot,
            guild: ctx.daemon.config.guild,
            channel: ch,
            sender: sender_id,
            original: orig,
            question: &item.content,
            answer: &bridge_text,
        }
        .deliver_collab_with_options(
            api,
            &json!({"bot": route.bot.bot.get(), "request": bridge_req}),
            item.sender_is_bot,
            bridge_flags,
            out_mention,
            &[],
            || super::super::check::check_route_scope(&ctx.daemon, api, scope_route),
        )?;
        let rid: Id = bridge_receipt["receipt"]["id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or("receipt_id")?;
        sent_ids.push(rid);
        if let Some(ledger_m) = &ctx.collab_ledger
            && let Ok(mut ledger) = ledger_m.lock()
        {
            let _ =
                ledger.record_outbound(ch.get(), rid.get(), item.chain_root, item.hop, is_terminal);
        }
        let _ = hub.complete_turn(bot, Some(orig.get()), true);
        hub.clear_unreplied_human_turn(bot, Some(ch.get()), Some(orig.get()));
        if let Some(ref rec) = clone_rec
            && let Some(last) = sent_ids.last()
        {
            ctx.clones.update_watermark(&rec.clone_id, last.get());
        }
        hub.bump_passive_fold(bot);
        hub.bump_channel_reply_gen_for(ch.get(), Some(orig.get()));
        hub.bump_channel_reply_gen_for(home_ch.get(), Some(orig.get()));
        return Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "home_reply": home_first_id,
            "reply": rid,
            "reacted": reacted,
            "deliver_to_home": true,
        }));
    }

    // Standard reply (with strict receipt) or proactive standalone send.
    if let Some(item) = matching_item
        && let Some(orig) = Id::new(item.msg_id)
        && let Some(sender_id) = Id::new(item.sender_id)
    {
        // L1 human reply uses native `replied_user: true` with zero `@sender` text clutter.
        // Additional `--mention <uid>` humans are appended in a bottom `-# <@missing...>` line
        // on segment 0 only when not already inline in segment 0.
        // L2 `--badge-only [--mention ...]` sets `flags |= 4096`, `replied_user: false`.
        // L3 `--silent` sets `flags |= 4096`, `replied_user: false`, zero human mentions.
        let use_l2_human_reply = badge_only && !item.sender_is_bot;
        let force_owner_ping =
            item.ping_owner_on_reply && !item.sender_is_bot && !silent_opt && !badge_only;
        let use_l1_replied_user = ctx.daemon.config.notify_replied_user
            && !item.sender_is_bot
            && !silent_opt
            && !badge_only
            && !force_owner_ping;
        let reply_human_mentions: Vec<u64> = if force_owner_ping {
            let mut m = effective_human_mentions.clone();
            let owner_uid = ctx.daemon.config.owner.get();
            if !m.contains(&owner_uid) {
                m.insert(0, owner_uid);
            }
            m
        } else if use_l1_replied_user {
            effective_human_mentions
                .iter()
                .copied()
                .filter(|&uid| uid != item.sender_id)
                .collect()
        } else {
            effective_human_mentions.clone()
        };
        let reply_bot_mention = if is_collab {
            if terminal_prefix == Some("[完结]") && item.sender_is_bot {
                Some(item.sender_id)
            } else {
                allowed_bot_mention
            }
        } else {
            allowed_bot_mention
        };
        let mut seg0_mentions = dedup_mention_users(&reply_human_mentions);
        if let Some(bid) = reply_bot_mention.filter(|id| *id != 0)
            && !seg0_mentions.contains(&bid)
            && seg0_mentions.len() < MAX_USER_MENTIONS
        {
            seg0_mentions.push(bid);
        }
        let suffix_utf16 = users_subtext_mention(&reply_human_mentions)
            .map(|s| s.encode_utf16().count() + 1)
            .unwrap_or(0);
        let prepared_text =
            if use_l2_human_reply || use_l1_replied_user || has_human_mention || force_owner_ping {
                formatted.clone()
            } else {
                ensure_mention_prefix(&formatted, allowed_bot_mention)
            };
        let mut overflow_fallback_text: Option<String> = None;
        let (parts, reply_attachments) = if let Some(ref pkg) = overflow_pkg {
            let base_sum = if !reply_human_mentions.is_empty() {
                append_user_subtext_mentions(&pkg.summary_text, &reply_human_mentions)
            } else if use_l2_human_reply || use_l1_replied_user {
                pkg.summary_text.clone()
            } else {
                ensure_mention_prefix(&pkg.summary_text, allowed_bot_mention)
            };
            let sum_opt = match badge_dec.as_ref() {
                Some(dec) => {
                    super::super::model_badge::try_apply_decoration_to_summary(&base_sum, dec)
                }
                None => (base_sum.encode_utf16().count() <= 2000).then_some(base_sum),
            };
            if let Some(sum_text) = sum_opt {
                overflow_fallback_text = Some(prepared_text.clone());
                (vec![sum_text], vec![pkg.attachment.clone()])
            } else {
                let raw_parts = split_reply_typed_with_first_limit(
                    wire_text(&prepared_text),
                    2000usize.saturating_sub(suffix_utf16),
                )
                .map_err(SplitReplyError::as_code)?;
                let mut segs =
                    append_user_subtext_to_first_segment(raw_parts, &reply_human_mentions);
                if let Some(dec) = badge_dec.as_ref() {
                    segs = super::super::model_badge::append_decoration_to_segments(segs, dec);
                }
                (segs, attachments.clone())
            }
        } else {
            let raw_parts = split_reply_typed_with_first_limit(
                wire_text(&prepared_text),
                2000usize.saturating_sub(suffix_utf16),
            )
            .map_err(SplitReplyError::as_code)?;
            let mut segs = append_user_subtext_to_first_segment(raw_parts, &reply_human_mentions);
            if let Some(dec) = badge_dec.as_ref() {
                segs = super::super::model_badge::append_decoration_to_segments(segs, dec);
            }
            (segs, attachments.clone())
        };

        let reply_base_flags = if (item.sender_is_bot && !has_human_mention)
            || (!has_human_mention
                && !want_owner_badge
                && !is_terminal
                && is_collab
                && allowed_bot_mention.is_some())
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        let mut prev: Option<Id> = None;
        for (idx, part) in parts.iter().enumerate() {
            let seg_flags = super::super::turn::segment_flags(reply_base_flags, idx, part);
            let seg_ping =
                idx == 0 && use_l1_replied_user && (seg_flags & FLAG_SUPPRESS_NOTIFICATIONS == 0);
            let receipt_res = if idx == 0 {
                if is_collab || !seg0_mentions.is_empty() {
                    let req = post_reply_with_mentions(
                        ch.get(),
                        orig.get(),
                        part,
                        seg_flags,
                        &seg0_mentions,
                        seg_ping,
                    );
                    ReservedReply {
                        bot: route.bot.bot,
                        guild: ctx.daemon.config.guild,
                        channel: ch,
                        sender: sender_id,
                        original: orig,
                        question: &item.content,
                        answer: part,
                    }
                    .deliver_with_mentions_and_ping(
                        api,
                        &json!({"bot": route.bot.bot.get(), "request": req}),
                        item.sender_is_bot,
                        seg_flags,
                        &seg0_mentions,
                        seg_ping,
                        &reply_attachments,
                        || super::super::check::check_route_scope(&ctx.daemon, api, scope_route),
                    )
                } else {
                    let req = post_with_options(ch.get(), orig.get(), part, seg_flags, seg_ping);
                    ReservedReply {
                        bot: route.bot.bot,
                        guild: ctx.daemon.config.guild,
                        channel: ch,
                        sender: sender_id,
                        original: orig,
                        question: &item.content,
                        answer: part,
                    }
                    .deliver_rich_with_ping(
                        api,
                        &json!({"bot": route.bot.bot.get(), "request": req}),
                        seg_flags,
                        seg_ping,
                        &reply_attachments,
                        || super::super::check::check_route_scope(&ctx.daemon, api, scope_route),
                    )
                }
            } else {
                let p = prev.ok_or("inactive")?;
                let req = post_followup_with_flags(ch.get(), part, seg_flags);
                ReservedFollowup {
                    bot: route.bot.bot,
                    guild: ctx.daemon.config.guild,
                    channel: ch,
                    sender: sender_id,
                    original: orig,
                    prev_reply: p,
                    part_index: idx,
                    question: &item.content,
                    answer: part,
                }
                .deliver_with_flags(
                    api,
                    &json!({"bot": route.bot.bot.get(), "request": req}),
                    item.sender_is_bot,
                    seg_flags,
                    || super::super::check::check_route_scope(&ctx.daemon, api, scope_route),
                )
            };
            let receipt = match receipt_res {
                Ok(v) => v,
                Err(reason) => {
                    if idx == 0
                        && matches!(reason, "receipt_no_pair" | "preflight")
                        && let Some(fb_text) = overflow_fallback_text.take()
                    {
                        let raw_fb = split_reply_typed_with_first_limit(
                            wire_text(&fb_text),
                            2000usize.saturating_sub(suffix_utf16),
                        )
                        .map_err(SplitReplyError::as_code)?;
                        let fb_parts =
                            append_user_subtext_to_first_segment(raw_fb, &reply_human_mentions);
                        for (fb_idx, fb_part) in fb_parts.iter().enumerate() {
                            let fb_flags = super::super::turn::segment_flags(
                                reply_base_flags,
                                fb_idx,
                                fb_part,
                            );
                            let fb_mentions: &[u64] =
                                if fb_idx == 0 { &seg0_mentions } else { &[] };
                            let mid = api
                                .send_standalone_segment_with_mentions(
                                    ch,
                                    fb_part,
                                    fb_flags,
                                    fb_mentions,
                                    &[],
                                )
                                .ok_or("discord_send_failed")?;
                            sent_ids.push(mid);
                        }
                        break;
                    }
                    return Err(reason);
                }
            };
            let rid: Id = receipt["receipt"]["id"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or("receipt_id")?;
            prev = Some(rid);
            sent_ids.push(rid);
        }
        if is_collab
            && let Some(ledger_m) = &ctx.collab_ledger
            && let Ok(mut ledger) = ledger_m.lock()
        {
            if let Some(first) = sent_ids.first() {
                let _ = ledger.record_outbound(
                    ch.get(),
                    first.get(),
                    item.chain_root,
                    item.hop,
                    is_terminal,
                );
            }
            if let Some(last) = sent_ids.last()
                && sent_ids.first() != Some(last)
            {
                let _ = ledger.record_outbound(
                    ch.get(),
                    last.get(),
                    item.chain_root,
                    item.hop,
                    is_terminal,
                );
            }
        }
        let _ = hub.complete_turn(bot, Some(orig.get()), true);
        hub.clear_unreplied_human_turn(bot, Some(ch.get()), Some(orig.get()));
        if let Some(ref rec) = clone_rec
            && let Some(last) = sent_ids.last()
        {
            ctx.clones.update_watermark(&rec.clone_id, last.get());
        }
        hub.bump_passive_fold(bot);
        hub.bump_channel_reply_gen_for(ch.get(), Some(orig.get()));
        return Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "reply": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }));
    }

    // Explicit `--reply-to <msg_id>` after `wait --replace` cleared `in_flight`
    // (or across daemon restart / repeated reply), OR proactive standalone send.
    // Preserves native `message_reference` and L1/L2/L3 badge semantics.
    if let Some(orig) = target_msg_id {
        let cached_match = cached_item
            .as_ref()
            .filter(|i| i.msg_id == orig.get() && i.channel == ch.get());
        let sender_is_bot = cached_match
            .map(|i| i.sender_is_bot)
            .unwrap_or(is_collab && !has_human_mention);
        let use_l2_human_reply = badge_only && !sender_is_bot;
        let force_owner_ping = cached_match.is_some_and(|i| i.ping_owner_on_reply)
            && !sender_is_bot
            && !silent_opt
            && !badge_only;
        let use_l1_replied_user = ctx.daemon.config.notify_replied_user
            && !sender_is_bot
            && !silent_opt
            && !badge_only
            && !force_owner_ping;
        let reply_human_mentions: Vec<u64> = if force_owner_ping {
            let mut m = effective_human_mentions.clone();
            let owner_uid = ctx.daemon.config.owner.get();
            if !m.contains(&owner_uid) {
                m.insert(0, owner_uid);
            }
            m
        } else if use_l1_replied_user {
            let sender_uid = cached_match.map(|i| i.sender_id);
            effective_human_mentions
                .iter()
                .copied()
                .filter(|&uid| Some(uid) != sender_uid)
                .collect()
        } else {
            effective_human_mentions.clone()
        };
        let reply_bot_mention = if is_collab && terminal_prefix == Some("[完结]") && sender_is_bot
        {
            cached_match.map(|i| i.sender_id).or(allowed_bot_mention)
        } else {
            allowed_bot_mention
        };
        let prepared_text =
            if use_l2_human_reply || use_l1_replied_user || has_human_mention || force_owner_ping {
                formatted.clone()
            } else {
                ensure_mention_prefix(&formatted, reply_bot_mention)
            };
        let reply_plan = crate::presentation::DeliveryPlan {
            overflow: overflow_pkg.map(|mut pkg| {
                if !use_l2_human_reply && !use_l1_replied_user && !has_human_mention {
                    pkg.summary_text = ensure_mention_prefix(&pkg.summary_text, reply_bot_mention);
                }
                pkg
            }),
            inline: crate::presentation::RenderedMessage {
                text: prepared_text,
                attachments,
            },
        };
        let reply_base_flags = if (sender_is_bot && !has_human_mention)
            || (!has_human_mention
                && !want_owner_badge
                && !use_l1_replied_user
                && !use_l2_human_reply
                && reply_bot_mention.is_some())
        {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        sent_ids.extend(
            super::super::turn::send_standalone_with_mentions_and_decoration(
                api,
                ch,
                &reply_plan,
                reply_base_flags,
                reply_bot_mention,
                &reply_human_mentions,
                Some((orig, use_l1_replied_user)),
                badge_dec.as_ref(),
            )?,
        );
    } else {
        // Proactive send (no target reply message ID).
        // Human `--mention <owner|uid[,uid...]>` stays L1 (`flags: 0`, or L2 with `--badge-only`),
        // appending `-# <@missing...>` only for UIDs not already inline in segment 0.
        // Peer bot `--mention-bot <uid>` keeps L3 silent + leading `<@bot_id> ` prefix unchanged.
        let proactive_bot_mention = allowed_bot_mention;
        let prepared_text = if has_human_mention {
            formatted.clone()
        } else {
            ensure_mention_prefix(&formatted, proactive_bot_mention)
        };
        let proactive_plan = crate::presentation::DeliveryPlan {
            overflow: overflow_pkg.map(|mut pkg| {
                if !has_human_mention {
                    pkg.summary_text =
                        ensure_mention_prefix(&pkg.summary_text, proactive_bot_mention);
                }
                pkg
            }),
            inline: crate::presentation::RenderedMessage {
                text: prepared_text,
                attachments,
            },
        };
        let proactive_base_flags = if !has_human_mention && proactive_bot_mention.is_some() {
            base_flags | FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            base_flags
        };
        sent_ids.extend(super::super::turn::send_standalone_with_mentions(
            api,
            ch,
            &proactive_plan,
            proactive_base_flags,
            proactive_bot_mention,
            &effective_human_mentions,
            None,
        )?);
    }
    if is_collab
        && let Some(ledger_m) = &ctx.collab_ledger
        && let Ok(mut ledger) = ledger_m.lock()
        && let Some(first) = sent_ids.first()
    {
        let _ = ledger.record_outbound(ch.get(), first.get(), first.get(), 0, is_terminal);
    }
    let replied_in_home = ctx
        .daemon
        .actor_solo_channel(bot)
        .is_some_and(|home| home == ch);
    if let Some(item) = active_item.as_ref().filter(|i| i.one_way_wakeup) {
        let replied_in_trace_ch = item.trace_channel == ch.get();
        let _ = hub.complete_turn_ex(bot, Some(item.msg_id), true, replied_in_trace_ch);
    } else if active_item.as_ref().is_some_and(|i| i.channel == ch.get()) {
        let _ = hub.finish_active_trace_ex(bot, true, true);
    } else if active_item.is_none() {
        let _ = hub.finish_active_trace_for_channel(bot, ch, true);
    }
    if let Some(ref rec) = clone_rec
        && let Some(last) = sent_ids.last()
    {
        ctx.clones.update_watermark(&rec.clone_id, last.get());
    }
    let desktop_summary = super::super::cockpit::extract_cockpit_summary(&formatted, 36);
    if let Some(ref rec) = clone_rec {
        if !crate::collab::is_restricted_shared_domain(&rec.trust_domain) {
            super::super::cockpit::record_recent_completion(
                &rec.owner_bot,
                ch.get(),
                sent_ids.first().copied().map(Id::get),
                true,
                true,
                desktop_summary.as_deref(),
            );
        }
    } else if replied_in_home {
        super::super::cockpit::record_recent_completion(
            bot,
            ch.get(),
            sent_ids.first().copied().map(Id::get),
            false,
            true,
            desktop_summary.as_deref(),
        );
    }
    hub.bump_passive_fold_with_reply(bot, replied_in_home);
    hub.bump_channel_reply_gen_for(ch.get(), target_msg_id.map(Id::get));
    hub.clear_unreplied_human_turn(bot, Some(ch.get()), target_msg_id.map(Id::get));
    if target_msg_id.is_some() {
        Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "reply": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }))
    } else {
        Ok(json!({
            "ok": true,
            "bot": bot,
            "channel": ch,
            "sent": sent_ids.first(),
            "parts": sent_ids.len(),
            "reacted": reacted,
        }))
    }
}
