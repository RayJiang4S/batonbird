//! CLI parsing and human-readable formatting for `batonbird-daemon` subcommands.
use crate::{
    desktop_pull::{DesktopIpcRequest, default_desktop_socket_path},
    lane_runtime::Result,
};
use serde_json::Value;
use std::{
    io::{self, Read},
    path::PathBuf,
};

#[derive(Debug)]
pub(crate) struct DrainCliArgs {
    pub(crate) socket: PathBuf,
    pub(crate) timeout_secs: Option<u64>,
    pub(crate) wait_idle_secs: Option<u64>,
    pub(crate) cancel: bool,
    pub(crate) headless_only: bool,
    pub(crate) as_json: bool,
}

pub(crate) fn parse_cli_drain_args(args: &[String]) -> Result<DrainCliArgs> {
    let mut socket = default_desktop_socket_path();
    let mut timeout_secs = None;
    let mut wait_idle_secs = None;
    let mut cancel = false;
    let mut headless_only = false;
    let mut as_json = false;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--timeout" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<u64>()
                    .map_err(|_| "bad_arg")?;
                if v == 0 || v > 600 {
                    return Err("bad_arg");
                }
                timeout_secs = Some(v);
            }
            "--wait-idle" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<u64>()
                    .map_err(|_| "bad_arg")?;
                if v == 0 || v > 3600 {
                    return Err("bad_arg");
                }
                wait_idle_secs = Some(v);
            }
            "--cancel" => cancel = true,
            "--headless-only" => headless_only = true,
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    if cancel && (wait_idle_secs.is_some() || headless_only) {
        return Err("bad_arg");
    }
    Ok(DrainCliArgs {
        socket,
        timeout_secs,
        wait_idle_secs,
        cancel,
        headless_only,
        as_json,
    })
}

pub(crate) fn parse_cli_shutdown_args(args: &[String]) -> Result<(PathBuf, Option<u64>, bool)> {
    let mut socket = default_desktop_socket_path();
    let mut grace_secs = None;
    let mut as_json = false;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--grace" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<u64>()
                    .map_err(|_| "bad_arg")?;
                if v > 60 {
                    return Err("bad_arg");
                }
                grace_secs = Some(v);
            }
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((socket, grace_secs, as_json))
}

pub(crate) fn format_shutdown_human(resp: &Value) -> String {
    if resp["ok"] == true {
        format!(
            "Shutdown requested (draining=true, grace={}s)",
            resp["grace_secs"].as_u64().unwrap_or(12)
        )
    } else {
        format!(
            "shutdown: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        )
    }
}

pub(crate) fn parse_cli_reload_args(args: &[String]) -> Result<(PathBuf, bool)> {
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((socket, as_json))
}

pub(crate) fn format_reload_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "reload: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let fields = resp["reloaded_fields"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let restart = resp["restart_required"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let cleared = resp["cleared_ephemeral_count"].as_u64().unwrap_or(0);
    let mut msg = format!(
        "reload: ok (reloaded=[{}], cleared_overrides={cleared})",
        if fields.is_empty() { "none" } else { &fields }
    );
    if !restart.is_empty() {
        msg.push_str(&format!(" restart_required=[{restart}]"));
    }
    if let Some(warns) = resp["name_warnings"].as_array()
        && !warns.is_empty()
    {
        msg.push_str(&format!(" name_warnings={}", warns.len()));
    }
    msg
}

pub(crate) fn parse_cli_cockpit_args(
    args: &[String],
) -> Result<(PathBuf, Option<String>, bool, bool)> {
    if args.get(1).map(String::as_str) != Some("seen") {
        return Err("usage");
    }
    let mut socket = default_desktop_socket_path();
    let mut target: Option<String> = None;
    let mut all = false;
    let mut as_json = false;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--all" => all = true,
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            s if s.starts_with('-') => return Err("unknown_flag"),
            s => {
                let clean = s.trim();
                if clean.is_empty() || target.is_some() {
                    return Err("bad_arg");
                }
                target = Some(clean.to_owned());
            }
        }
        i += 1;
    }
    if all == target.is_some() {
        return Err("bad_arg");
    }
    Ok((socket, target, all, as_json))
}

pub(crate) fn format_cockpit_seen_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "cockpit seen: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let cleared = resp["cleared"].as_bool().unwrap_or(false);
    if resp["all"] == true {
        return format!("cockpit seen: all (cleared={cleared})");
    }
    let target = resp["target"].as_str().unwrap_or("-");
    let ch = resp["channel_id"].as_u64().unwrap_or(0);
    format!("cockpit seen: target={target} channel_id={ch} cleared={cleared}")
}

pub(crate) fn parse_cli_delivery_args(args: &[String]) -> Result<(PathBuf, String, String, bool)> {
    if args.get(1).map(String::as_str) != Some("set") {
        return Err("usage");
    }
    let target = args
        .get(2)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('-'))
        .ok_or("bad_arg")?
        .to_owned();
    let delivery = args.get(3).map(String::as_str).ok_or("bad_arg")?;
    let parsed = crate::daemon_config::DesktopDeliveryMode::parse(delivery).ok_or("bad_arg")?;
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut i = 4usize;
    while i < args.len() {
        match args[i].as_str() {
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((socket, target, parsed.as_str().to_owned(), as_json))
}

pub(crate) fn format_delivery_set_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "delivery set: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let target = resp["target"].as_str().unwrap_or("-");
    let mode = resp["delivery"].as_str().unwrap_or("-");
    let updated = resp["updated_actors"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let skipped = resp["skipped_actors"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let mut msg =
        format!("delivery set: target={target} mode={mode} (ephemeral) updated=[{updated}]");
    if !skipped.is_empty() {
        msg.push_str(&format!(" skipped=[{skipped}]"));
    }
    msg
}

pub(crate) fn format_drain_human(resp: &Value) -> String {
    if resp["cancelled"] == true {
        return "drain: cancelled (resuming intake)".to_owned();
    }
    if resp["drained"] == true {
        let ms = resp["waited_ms"].as_u64().unwrap_or(0);
        return format!("drain: ready to restart (waited {ms}ms, intake paused)");
    }
    let err = resp["error"].as_str().unwrap_or("drain_failed");
    let lanes = resp["in_flight_lanes"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let clones = resp["in_flight_clones"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let desktop = resp["desktop_in_flight"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let mut msg = format!("drain: {err} (lanes=[{lanes}] clones=[{clones}] desktop=[{desktop}])");
    if let Some(details) = resp["in_flight_details"].as_array()
        && !details.is_empty()
    {
        let items: Vec<String> = details
            .iter()
            .map(|d| {
                let id = d["id"].as_str().unwrap_or("-");
                let kind = d["kind"].as_str().unwrap_or("-");
                let eng = d["engine"].as_str().unwrap_or("-");
                let elapsed = format_uptime(d["elapsed_secs"].as_u64().unwrap_or(0));
                match d["current_step"].as_str().filter(|s| !s.is_empty()) {
                    Some(step) => format!("{kind}:{id} ({eng}, {elapsed}, {step})"),
                    None => format!("{kind}:{id} ({eng}, {elapsed})"),
                }
            })
            .collect();
        msg.push_str(&format!(" details=[{}]", items.join("; ")));
    }
    msg
}

pub(crate) fn parse_cli_ipc_command(args: &[String]) -> Result<(PathBuf, DesktopIpcRequest)> {
    let sub = args.first().map(String::as_str).ok_or("usage")?;
    if sub == "peer" {
        return parse_cli_peer_command(args);
    }
    if sub == "ask" {
        return parse_cli_ask_command(args);
    }
    if sub == "clone" {
        return parse_cli_clone_command(args).map(|(sock, req, _)| (sock, req));
    }
    if sub == "session" {
        return parse_cli_session_command(args).map(|(sock, req, _)| (sock, req));
    }
    if sub == "wake" {
        return parse_cli_wake_command(args).map(|(sock, req, _)| (sock, req));
    }
    let bot = args.get(1).ok_or("missing_bot")?.clone();
    let mut socket = default_desktop_socket_path();
    let mut i = 2usize;

    match sub {
        "wait" => {
            let mut replace = false;
            let mut timeout_secs = None;
            while i < args.len() {
                match args[i].as_str() {
                    "--replace" => replace = true,
                    "--timeout" => {
                        i += 1;
                        timeout_secs = Some(
                            args.get(i)
                                .ok_or("bad_arg")?
                                .parse::<u64>()
                                .map_err(|_| "bad_arg")?,
                        );
                    }
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((
                socket,
                DesktopIpcRequest::Wait {
                    bot,
                    replace,
                    timeout_secs,
                },
            ))
        }
        "send" | "reply" => {
            let mut channel = None;
            let mut reply_to = None;
            let mut react = None;
            let mut mention_bot = None;
            let mut mention_users: Vec<u64> = Vec::new();
            let mut mention_owner = false;
            let mut badge_only = false;
            let mut silent = false;
            let mut plain = false;
            let mut read_stdin = false;
            let mut text = None;
            while i < args.len() {
                match args[i].as_str() {
                    "--channel" => {
                        i += 1;
                        channel = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--reply-to" => {
                        i += 1;
                        reply_to = Some(
                            args.get(i)
                                .ok_or("bad_arg")?
                                .parse::<u64>()
                                .map_err(|_| "bad_arg")?,
                        );
                    }
                    "--react" => {
                        i += 1;
                        react = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--mention-bot" => {
                        i += 1;
                        let uid = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u64>()
                            .map_err(|_| "bad_arg")?;
                        if uid == 0 {
                            return Err("bad_arg");
                        }
                        mention_bot = Some(uid);
                    }
                    "--mention" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        if raw.is_empty() {
                            return Err("bad_arg");
                        }
                        for part in raw.split(',') {
                            let tok = part.trim();
                            if tok.is_empty() {
                                return Err("bad_arg");
                            }
                            if tok.eq_ignore_ascii_case("owner") {
                                mention_owner = true;
                            } else {
                                let uid = tok.parse::<u64>().map_err(|_| "bad_arg")?;
                                if uid == 0 {
                                    return Err("bad_arg");
                                }
                                if !mention_users.contains(&uid) {
                                    mention_users.push(uid);
                                }
                            }
                        }
                        if mention_users.len() + usize::from(mention_owner)
                            > crate::lane_runtime::MAX_USER_MENTIONS
                        {
                            return Err("too_many_mentions");
                        }
                    }
                    "--badge-only" => badge_only = true,
                    "--silent" => silent = true,
                    "--plain" => plain = true,
                    "--stdin" => read_stdin = true,
                    "--text" | "--body" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            read_stdin = true;
                        } else {
                            text = Some(val.clone());
                        }
                    }
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if badge_only && (silent || mention_bot.is_some()) {
                return Err("bad_arg");
            }
            if read_stdin {
                let mut buf = String::new();
                io::stdin()
                    .read_to_string(&mut buf)
                    .map_err(|_| "stdin_read")?;
                text = Some(buf);
            }
            Ok((
                socket,
                DesktopIpcRequest::Send {
                    bot,
                    channel,
                    reply_to,
                    text,
                    react,
                    mention_bot,
                    mention_users,
                    mention_owner,
                    badge_only,
                    silent,
                    plain,
                    is_reply: sub == "reply",
                },
            ))
        }
        "progress" => {
            let mut for_msg = None;
            let mut text = None;
            while i < args.len() {
                match args[i].as_str() {
                    "--for" => {
                        i += 1;
                        for_msg = Some(
                            args.get(i)
                                .ok_or("bad_arg")?
                                .parse::<u64>()
                                .map_err(|_| "bad_arg")?,
                        );
                    }
                    "--text" => {
                        i += 1;
                        text = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((
                socket,
                DesktopIpcRequest::Progress {
                    bot,
                    for_msg,
                    text: text.ok_or("missing_text")?,
                },
            ))
        }
        "notify" => {
            let mut from = None;
            let mut text = None;
            let mut read_stdin = false;
            let mut silent = false;
            while i < args.len() {
                match args[i].as_str() {
                    "--from" => {
                        i += 1;
                        from = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--stdin" => read_stdin = true,
                    "--silent" => silent = true,
                    "--text" | "--body" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            read_stdin = true;
                        } else {
                            text = Some(val.clone());
                        }
                    }
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if read_stdin {
                let mut buf = String::new();
                io::stdin()
                    .read_to_string(&mut buf)
                    .map_err(|_| "stdin_read")?;
                text = Some(buf);
            }
            let text = text
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_text")?;
            Ok((
                socket,
                DesktopIpcRequest::Notify {
                    bot,
                    from,
                    text,
                    silent,
                },
            ))
        }
        _ => Err("usage"),
    }
}

fn parse_cli_ask_command(args: &[String]) -> Result<(PathBuf, DesktopIpcRequest)> {
    let actor = args.get(1).ok_or("missing_actor")?.clone();
    let mut socket = default_desktop_socket_path();
    let mut title = None;
    let mut body = None;
    let mut read_stdin = false;
    let mut channel = None;
    let mut options = Vec::new();
    let mut confirm = false;
    let mut danger = false;
    let mut timeout_secs = None;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--title" => {
                i += 1;
                title = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--body" | "--text" => {
                i += 1;
                let val = args.get(i).ok_or("bad_arg")?;
                if val == "-" {
                    read_stdin = true;
                } else {
                    body = Some(val.clone());
                }
            }
            "--stdin" => read_stdin = true,
            "--channel" => {
                i += 1;
                channel = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--option" => {
                i += 1;
                options.push(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--confirm" => confirm = true,
            "--danger" => danger = true,
            "--timeout" => {
                i += 1;
                timeout_secs = Some(
                    args.get(i)
                        .ok_or("bad_arg")?
                        .parse::<u64>()
                        .map_err(|_| "bad_arg")?,
                );
            }
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    if read_stdin {
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|_| "stdin_read")?;
        if !buf.trim().is_empty() {
            body = Some(buf);
        }
    }
    let title = title
        .filter(|s| !s.trim().is_empty())
        .ok_or("missing_title")?;
    if confirm && !options.is_empty() {
        return Err("ask_mode_conflict");
    }
    if !confirm && !(2..=25).contains(&options.len()) {
        return Err("ask_options_range");
    }
    Ok((
        socket,
        DesktopIpcRequest::Ask {
            actor,
            title,
            body,
            channel,
            options,
            confirm,
            danger,
            timeout_secs,
        },
    ))
}

fn parse_cli_peer_command(args: &[String]) -> Result<(PathBuf, DesktopIpcRequest)> {
    let action = args.get(1).map(String::as_str).ok_or("usage")?;
    if action != "send" {
        return Err("usage");
    }
    let mut socket = default_desktop_socket_path();
    let mut from = None;
    let mut to = None;
    let mut intent = None;
    let mut thread = None;
    let mut text = None;
    let mut read_stdin = false;
    let mut silent = false;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--from" => {
                i += 1;
                from = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--to" => {
                i += 1;
                to = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--intent" => {
                i += 1;
                intent = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--thread" => {
                i += 1;
                thread = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--body" | "--text" => {
                i += 1;
                let val = args.get(i).ok_or("bad_arg")?;
                if val == "-" {
                    read_stdin = true;
                } else {
                    text = Some(val.clone());
                }
            }
            "--stdin" => read_stdin = true,
            "--silent" => silent = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    if read_stdin {
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|_| "stdin_read")?;
        text = Some(buf);
    }
    let from = from
        .filter(|s| !s.trim().is_empty())
        .ok_or("missing_from")?;
    let to = to.filter(|s| !s.trim().is_empty()).ok_or("missing_to")?;
    let intent = intent
        .filter(|s| !s.trim().is_empty())
        .ok_or("missing_intent")?;
    if !matches!(
        intent.as_str(),
        "dispatch" | "followup" | "handback" | "escalate" | "notify"
    ) {
        return Err("bad_intent");
    }
    if let Some(ref th) = thread
        && (th.trim().is_empty() || th.len() > 128 || th.chars().any(char::is_control))
    {
        return Err("bad_thread");
    }
    let text = text
        .filter(|s| !s.trim().is_empty())
        .ok_or("missing_text")?;
    Ok((
        socket,
        DesktopIpcRequest::PeerSend {
            from,
            to,
            intent,
            thread,
            text,
            silent,
        },
    ))
}

pub(crate) fn parse_cli_clone_command(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    let action = args.get(1).map(String::as_str).ok_or("usage")?;
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    match action {
        "spawn" => {
            let mut owner = None;
            let mut name = None;
            let mut engine = None;
            let mut model = None;
            let mut effort = None;
            let mut brief = None;
            let mut auto_archive_mins = None;
            let mut transport = None;
            let mut desktop = false;
            let mut project_id = None;
            let mut mirror_desktop_turns = false;
            let mut mirror_scope = None;
            let mut read_stdin = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--owner" => {
                        i += 1;
                        owner = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--name" => {
                        i += 1;
                        name = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--engine" => {
                        i += 1;
                        engine = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--model" => {
                        i += 1;
                        model = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--effort" => {
                        i += 1;
                        effort = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--desktop" => desktop = true,
                    "--project-id" => {
                        i += 1;
                        project_id = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--mirror-desktop" => mirror_desktop_turns = true,
                    "--mirror-scope" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let parsed = crate::daemon_config::MirrorScope::parse(raw)
                            .ok_or("bad_mirror_scope")?;
                        mirror_scope = Some(parsed.as_str().to_owned());
                    }
                    "--auto-archive" => {
                        i += 1;
                        let parsed = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u32>()
                            .map_err(|_| "bad_auto_archive")?;
                        if !super::clone::is_valid_auto_archive_mins(parsed) {
                            return Err("bad_auto_archive");
                        }
                        auto_archive_mins = Some(parsed);
                    }
                    "--transport" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let mode = crate::daemon_config::TransportMode::parse(raw)
                            .ok_or("bad_transport")?;
                        transport = Some(mode.as_str().to_owned());
                    }
                    "--brief" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            read_stdin = true;
                        } else {
                            brief = Some(val.clone());
                        }
                    }
                    "--stdin" => read_stdin = true,
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if read_stdin {
                let mut buf = String::new();
                io::stdin()
                    .read_to_string(&mut buf)
                    .map_err(|_| "stdin_read")?;
                brief = Some(buf);
            }
            let owner = owner
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_owner")?;
            let name = name
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_name")?;
            let engine = if desktop {
                if engine.is_some() || effort.is_some() || transport.is_some() {
                    return Err("desktop_spawn_flag_conflict");
                }
                "agy".to_owned()
            } else {
                if project_id.is_some() || mirror_desktop_turns || mirror_scope.is_some() {
                    return Err("desktop_flag_requires_desktop");
                }
                engine
                    .filter(|s| matches!(s.to_ascii_lowercase().as_str(), "agy" | "codex" | "grok"))
                    .ok_or("bad_engine")?
            };
            let brief = brief
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_brief")?;
            Ok((
                socket,
                DesktopIpcRequest::CloneSpawn {
                    owner,
                    name,
                    engine,
                    model,
                    effort,
                    auto_archive_mins,
                    transport,
                    desktop,
                    project_id,
                    mirror_desktop_turns,
                    mirror_scope,
                    brief,
                },
                true,
            ))
        }
        "list" => {
            let mut owner = None;
            let mut all = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--owner" => {
                        i += 1;
                        owner = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--all" => all = true,
                    "--json" => as_json = true,
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((socket, DesktopIpcRequest::CloneList { owner, all }, as_json))
        }
        "link" | "unlink" => {
            let clone_a = args.get(2).ok_or("missing_clone_a")?.clone();
            let clone_b = args.get(3).ok_or("missing_clone_b")?.clone();
            let mut i = 4usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            let req = if action == "link" {
                DesktopIpcRequest::CloneLink { clone_a, clone_b }
            } else {
                DesktopIpcRequest::CloneUnlink { clone_a, clone_b }
            };
            Ok((socket, req, true))
        }
        "archive" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let mut summary = None;
            let mut read_stdin = false;
            let mut i = 3usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--summary" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            read_stdin = true;
                        } else {
                            summary = Some(val.clone());
                        }
                    }
                    "--stdin" => read_stdin = true,
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if read_stdin {
                let mut buf = String::new();
                io::stdin()
                    .read_to_string(&mut buf)
                    .map_err(|_| "stdin_read")?;
                if !buf.trim().is_empty() {
                    summary = Some(buf);
                }
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneArchive { clone_id, summary },
                true,
            ))
        }
        "revive" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let mut i = 3usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((socket, DesktopIpcRequest::CloneRevive { clone_id }, true))
        }
        "adopt" => {
            let mut owner = None;
            let mut name = None;
            let mut thread_id = None;
            let mut cwd = None;
            let mut trust_domain = None;
            let mut slug = None;
            let mut engine = None;
            let mut session_id = None;
            let mut model = None;
            let mut effort = None;
            let mut fork = false;
            let mut desktop_actor = None;
            let mut desktop_conversation = None;
            let mut desktop_transcript_path = None;
            let mut auto_archive_mins = None;
            let mut transport = None;
            let mut mirror_desktop_turns = false;
            let mut mirror_scope = None;
            let mut desktop_delivery = None;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--owner" => {
                        i += 1;
                        owner = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--name" => {
                        i += 1;
                        name = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--thread-id" => {
                        i += 1;
                        let parsed = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u64>()
                            .map_err(|_| "bad_arg")?;
                        if parsed == 0 {
                            return Err("bad_arg");
                        }
                        thread_id = Some(parsed);
                    }
                    "--cwd" => {
                        i += 1;
                        cwd = Some(PathBuf::from(args.get(i).ok_or("bad_arg")?));
                    }
                    "--trust-domain" => {
                        i += 1;
                        trust_domain = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--slug" => {
                        i += 1;
                        slug = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--engine" => {
                        i += 1;
                        engine = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--session-id" => {
                        i += 1;
                        session_id = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--model" => {
                        i += 1;
                        model = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--effort" => {
                        i += 1;
                        effort = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--fork" => fork = true,
                    "--mirror-desktop" => mirror_desktop_turns = true,
                    "--mirror-scope" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let sc = crate::daemon_config::MirrorScope::parse(raw)
                            .ok_or("bad_mirror_scope")?;
                        mirror_scope = Some(sc.as_str().to_owned());
                    }
                    "--desktop-delivery" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let dm = crate::daemon_config::DesktopDeliveryMode::parse(raw)
                            .ok_or("bad_desktop_delivery")?;
                        desktop_delivery = Some(dm.as_str().to_owned());
                    }
                    "--desktop-actor" => {
                        i += 1;
                        desktop_actor = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--conversation" | "--desktop-conversation" => {
                        i += 1;
                        desktop_conversation = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--transcript" => {
                        i += 1;
                        desktop_transcript_path =
                            Some(PathBuf::from(args.get(i).ok_or("bad_arg")?));
                    }
                    "--auto-archive" => {
                        i += 1;
                        let parsed = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u32>()
                            .map_err(|_| "bad_auto_archive")?;
                        if !super::clone::is_valid_auto_archive_mins(parsed) {
                            return Err("bad_auto_archive");
                        }
                        auto_archive_mins = Some(parsed);
                    }
                    "--transport" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let mode = crate::daemon_config::TransportMode::parse(raw)
                            .ok_or("bad_transport")?;
                        transport = Some(mode.as_str().to_owned());
                    }
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            let owner = owner
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_owner")?;
            let name = name
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_name")?;
            if let Some(ref sl) = slug {
                let valid = !sl.is_empty()
                    && sl.len() <= 48
                    && !sl.starts_with('-')
                    && !sl.ends_with('-')
                    && sl
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
                if !valid {
                    return Err("bad_slug");
                }
            }
            let has_headless = engine.is_some() || session_id.is_some() || fork;
            if desktop_actor.is_some() && has_headless {
                return Err("adopt_mode_conflict");
            }
            if desktop_actor.is_none() && engine.is_none() {
                return Err("missing_adopt_mode");
            }
            if desktop_actor.is_none() && desktop_delivery.is_some() {
                return Err("clone_delivery_requires_desktop_actor");
            }
            if desktop_actor.is_none() {
                let eng = engine.as_deref().unwrap_or("");
                if !matches!(eng.to_ascii_lowercase().as_str(), "agy" | "codex" | "grok") {
                    return Err("bad_engine");
                }
                if fork
                    && eng.eq_ignore_ascii_case("agy")
                    && transport.as_deref() == Some("one_shot")
                {
                    return Err("fork_unsupported_for_agy");
                }
                if session_id
                    .as_deref()
                    .is_none_or(|s| s.trim().is_empty() || s.chars().any(char::is_control))
                {
                    return Err("missing_session_id");
                }
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneAdopt {
                    owner,
                    name,
                    thread_id,
                    cwd,
                    trust_domain,
                    slug,
                    engine,
                    session_id,
                    model,
                    effort,
                    fork,
                    desktop_actor,
                    desktop_conversation,
                    desktop_transcript_path,
                    auto_archive_mins,
                    transport,
                    mirror_desktop_turns,
                    mirror_scope,
                    desktop_delivery,
                },
                true,
            ))
        }
        "mirror" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let raw_state = args.get(3).ok_or("bad_arg")?.to_ascii_lowercase();
            let enabled = match raw_state.as_str() {
                "on" | "true" | "1" => true,
                "off" | "false" | "0" => false,
                _ => return Err("bad_arg"),
            };
            let mut scope = None;
            let mut i = 4usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--scope" => {
                        i += 1;
                        let raw = args.get(i).ok_or("bad_arg")?;
                        let sc = crate::daemon_config::MirrorScope::parse(raw)
                            .ok_or("bad_mirror_scope")?;
                        scope = Some(sc.as_str().to_owned());
                    }
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneMirror {
                    clone_id,
                    enabled,
                    scope,
                },
                true,
            ))
        }
        "delivery" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let raw_mode = args.get(3).ok_or("bad_desktop_delivery")?;
            let mode = crate::daemon_config::DesktopDeliveryMode::parse(raw_mode)
                .ok_or("bad_desktop_delivery")?;
            let mut i = 4usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneDesktopDelivery {
                    clone_id,
                    delivery: mode.as_str().to_owned(),
                },
                true,
            ))
        }
        "transport" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let raw_mode = args.get(3).ok_or("bad_transport")?;
            let mode =
                crate::daemon_config::TransportMode::parse(raw_mode).ok_or("bad_transport")?;
            let mut i = 4usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneTransport {
                    clone_id,
                    transport: mode.as_str().to_owned(),
                },
                true,
            ))
        }
        "switch" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let mut engine = None;
            let mut model = None;
            let mut effort = None;
            let mut handoff = None;
            let mut handoff_summary = false;
            let mut read_handoff_stdin = false;
            let mut i = 3usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--engine" => {
                        i += 1;
                        engine = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--model" => {
                        i += 1;
                        model = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--effort" => {
                        i += 1;
                        effort = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--handoff" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            read_handoff_stdin = true;
                        } else {
                            handoff = Some(val.clone());
                        }
                    }
                    "--handoff-summary" => handoff_summary = true,
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            if read_handoff_stdin {
                let mut buf = String::new();
                io::stdin()
                    .read_to_string(&mut buf)
                    .map_err(|_| "stdin_read")?;
                if buf.trim().is_empty() {
                    return Err("empty_handoff");
                }
                handoff = Some(buf);
            }
            let engine = engine
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_engine")?;
            if !matches!(
                engine.to_ascii_lowercase().as_str(),
                "agy" | "codex" | "grok"
            ) {
                return Err("bad_engine");
            }
            if let Some(ref e) = effort
                && !matches!(
                    e.to_ascii_lowercase().as_str(),
                    "none" | "low" | "medium" | "high" | "xhigh" | "max"
                )
            {
                return Err("bad_effort");
            }
            Ok((
                socket,
                DesktopIpcRequest::CloneSwitch {
                    clone_id,
                    engine: engine.to_ascii_lowercase(),
                    model,
                    effort,
                    handoff,
                    handoff_summary,
                },
                true,
            ))
        }
        "rename" => {
            let clone_id = args.get(2).ok_or("missing_clone_id")?.clone();
            let mut name = None;
            let mut i = 3usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--name" => {
                        i += 1;
                        name = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--json" => {}
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            let name = name
                .filter(|s| !s.trim().is_empty())
                .ok_or("missing_name")?;
            Ok((
                socket,
                DesktopIpcRequest::CloneRename { clone_id, name },
                true,
            ))
        }
        _ => Err("usage"),
    }
}

pub(crate) fn format_clone_list_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "clone list failed: {}",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let Some(items) = resp["clones"].as_array() else {
        return "no clones".to_owned();
    };
    if items.is_empty() {
        return "clones: (empty)".to_owned();
    }
    let mut lines = vec![format!("clones ({}):", items.len())];
    for c in items {
        let id = c["clone_id"].as_str().unwrap_or("-");
        let name = c["name"].as_str().unwrap_or("-");
        let owner = c["owner_bot"].as_str().unwrap_or("-");
        let status = c["status"].as_str().unwrap_or("-");
        let engine = c["engine"].as_str().unwrap_or("-");
        let tid = c["thread_id"].as_u64().unwrap_or(0);
        let dom = c["trust_domain"].as_str().unwrap_or("-");
        let links = c["linked_clones"]
            .as_array()
            .filter(|a| !a.is_empty())
            .map(|a| {
                let s: Vec<&str> = a.iter().filter_map(Value::as_str).collect();
                format!(" links=[{}]", s.join(","))
            })
            .unwrap_or_default();
        let roots = c["linked_roots"]
            .as_array()
            .filter(|a| !a.is_empty())
            .map(|a| {
                let s: Vec<&str> = a.iter().filter_map(Value::as_str).collect();
                format!(" roots=[{}]", s.join(","))
            })
            .unwrap_or_default();
        let desktop_suffix = c["desktop_actor"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|a| format!(" desktop={a}"))
            .unwrap_or_default();
        lines.push(format!(
            "  - {id} ({name}) owner={owner} status={status} engine={engine} domain={dom} thread={tid}{desktop_suffix}{links}{roots}"
        ));
    }
    lines.join("\n")
}

pub(crate) fn parse_cli_federation_args(args: &[String]) -> Result<(PathBuf, bool)> {
    let sub = args.get(1).map(String::as_str).ok_or("usage")?;
    if sub != "status" {
        return Err("usage");
    }
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((socket, as_json))
}

pub(crate) fn format_federation_status_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "federation: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    if resp["enabled"] != true {
        return "federation: disabled".to_owned();
    }
    let node_id = resp["node_id"].as_str().unwrap_or("-");
    let listen = resp["listen_addr"].as_str().unwrap_or("-");
    let out_leases = resp["active_outbound_leases"].as_u64().unwrap_or(0);
    let in_grants = resp["active_inbound_grants"].as_u64().unwrap_or(0);
    let mut header = format!(
        "federation [ENABLED] node={node_id} listen={listen} outbound_leases={out_leases} inbound_grants={in_grants}"
    );
    match resp["listener_bound"].as_bool() {
        Some(true) => {
            header.push_str(" listener=bound");
            let rebinds = resp["rebind_count"].as_u64().unwrap_or(0);
            if rebinds > 0 {
                header.push_str(&format!(" rebinds={rebinds}"));
            }
        }
        Some(false) => {
            let err = resp["last_bind_error"].as_str().unwrap_or("unknown");
            header.push_str(&format!(" listener=UNBOUND (error={err})"));
            let attempts = resp["bind_attempts"].as_u64().unwrap_or(0);
            if attempts > 0 {
                header.push_str(&format!(" attempts={attempts}"));
            }
        }
        None => {}
    }
    let mut lines = vec![header];
    if let Some(nodes) = resp["nodes"].as_array() {
        if nodes.is_empty() {
            lines.push("nodes: (none configured)".to_owned());
        } else {
            lines.push("nodes:".to_owned());
            for n in nodes {
                let id = n["node_id"].as_str().unwrap_or("-");
                let url = n["base_url"].as_str().unwrap_or("-");
                if n["reachable"] == true {
                    let health = if n["healthy"] == true {
                        "healthy"
                    } else {
                        "degraded"
                    };
                    let ver = n["version"].as_str().unwrap_or("-");
                    let up = format_uptime(n["uptime_secs"].as_u64().unwrap_or(0));
                    let online = n["bots_online"].as_u64().unwrap_or(0);
                    let total = n["bots_total"].as_u64().unwrap_or(0);
                    let mut extra = String::new();
                    let dw_total = n["desktop_waiters_total"].as_u64().unwrap_or(0);
                    if dw_total > 0 {
                        let dw_online = n["desktop_waiters_online"].as_u64().unwrap_or(0);
                        extra.push_str(&format!(" desktop={dw_online}/{dw_total}"));
                    }
                    if let Some(off) = n["offline_waiters"].as_array()
                        && !off.is_empty()
                    {
                        let list: Vec<&str> = off.iter().filter_map(Value::as_str).collect();
                        if !list.is_empty() {
                            extra.push_str(&format!(" offline=[{}]", list.join(",")));
                        }
                    }
                    if let Some(deg) = n["degraded_lanes"].as_array()
                        && !deg.is_empty()
                    {
                        let list: Vec<&str> = deg.iter().filter_map(Value::as_str).collect();
                        if !list.is_empty() {
                            extra.push_str(&format!(" degraded_lanes=[{}]", list.join(",")));
                        }
                    }
                    let admin_count = n["trusted_admin_bot_count"].as_u64().unwrap_or(0);
                    if admin_count > 0 {
                        extra.push_str(&format!(" admin_bots={admin_count}"));
                    }
                    lines.push(format!(
                        "  - {id} ({url}): reachable {health} v{ver} uptime={up} bots={online}/{total}{extra}"
                    ));
                } else {
                    let err = n["error"].as_str().unwrap_or("unreachable");
                    lines.push(format!("  - {id} ({url}): unreachable ({err})"));
                }
            }
        }
    }
    lines.join("\n")
}

pub(crate) fn parse_cli_session_command(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    let action = args.get(1).map(String::as_str).ok_or("usage")?;
    if action != "rotate" {
        return Err("usage");
    }
    let target = args
        .get(2)
        .filter(|s| !s.starts_with('-'))
        .cloned()
        .ok_or("missing_target")?;
    let mut engine = None;
    let mut model = None;
    let mut title = None;
    let mut handoff = None;
    let mut read_handoff_stdin = false;
    let mut archive_old = false;
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut i = 3usize;
    while i < args.len() {
        match args[i].as_str() {
            "--engine" => {
                i += 1;
                engine = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--model" => {
                i += 1;
                model = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--title" => {
                i += 1;
                title = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--handoff" => {
                i += 1;
                let val = args.get(i).ok_or("bad_arg")?;
                if val == "-" {
                    read_handoff_stdin = true;
                } else {
                    handoff = Some(val.clone());
                }
            }
            "--archive-old" => archive_old = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            "--json" => as_json = true,
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    if read_handoff_stdin {
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|_| "stdin_read")?;
        if buf.trim().is_empty() {
            return Err("empty_handoff");
        }
        handoff = Some(buf);
    }
    Ok((
        socket,
        DesktopIpcRequest::SessionRotate {
            target,
            engine,
            model,
            title,
            handoff,
            archive_old,
        },
        as_json,
    ))
}

pub(crate) fn format_session_rotate_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "session rotate: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let target = resp["lane_key"]
        .as_str()
        .or_else(|| resp["clone_id"].as_str())
        .or_else(|| resp["actor"].as_str())
        .unwrap_or("-");
    let engine = resp["engine"].as_str().unwrap_or("-");
    let prev = resp["previous_session_id"].as_str().unwrap_or("(none)");
    if let Some(new_sid) = resp["new_session_id"].as_str() {
        format!(
            "session rotated: {target} [engine={engine}] previous={prev} new={new_sid} (old preserved read-only)"
        )
    } else {
        format!(
            "session rotated: {target} [engine={engine}] previous={prev} (preserved read-only; next turn starts fresh)"
        )
    }
}

pub(crate) fn parse_cli_handoff_args(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    if args.get(1).map(String::as_str) != Some("export") {
        return Err("usage");
    }
    let target = args
        .get(2)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('-'))
        .ok_or("missing_target")?
        .to_owned();
    let mut socket = default_desktop_socket_path();
    let mut engine: Option<String> = None;
    let mut search: Option<String> = None;
    let mut last: Option<usize> = None;
    let mut as_json = false;
    let mut i = 3usize;
    while i < args.len() {
        match args[i].as_str() {
            "--engine" => {
                i += 1;
                let e = args.get(i).ok_or("bad_arg")?.trim().to_ascii_lowercase();
                if !matches!(e.as_str(), "agy" | "codex" | "grok") {
                    return Err("bad_engine");
                }
                engine = Some(e);
            }
            "--search" => {
                i += 1;
                search = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--last" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<usize>()
                    .map_err(|_| "bad_arg")?;
                if n == 0 {
                    return Err("bad_arg");
                }
                last = Some(n);
            }
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((
        socket,
        DesktopIpcRequest::HandoffExport {
            target,
            engine,
            search,
            last,
        },
        as_json,
    ))
}

pub(crate) fn format_handoff_export_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "handoff export: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    resp["markdown"]
        .as_str()
        .unwrap_or("")
        .trim_end()
        .to_owned()
}

pub(crate) fn parse_cli_ir_args(args: &[String]) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    let sub = args.get(1).map(String::as_str).unwrap_or("");
    let target = args
        .get(2)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('-'))
        .ok_or("usage")?
        .to_owned();
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut query: Option<String> = None;
    let mut kind: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut last: Option<usize> = None;
    let mut from_seq: Option<u64> = None;
    let mut to_seq: Option<u64> = None;
    let mut include_tools = false;
    let mut refresh = false;
    let mut i = 3usize;
    while i < args.len() {
        match args[i].as_str() {
            "--query" | "-q" => {
                i += 1;
                query = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--kind" => {
                i += 1;
                kind = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--limit" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<usize>()
                    .map_err(|_| "bad_arg")?;
                if n == 0 {
                    return Err("bad_arg");
                }
                limit = Some(n);
            }
            "--last" => {
                i += 1;
                let n = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<usize>()
                    .map_err(|_| "bad_arg")?;
                if n == 0 {
                    return Err("bad_arg");
                }
                last = Some(n);
            }
            "--from-seq" => {
                i += 1;
                from_seq = Some(
                    args.get(i)
                        .ok_or("bad_arg")?
                        .parse::<u64>()
                        .map_err(|_| "bad_arg")?,
                );
            }
            "--to-seq" => {
                i += 1;
                to_seq = Some(
                    args.get(i)
                        .ok_or("bad_arg")?
                        .parse::<u64>()
                        .map_err(|_| "bad_arg")?,
                );
            }
            "--include-tools" => include_tools = true,
            "--refresh" => refresh = true,
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    let req = match sub {
        "search" => DesktopIpcRequest::IrSearch {
            target,
            query: query.ok_or("missing_query")?,
            kind,
            limit,
        },
        "show" => DesktopIpcRequest::IrShow {
            target,
            last,
            from_seq,
            to_seq,
            include_tools,
        },
        "inspect" => DesktopIpcRequest::IrInspect { target, refresh },
        _ => return Err("usage"),
    };
    Ok((socket, req, as_json))
}

pub(crate) fn format_ir_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "ir: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    if let Some(m) = resp.get("manifest") {
        return format!(
            "Canonical IR v{} · `{}`\n  Fidelity: {}\n  Events: {} (turns={}, tool_calls={}, stripped_envelopes={})\n  Lineage hops: {}",
            m["schema_version"],
            m["actor_id"].as_str().unwrap_or("-"),
            resp["fidelity_badge"].as_str().unwrap_or("-"),
            m["total_events"],
            m["total_turns"],
            m["tool_calls"],
            m["stripped_handoff_envelopes"],
            m["lineage"].as_array().map(|a| a.len()).unwrap_or(0)
        );
    }
    let mut lines = Vec::new();
    if let Some(arr) = resp["events"].as_array() {
        lines.push(format!(
            "Canonical IR · `{}` ({} events)",
            resp["target"].as_str().unwrap_or("-"),
            arr.len()
        ));
        for ev in arr {
            lines.push(format!(
                "  #{} [{}] {}: {}",
                ev["seq"],
                ev["engine"].as_str().unwrap_or("-"),
                ev["kind"].as_str().unwrap_or("-"),
                ev["text"].as_str().unwrap_or("")
            ));
        }
    }
    lines.join("\n")
}

pub(crate) fn parse_cli_teleport_args(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    let sub = args.get(1).map(String::as_str).unwrap_or("");
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut target_node: Option<String> = None;
    let mut target_owner: Option<String> = None;
    let mut target_clone_id: Option<String> = None;
    let mut attach_clone_id: Option<String> = None;
    let mut target_engine: Option<String> = None;
    let mut target_cwd: Option<String> = None;
    let mut target_thread_id: Option<u64> = None;
    let mut stage_only = false;
    let mut allow_degraded = false;
    let mut soak_hours: Option<u64> = None;
    let mut skip_engine_check = false;
    let mut output: Option<PathBuf> = None;
    let mut input: Option<PathBuf> = None;
    let mut owner: Option<String> = None;
    let mut passphrase_env: Option<String> = None;
    let mut activate = false;

    let first_pos = args
        .get(2)
        .map(String::as_str)
        .filter(|s| !s.starts_with('-'))
        .map(str::to_owned);
    let mut i = if sub == "status" {
        if first_pos.is_some() { 3 } else { 2 }
    } else if first_pos.is_some() {
        3
    } else {
        2
    };
    while i < args.len() {
        match args[i].as_str() {
            "--to" => {
                i += 1;
                target_node = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--owner" => {
                i += 1;
                let v = args.get(i).ok_or("bad_arg")?.clone();
                owner = Some(v.clone());
                target_owner = Some(v);
            }
            "--target-clone" => {
                i += 1;
                let v = args.get(i).ok_or("bad_arg")?.trim().to_owned();
                if v.is_empty() {
                    return Err("bad_arg");
                }
                target_clone_id = Some(v);
            }
            "--attach" => {
                i += 1;
                let v = args.get(i).ok_or("bad_arg")?.trim().to_owned();
                if v.is_empty() {
                    return Err("bad_arg");
                }
                attach_clone_id = Some(v);
            }
            "--engine" => {
                i += 1;
                target_engine = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--cwd" => {
                i += 1;
                target_cwd = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--thread-id" => {
                i += 1;
                target_thread_id = Some(
                    args.get(i)
                        .ok_or("bad_arg")?
                        .parse::<u64>()
                        .map_err(|_| "bad_arg")?,
                );
            }
            "--stage-only" => stage_only = true,
            "--allow-degraded" => allow_degraded = true,
            "--soak-hours" => {
                i += 1;
                let h = args
                    .get(i)
                    .ok_or("bad_arg")?
                    .parse::<u64>()
                    .map_err(|_| "bad_arg")?;
                if h == 0 {
                    return Err("bad_arg");
                }
                soak_hours = Some(h);
            }
            "--skip-engine-check" => skip_engine_check = true,
            "--output" | "-o" => {
                i += 1;
                output = Some(PathBuf::from(args.get(i).ok_or("bad_arg")?));
            }
            "--input" | "-i" => {
                i += 1;
                input = Some(PathBuf::from(args.get(i).ok_or("bad_arg")?));
            }
            "--passphrase-env" => {
                i += 1;
                passphrase_env = Some(args.get(i).ok_or("bad_arg")?.clone());
            }
            "--activate" => activate = true,
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }

    let req = match sub {
        "plan" => DesktopIpcRequest::TeleportPlan {
            clone_id: first_pos.ok_or("usage")?,
            target_node: target_node.ok_or("missing_target_node")?,
            target_owner,
            target_engine,
            target_cwd,
            skip_engine_check,
        },
        "run" => DesktopIpcRequest::TeleportRun {
            clone_id: first_pos.ok_or("usage")?,
            target_node: target_node.ok_or("missing_target_node")?,
            target_owner,
            target_engine,
            target_cwd,
            target_thread_id,
            stage_only,
            allow_degraded,
            soak_hours,
            skip_engine_check,
        },
        "verify" => DesktopIpcRequest::TeleportVerify {
            teleport_id: first_pos.ok_or("usage")?,
            skip_engine_check,
        },
        "cutover" => DesktopIpcRequest::TeleportCutover {
            teleport_id: first_pos.ok_or("usage")?,
            soak_hours,
        },
        "rollback" => DesktopIpcRequest::TeleportRollback {
            teleport_id: first_pos.ok_or("usage")?,
        },
        "commit" => DesktopIpcRequest::TeleportCommit {
            teleport_id: first_pos.ok_or("usage")?,
        },
        "export" => {
            let env_key = passphrase_env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("BATONBIRD_TELEPORT_PASSPHRASE");
            let passphrase = std::env::var(env_key).ok().filter(|s| !s.is_empty());
            DesktopIpcRequest::TeleportExport {
                clone_id: first_pos.ok_or("usage")?,
                output: output.ok_or("missing_output")?,
                passphrase_env,
                passphrase,
                target_engine,
                allow_degraded,
            }
        }
        "import" => {
            if attach_clone_id.is_some() && activate {
                return Err("bad_arg");
            }
            if attach_clone_id.is_none() && owner.is_none() {
                return Err("missing_owner");
            }
            let env_key = passphrase_env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("BATONBIRD_TELEPORT_PASSPHRASE");
            let passphrase = std::env::var(env_key).ok().filter(|s| !s.is_empty());
            DesktopIpcRequest::TeleportImport {
                input: input
                    .or_else(|| first_pos.map(PathBuf::from))
                    .ok_or("missing_input")?,
                owner,
                attach_clone_id,
                passphrase_env,
                passphrase,
                target_cwd: target_cwd.map(PathBuf::from),
                target_engine,
                target_thread_id,
                activate,
                skip_engine_check,
            }
        }
        "backfill" => DesktopIpcRequest::TeleportBackfill {
            clone_id: first_pos.ok_or("usage")?,
            target_node: target_node.ok_or("missing_target_node")?,
            target_clone_id: target_clone_id.ok_or("missing_target_clone")?,
            allow_degraded,
        },
        "status" => DesktopIpcRequest::TeleportStatus {
            teleport_id: first_pos,
        },
        _ => return Err("usage"),
    };
    Ok((socket, req, as_json))
}

pub(crate) fn format_teleport_human(resp: &Value) -> String {
    let append_compat = |lines: &mut Vec<String>, compat: &Value| {
        if compat["is_cross_os"] == true {
            lines.push(format!(
                "  Cross-OS: {} -> {}",
                compat["source_os"].as_str().unwrap_or("?"),
                compat["target_os"].as_str().unwrap_or("?")
            ));
        }
        if let Some(budget) = compat.get("engine_input_budget")
            && let Some(detail) = budget["detail"].as_str()
        {
            lines.push(format!(
                "  Engine Budget [{}]: {detail}",
                budget["severity"].as_str().unwrap_or("ok")
            ));
        }
        if let Some(adv) = compat["encoding_advisory"].as_str() {
            lines.push(format!("  Encoding: {adv}"));
        }
        if let Some(findings) = compat["findings"].as_array() {
            for f in findings {
                let icon = if f["severity"].as_str() == Some("red") {
                    "🔴"
                } else {
                    "🟡"
                };
                let loc = match (f["path"].as_str(), f["line"].as_u64()) {
                    (Some(p), Some(ln)) => format!("{p}:{ln}"),
                    (Some(p), None) => p.to_owned(),
                    _ => "-".to_owned(),
                };
                let mut line = format!(
                    "    {icon} [{}] {loc}: {}",
                    f["code"].as_str().unwrap_or("-"),
                    f["detail"].as_str().unwrap_or("")
                );
                if let Some(hint) = f["hint"].as_str() {
                    line.push_str(&format!(" (hint: {hint})"));
                }
                lines.push(line);
            }
        }
    };
    let append_verify = |lines: &mut Vec<String>, vr: &Value| {
        if let Some(checks) = vr["checks"].as_array() {
            lines.push(format!(
                "  Verification Gate: {}",
                if vr["passed"] == true { "PASS" } else { "FAIL" }
            ));
            for c in checks {
                lines.push(format!(
                    "    T{} {} {} — {}",
                    c["tier"],
                    if c["ok"] == true { "✅" } else { "❌" },
                    c["name"].as_str().unwrap_or("-"),
                    c["detail"].as_str().unwrap_or("")
                ));
            }
        }
    };

    if resp["ok"] != true {
        let mut lines = vec![format!(
            "teleport: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        )];
        if let Some(badge) = resp["fidelity_badge"].as_str() {
            lines.push(format!("  Fidelity: {badge}"));
        }
        if let Some(expl) = resp["fidelity_explanation"].as_str() {
            lines.push(format!("  Note: {expl}"));
        }
        if resp.get("source_trust_domain").is_some()
            || resp.get("target_trust_domain").is_some()
            || resp.get("allowed_trust_domains").is_some()
        {
            let src_d = resp["source_trust_domain"].as_str().unwrap_or("-");
            let dst_d = resp["target_trust_domain"].as_str().unwrap_or("-");
            lines.push(format!("  Trust domain: source={src_d}, target={dst_d}"));
            if let Some(arr) = resp["allowed_trust_domains"].as_array() {
                let allowed: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
                lines.push(format!("  Allowed trust domains: [{}]", allowed.join(", ")));
            }
        }
        if let Some(plan) = resp.get("plan") {
            if let Some(arr) = plan["manual_required"].as_array() {
                let items: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
                if !items.is_empty() {
                    lines.push(format!("  ⚠️ Manual required: {}", items.join(", ")));
                }
            }
            if let Some(compat) = plan.get("cross_os_compat") {
                append_compat(&mut lines, compat);
            }
        }
        if let Some(vr) = resp.get("verify_report") {
            append_verify(&mut lines, vr);
        }
        return lines.join("\n");
    }
    let mut lines = Vec::new();
    if let Some(id) = resp["teleport_id"].as_str() {
        lines.push(format!(
            "Teleport `{id}` · phase={}",
            resp["phase"].as_str().unwrap_or("planned")
        ));
    } else if resp["mode"].as_str() == Some("backfill") {
        lines.push(format!(
            "Teleport IR backfill into `{}`: {} -> {} (+{} added, incoming={})",
            resp["target_clone_id"].as_str().unwrap_or("-"),
            resp["prior_events"].as_u64().unwrap_or(0),
            resp["merged_events"].as_u64().unwrap_or(0),
            resp["added_events"].as_u64().unwrap_or(0),
            resp["incoming_events"].as_u64().unwrap_or(0),
        ));
    } else if let Some(bid) = resp["bundle_id"].as_str() {
        lines.push(format!("Teleport bundle `{bid}` exported"));
    } else if let Some(recs) = resp["records"].as_array() {
        lines.push(format!("Teleport records ({}):", recs.len()));
        for r in recs {
            lines.push(format!(
                "  - `{}` {} -> {} [{}] phase={} epoch={}",
                r["teleport_id"].as_str().unwrap_or("-"),
                r["source_node"].as_str().unwrap_or("-"),
                r["target_node"].as_str().unwrap_or("-"),
                r["fidelity"].as_str().unwrap_or("-"),
                r["phase"].as_str().unwrap_or("-"),
                r["fencing_epoch"]
            ));
        }
        return lines.join("\n");
    } else {
        lines.push("Teleport OK".to_owned());
    }
    if let Some(badge) = resp["fidelity_badge"].as_str() {
        lines.push(format!("  Fidelity: {badge}"));
    }
    if let Some(expl) = resp["fidelity_explanation"].as_str() {
        lines.push(format!("  {expl}"));
    }
    for (label, key) in [
        ("✅ Satisfied", "satisfied"),
        ("📦 Auto-carry", "auto_carry"),
        ("⚠️ Manual required", "manual_required"),
    ] {
        if let Some(arr) = resp[key].as_array() {
            let items: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
            if !items.is_empty() {
                lines.push(format!("  {label}: {}", items.join(", ")));
            }
        }
    }
    if let Some(compat) = resp.get("cross_os_compat") {
        append_compat(&mut lines, compat);
    }
    if let Some(vr) = resp.get("verify_report") {
        append_verify(&mut lines, vr);
    }
    lines.join("\n")
}

pub(crate) fn parse_cli_ingress_command(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    parse_cli_ingress_command_with_stdin(args, || {
        use std::io::Read;
        let mut buf = String::new();
        std::io::stdin()
            .lock()
            .read_to_string(&mut buf)
            .map_err(|_| "stdin_read")?;
        Ok(buf)
    })
}

pub(crate) fn parse_cli_ingress_command_with_stdin<F>(
    args: &[String],
    read_stdin: F,
) -> Result<(PathBuf, DesktopIpcRequest, bool)>
where
    F: FnOnce() -> Result<String>,
{
    if args.get(1).map(String::as_str) != Some("test-header") {
        return Err("usage");
    }
    let mut socket = default_desktop_socket_path();
    let mut token_id: Option<String> = None;
    let mut positional_header: Option<String> = None;
    let mut use_stdin = false;
    let mut as_json = false;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--stdin" => use_stdin = true,
            "--json" => as_json = true,
            "--token" => {
                i += 1;
                let tid = args.get(i).ok_or("bad_arg")?.trim();
                if tid.is_empty() {
                    return Err("bad_arg");
                }
                token_id = Some(tid.to_owned());
            }
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            s if s.starts_with('-') => return Err("unknown_flag"),
            s => {
                if positional_header.is_some() {
                    return Err("bad_arg");
                }
                positional_header = Some(s.to_owned());
            }
        }
        i += 1;
    }
    let header = match (positional_header, use_stdin) {
        (Some(_), true) => return Err("bad_arg"),
        (None, false) => return Err("missing_header"),
        (Some(h), false) => h,
        (None, true) => read_stdin()?,
    };
    Ok((
        socket,
        DesktopIpcRequest::IngressTestHeader { header, token_id },
        as_json,
    ))
}

pub(crate) fn format_ingress_test_header_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "ingress test-header: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let matched = resp["matched"].as_bool().unwrap_or(false);
    let target_id = resp["target_id"].as_str().unwrap_or("-");
    let target_kind = resp["target_kind"].as_str().unwrap_or("-");
    let channel_id = resp["channel_id"].as_str().unwrap_or("-");
    let hdr_hit = resp["hdr_hit"].as_str().unwrap_or("-");
    let hdr_thread = resp["hdr_thread"].as_bool().unwrap_or(false);
    let hdr_remote_hint = resp["hdr_remote_hint"].as_bool().unwrap_or(false);
    let remote_clones_seen = resp["remote_clones_seen"].as_u64().unwrap_or(0);
    format!(
        "ingress test-header: matched={matched} target_id={target_id} target_kind={target_kind} channel_id={channel_id} hdr_hit={hdr_hit} hdr_thread={hdr_thread} hdr_remote_hint={hdr_remote_hint} remote_clones_seen={remote_clones_seen}"
    )
}

pub(crate) fn parse_cli_members_args(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    let actor = args
        .get(1)
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('-'))
        .ok_or("missing_actor")?
        .to_owned();
    let mut socket = default_desktop_socket_path();
    let mut channel: Option<String> = None;
    let mut include_bots = false;
    let mut refresh = false;
    let mut as_json = false;
    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--channel" => {
                i += 1;
                let ch = args.get(i).ok_or("bad_arg")?.trim();
                if ch.is_empty() {
                    return Err("bad_arg");
                }
                channel = Some(ch.to_owned());
            }
            "--include-bots" => include_bots = true,
            "--refresh" => refresh = true,
            "--json" => as_json = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((
        socket,
        DesktopIpcRequest::Members {
            actor,
            channel,
            include_bots,
            refresh,
        },
        as_json,
    ))
}

pub(crate) fn format_members_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "members: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let actor = resp["actor"].as_str().unwrap_or("-");
    let channel_id = resp["channel_id"].as_str().unwrap_or("-");
    let surface = resp["surface"].as_str().unwrap_or("-");
    let cached = resp["cached"].as_bool().unwrap_or(false);
    let mut lines = vec![format!(
        "members: actor={actor} channel_id={channel_id} surface={surface} cached={cached}"
    )];
    if let Some(arr) = resp["members"].as_array() {
        for m in arr {
            let uid = m["uid"].as_str().unwrap_or("-");
            let display = m["display_name"].as_str().unwrap_or("-");
            let mut tags: Vec<&str> = Vec::new();
            if m["is_owner"] == true {
                tags.push("owner");
            }
            if m["is_delegate"] == true {
                tags.push("delegate");
            }
            if m["is_bot"] == true {
                tags.push("bot");
            }
            if m["is_allowed_sender"] == true {
                tags.push("allowed_sender");
            }
            match m["in_guild"].as_bool() {
                Some(false) => tags.push("not_in_guild"),
                None => tags.push("lookup_transient"),
                Some(true) => {}
            }
            let tag_str = if tags.is_empty() {
                "-".to_owned()
            } else {
                tags.join(",")
            };
            if let Some(ak) = m["actor_key"].as_str().filter(|s| !s.is_empty()) {
                lines.push(format!("  {uid}  {display}  [{tag_str}]  actor={ak}"));
            } else {
                lines.push(format!("  {uid}  {display}  [{tag_str}]"));
            }
        }
    }
    if resp["truncated"] == true {
        lines.push("  (truncated: capped at 32 candidates)".to_owned());
    }
    lines.join("\n")
}

pub(crate) fn parse_cli_wake_command(
    args: &[String],
) -> Result<(PathBuf, DesktopIpcRequest, bool)> {
    parse_cli_wake_command_with_stdin(args, || {
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|_| "stdin_read")?;
        Ok(buf)
    })
}

pub(crate) fn parse_cli_wake_command_with_stdin<F>(
    args: &[String],
    read_stdin: F,
) -> Result<(PathBuf, DesktopIpcRequest, bool)>
where
    F: FnOnce() -> Result<String>,
{
    let action = args.get(1).map(String::as_str).ok_or("usage")?;
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    match action {
        "add" => {
            let mut from: Option<String> = None;
            let mut to: Option<String> = None;
            let mut at: Option<String> = None;
            let mut in_secs: Option<u64> = None;
            let mut intent: Option<String> = None;
            let mut title: Option<String> = None;
            let mut body: Option<String> = None;
            let mut use_stdin = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--from" => {
                        i += 1;
                        from = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--to" => {
                        i += 1;
                        to = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--at" => {
                        i += 1;
                        at = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--in" => {
                        i += 1;
                        let secs = args
                            .get(i)
                            .ok_or("bad_arg")?
                            .parse::<u64>()
                            .map_err(|_| "bad_arg")?;
                        in_secs = Some(secs);
                    }
                    "--intent" => {
                        i += 1;
                        intent = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--title" => {
                        i += 1;
                        title = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--body" => {
                        i += 1;
                        let val = args.get(i).ok_or("bad_arg")?;
                        if val == "-" {
                            use_stdin = true;
                        } else {
                            body = Some(val.clone());
                        }
                    }
                    "--stdin" => use_stdin = true,
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    "--json" => as_json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            let from = from
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .ok_or("missing_from")?;
            if at.is_some() == in_secs.is_some() {
                return Err("bad_wake_time");
            }
            if use_stdin && body.is_some() {
                return Err("bad_arg");
            }
            let body = if use_stdin {
                read_stdin()?
            } else {
                body.ok_or("missing_text")?
            };
            if body.trim().is_empty() {
                return Err("missing_text");
            }
            Ok((
                socket,
                DesktopIpcRequest::WakeAdd {
                    from,
                    to,
                    at,
                    in_secs,
                    intent,
                    title,
                    body,
                },
                as_json,
            ))
        }
        "list" => {
            let mut actor: Option<String> = None;
            let mut all = false;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--actor" => {
                        i += 1;
                        actor = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--all" => all = true,
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    "--json" => as_json = true,
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            Ok((socket, DesktopIpcRequest::WakeList { actor, all }, as_json))
        }
        "cancel" => {
            let mut id: Option<String> = None;
            let mut i = 2usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--id" => {
                        i += 1;
                        id = Some(args.get(i).ok_or("bad_arg")?.clone());
                    }
                    "--socket" => {
                        i += 1;
                        socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
                    }
                    "--json" => as_json = true,
                    arg if !arg.starts_with('-') && id.is_none() => {
                        id = Some(arg.to_owned());
                    }
                    _ => return Err("unknown_flag"),
                }
                i += 1;
            }
            let id = id
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .ok_or("missing_wake_id")?;
            Ok((socket, DesktopIpcRequest::WakeCancel { id }, as_json))
        }
        _ => Err("usage"),
    }
}

pub(crate) fn format_wake_add_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "wake add: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let id = resp["id"].as_str().unwrap_or("-");
    let from = resp["from"].as_str().unwrap_or("-");
    let to = resp["to"].as_str().unwrap_or("-");
    let fire_at_utc = resp["fire_at_utc"].as_str().unwrap_or("-");
    let delay = resp["delay_secs"].as_i64().unwrap_or(0);
    format!("wake scheduled: {id} ({from} -> {to}) at {fire_at_utc} (in {delay}s)")
}

pub(crate) fn format_wake_list_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "wake list: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let Some(items) = resp["wakes"].as_array() else {
        return "wakes: (none)".to_owned();
    };
    if items.is_empty() {
        return "wakes: (none)".to_owned();
    }
    let mut lines = Vec::with_capacity(items.len());
    for w in items {
        let id = w["id"].as_str().unwrap_or("-");
        let status = w["status"].as_str().unwrap_or("-");
        let from = w["from"].as_str().unwrap_or("-");
        let to = w["to"].as_str().unwrap_or("-");
        let fire_at_utc = w["fire_at_utc"].as_str().unwrap_or("-");
        let title = w["title"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|t| format!(" · {t}"))
            .unwrap_or_default();
        lines.push(format!(
            "{id} [{status}] {from} -> {to} @ {fire_at_utc}{title}"
        ));
    }
    lines.join("\n")
}

pub(crate) fn format_wake_cancel_human(resp: &Value) -> String {
    if resp["ok"] != true {
        return format!(
            "wake cancel: error ({})",
            resp["error"].as_str().unwrap_or("unknown")
        );
    }
    let id = resp["id"].as_str().unwrap_or("-");
    let status = resp["status"].as_str().unwrap_or("cancelled");
    format!("wake cancelled: {id} [{status}]")
}

pub(crate) fn parse_cli_status_args(args: &[String]) -> Result<(PathBuf, bool, bool)> {
    let mut socket = default_desktop_socket_path();
    let mut as_json = false;
    let mut show_stats = false;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--json" => as_json = true,
            "--stats" => show_stats = true,
            "--socket" => {
                i += 1;
                socket = PathBuf::from(args.get(i).ok_or("bad_arg")?);
            }
            _ => return Err("unknown_flag"),
        }
        i += 1;
    }
    Ok((socket, as_json, show_stats))
}

pub(crate) fn format_uptime(secs: u64) -> String {
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let rem = secs % 60;
    if days > 0 {
        format!("{days}d {hours}h {mins}m")
    } else if hours > 0 {
        format!("{hours}h {mins}m {rem}s")
    } else if mins > 0 {
        format!("{mins}m {rem}s")
    } else {
        format!("{rem}s")
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn format_status_human(resp: &Value) -> String {
    format_status_human_ext(resp, false)
}

pub(crate) fn format_status_human_ext(resp: &Value, show_stats: bool) -> String {
    let healthy = resp["healthy"].as_bool().unwrap_or(false);
    let idle = resp["idle"].as_bool().unwrap_or(false);
    let legacy_ok = resp["legacy_guard_ok"].as_bool().unwrap_or(false);
    let pid = resp["pid"].as_u64().unwrap_or(0);
    let uptime = format_uptime(resp["uptime_secs"].as_u64().unwrap_or(0));
    let health_badge = if healthy { "HEALTHY" } else { "DEGRADED" };
    let idle_badge = if idle { "IDLE" } else { "BUSY" };
    let mut lines = vec![
        format!(
            "batonbird-daemon [{health_badge}] pid={pid} uptime={uptime} state={idle_badge} legacy_guard={}",
            if legacy_ok { "ok" } else { "conflict" }
        ),
        format!("socket: {}", resp["socket"].as_str().unwrap_or("-")),
    ];
    if let Some(admins) = resp["trusted_admin_bots"].as_array()
        && !admins.is_empty()
    {
        let list: Vec<&str> = admins.iter().filter_map(Value::as_str).collect();
        if !list.is_empty() {
            lines.push(format!("trusted_admin_bots: {}", list.join(", ")));
        }
    }
    if let Some(fed) = resp.get("federation")
        && fed["enabled"] == true
    {
        let node_id = fed["node_id"].as_str().unwrap_or("-");
        let listen = fed["listen_addr"].as_str().unwrap_or("-");
        if fed["listener_bound"] == true {
            let rebinds = fed["rebind_count"].as_u64().unwrap_or(0);
            if rebinds > 0 {
                lines.push(format!(
                    "federation: {node_id} listening on {listen} (rebinds={rebinds})"
                ));
            } else {
                lines.push(format!("federation: {node_id} listening on {listen}"));
            }
        } else {
            let err = fed["last_bind_error"].as_str().unwrap_or("unknown");
            let attempts = fed["bind_attempts"].as_u64().unwrap_or(0);
            lines.push(format!(
                "federation: {node_id} UNBOUND on {listen} (error={err}, attempts={attempts})"
            ));
        }
    }
    if let Some(bots) = resp["bots"].as_array() {
        lines.push("bots:".to_owned());
        for b in bots {
            let key = b["actor_key"].as_str().unwrap_or("-");
            let status = if b["online"].as_bool().unwrap_or(false) {
                "online"
            } else {
                "offline"
            };
            let live_flag = if b["has_live_route"].as_bool().unwrap_or(false) {
                "live"
            } else {
                "standby"
            };
            let reconnects = b["reconnects"].as_u64().unwrap_or(0);
            lines.push(format!(
                "  - {key}: {status} ({live_flag}, reconnects={reconnects})"
            ));
        }
    }
    if let Some(lanes) = resp["lanes"].as_array() {
        lines.push("lanes:".to_owned());
        for l in lanes {
            let key = l["lane_key"].as_str().unwrap_or("-");
            let bot = l["bot"].as_str().unwrap_or("-");
            let mode = l["mode"].as_str().unwrap_or("-");
            let surface = l["surface"].as_str().unwrap_or("-");
            let runtime = l["runtime"].as_str().unwrap_or("-");
            let queued = l["queued"].as_u64().unwrap_or(0);
            let in_flight = if l["in_flight"].as_bool().unwrap_or(false) {
                "in_flight"
            } else {
                "idle"
            };
            let mut flags = Vec::new();
            if l["require_mention"].as_bool().unwrap_or(false) {
                flags.push("require_mention");
            }
            if l["sandbox"].as_bool().unwrap_or(false) {
                flags.push("sandbox");
            }
            let suffix = if flags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", flags.join(","))
            };
            let stats_suffix = if show_stats {
                let ok = l["turns_ok"].as_u64().unwrap_or(0);
                let err = l["turns_err"].as_u64().unwrap_or(0);
                let streak = l["consecutive_err"].as_u64().unwrap_or(0);
                format!(" ok={ok} err={err} streak={streak}")
            } else {
                String::new()
            };
            lines.push(format!(
                "  - {key} ({bot}): mode={mode} surface={surface} runtime={runtime} queued={queued} {in_flight}{suffix}{stats_suffix}"
            ));
        }
    }
    if let Some(desktop) = resp["desktop"].as_array()
        && !desktop.is_empty()
    {
        lines.push("desktop_pull:".to_owned());
        for d in desktop {
            let bot = d["bot"].as_str().unwrap_or("-");
            let consumer = if d["waiter_online"].as_bool().unwrap_or(false) {
                "online"
            } else {
                "offline"
            };
            let pending = d["pending"].as_u64().unwrap_or(0);
            let in_flight = d["in_flight"]
                .as_u64()
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_owned());
            let trace = if d["active_trace"].as_bool().unwrap_or(false) {
                "active"
            } else {
                "none"
            };
            lines.push(format!(
                "  - {bot}: consumer={consumer} pending={pending} in_flight={in_flight} trace={trace}"
            ));
        }
    }
    if let Some(clones) = resp["in_flight_clones"].as_array()
        && !clones.is_empty()
    {
        let ids: Vec<&str> = clones.iter().filter_map(Value::as_str).collect();
        if !ids.is_empty() {
            lines.push(format!("in_flight_clones: {}", ids.join(", ")));
        }
    }
    if show_stats && let Some(rs) = resp.get("runtime_stats").and_then(Value::as_object) {
        let g = |k: &str| rs.get(k).and_then(Value::as_u64).unwrap_or(0);
        lines.push(format!(
            "stats: trace(post={}/{} edit={}/{} del={}/{} stale={} orphan={}) mirror(sent={} fail={} skip={}) rotations={} ingress={} stt(ok={} retry={} 429={} fail_open={}) live_renames={}",
            g("trace_post_ok"),
            g("trace_post_fail"),
            g("trace_edit_ok"),
            g("trace_edit_fail"),
            g("trace_delete_ok"),
            g("trace_delete_fail"),
            g("trace_stale_collapsed"),
            g("trace_orphan_recovered"),
            g("mirror_sent"),
            g("mirror_fail"),
            g("mirror_skipped"),
            g("stdout_rotations"),
            g("ingress_accepted"),
            g("stt_ok"),
            g("stt_retries"),
            g("stt_429"),
            g("stt_fail_open"),
            g("live_renames"),
        ));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[cfg(unix)]
    use std::fs;

    #[cfg(unix)]
    #[test]
    fn three_bot_config_with_desktop_pull_validates_and_parses_cli_commands() {
        use std::os::unix::fs::PermissionsExt;
        let dir =
            std::env::temp_dir().join(format!("batonbird-daemon-3bot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("daemon.json");
        let transcript = dir.join("transcript.jsonl");
        let doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "desktop_socket": dir.join("desktop.sock"),
            "bots": [
                {"actor_key": "batonbird", "bot": 2, "keychain_service": "svc", "keychain_account": "bb"},
                {"actor_key": "lead-ops", "bot": 20, "keychain_service": "svc", "keychain_account": "vic"},
                {"actor_key": "lead-main", "bot": 30, "keychain_service": "svc", "keychain_account": "aa"}
            ],
            "routes": [
                {
                    "lane_key": "bb-solo",
                    "channel": 100,
                    "bot_actor": "batonbird",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                    }
                },
                {
                    "lane_key": "vic-solo",
                    "channel": 200,
                    "bot_actor": "lead-ops",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "agy",
                        "cwd": dir,
                        "executable": "/usr/bin/true",
                        "conversation": "22222222-3333-4444-5555-666666666666",
                        "profile": 8,
                        "worker": 9,
                        "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
                    }
                },
                {
                    "lane_key": "lead-main-solo",
                    "channel": 300,
                    "bot_actor": "lead-main",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-main"),
                        "conversation": "33333333-4444-5555-6666-777777777777",
                        "transcript_path": transcript,
                        "workspace_root": dir,
                        "offline_notice_delay_secs": 3
                    }
                },
                {
                    "lane_key": "lead-main-collab",
                    "channel": 500,
                    "bot_actor": "lead-main",
                    "surface": {"kind": "private_collab", "peers": ["batonbird"]},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": dir.join("q-lead-main"),
                        "conversation": "33333333-4444-5555-6666-777777777777"
                    }
                }
            ]
        });
        fs::write(&cfg_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();
        let summary = super::super::check::offline_check(&cfg_path).unwrap();
        assert_eq!(summary["bots"], 3);
        assert_eq!(summary["active_routes"], 4);

        let args_wait: Vec<String> = ["wait", "lead-main", "--replace", "--timeout", "30"]
            .iter()
            .map(|s| (*s).to_owned())
            .collect();
        let (_, req_wait) = parse_cli_ipc_command(&args_wait).unwrap();
        assert!(matches!(
            req_wait,
            DesktopIpcRequest::Wait {
                ref bot,
                replace: true,
                timeout_secs: Some(30),
            } if bot == "lead-main"
        ));

        let args_reply: Vec<String> = [
            "reply",
            "lead-main",
            "--channel",
            "collab",
            "--reply-to",
            "999",
            "--mention-bot",
            "2",
            "--silent",
            "--text",
            "收到",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let (_, req_reply) = parse_cli_ipc_command(&args_reply).unwrap();
        assert!(matches!(
            req_reply,
            DesktopIpcRequest::Send {
                ref bot,
                is_reply: true,
                silent: true,
                mention_bot: Some(2),
                reply_to: Some(999),
                ..
            } if bot == "lead-main"
        ));

        let args_prog: Vec<String> = [
            "progress",
            "lead-main",
            "--for",
            "999",
            "--text",
            "正在核对",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let (_, req_prog) = parse_cli_ipc_command(&args_prog).unwrap();
        assert!(matches!(
            req_prog,
            DesktopIpcRequest::Progress {
                ref bot,
                for_msg: Some(999),
                ..
            } if bot == "lead-main"
        ));

        let args_prog_no_for: Vec<String> = ["progress", "lead-main", "--text", "阶段 2/5"]
            .iter()
            .map(|s| (*s).to_owned())
            .collect();
        let (_, req_prog_no_for) = parse_cli_ipc_command(&args_prog_no_for).unwrap();
        assert!(matches!(
            req_prog_no_for,
            DesktopIpcRequest::Progress {
                ref bot,
                for_msg: None,
                ref text,
            } if bot == "lead-main" && text == "阶段 2/5"
        ));

        let args_badge: Vec<String> = ["send", "lead-main", "--badge-only", "--text", "日报"]
            .iter()
            .map(|s| (*s).to_owned())
            .collect();
        let (_, req_badge) = parse_cli_ipc_command(&args_badge).unwrap();
        assert!(matches!(
            req_badge,
            DesktopIpcRequest::Send {
                badge_only: true,
                silent: false,
                ..
            }
        ));
        assert_eq!(
            parse_cli_ipc_command(
                &[
                    "send",
                    "lead-main",
                    "--badge-only",
                    "--silent",
                    "--text",
                    "x"
                ]
                .iter()
                .map(|s| (*s).to_owned())
                .collect::<Vec<_>>()
            )
            .unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_ipc_command(
                &[
                    "send",
                    "lead-main",
                    "--badge-only",
                    "--mention-bot",
                    "2",
                    "--text",
                    "x"
                ]
                .iter()
                .map(|s| (*s).to_owned())
                .collect::<Vec<_>>()
            )
            .unwrap_err(),
            "bad_arg"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn peer_send_cli_parses_all_flags_and_rejects_bad_intent_or_thread() {
        let args: Vec<String> = [
            "peer",
            "send",
            "--from",
            "lead-main",
            "--to",
            "batonbird",
            "--intent",
            "dispatch",
            "--thread",
            "task-phase-3",
            "--body",
            "请开始执行",
            "--silent",
            "--socket",
            "/tmp/bb.sock",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let (sock, req) = parse_cli_ipc_command(&args).unwrap();
        assert_eq!(sock, PathBuf::from("/tmp/bb.sock"));
        assert!(matches!(
            req,
            DesktopIpcRequest::PeerSend {
                ref from,
                ref to,
                ref intent,
                ref thread,
                ref text,
                silent: true,
            } if from == "lead-main"
                && to == "batonbird"
                && intent == "dispatch"
                && thread.as_deref() == Some("task-phase-3")
                && text == "请开始执行"
        ));

        let bad_intent: Vec<String> = [
            "peer", "send", "--from", "a", "--to", "b", "--intent", "bogus", "--body", "hi",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        assert_eq!(
            parse_cli_ipc_command(&bad_intent).unwrap_err(),
            "bad_intent"
        );

        let bad_thread: Vec<String> = [
            "peer", "send", "--from", "a", "--to", "b", "--intent", "notify", "--thread",
            "bad\nid", "--body", "hi",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        assert_eq!(
            parse_cli_ipc_command(&bad_thread).unwrap_err(),
            "bad_thread"
        );
    }

    #[test]
    fn clone_cli_parses_spawn_list_link_unlink_archive_revive() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req, _) = parse_cli_clone_command(&args(&[
            "clone",
            "spawn",
            "--owner",
            "lead-main",
            "--name",
            "专项排查",
            "--engine",
            "codex",
            "--model",
            "gpt-6.3-astra",
            "--effort",
            "high",
            "--brief",
            "检查日志",
        ]))
        .unwrap();
        assert!(matches!(
            req,
            DesktopIpcRequest::CloneSpawn {
                ref owner,
                ref name,
                ref engine,
                ref model,
                ref effort,
                ref brief,
                ..
            } if owner == "lead-main"
                && name == "专项排查"
                && engine == "codex"
                && model.as_deref() == Some("gpt-6.3-astra")
                && effort.as_deref() == Some("high")
                && brief == "检查日志"
        ));

        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "spawn",
                "--owner",
                "lead-main",
                "--name",
                "x",
                "--engine",
                "invalid",
                "--brief",
                "hi"
            ]))
            .unwrap_err(),
            "bad_engine"
        );

        let (_, list_req, as_json) =
            parse_cli_clone_command(&args(&["clone", "list", "--owner", "lead-main", "--all"]))
                .unwrap();
        assert!(!as_json);
        assert!(matches!(
            list_req,
            DesktopIpcRequest::CloneList { ref owner, all: true } if owner.as_deref() == Some("lead-main")
        ));

        let (_, link_req, _) =
            parse_cli_clone_command(&args(&["clone", "link", "c1", "c2"])).unwrap();
        assert!(matches!(
            link_req,
            DesktopIpcRequest::CloneLink { ref clone_a, ref clone_b } if clone_a == "c1" && clone_b == "c2"
        ));

        let (_, unlink_req, _) =
            parse_cli_clone_command(&args(&["clone", "unlink", "c1", "c2"])).unwrap();
        assert!(matches!(
            unlink_req,
            DesktopIpcRequest::CloneUnlink { ref clone_a, ref clone_b } if clone_a == "c1" && clone_b == "c2"
        ));

        let (_, arch_req, _) = parse_cli_clone_command(&args(&[
            "clone",
            "archive",
            "c1",
            "--summary",
            "已完成并沉淀经验",
        ]))
        .unwrap();
        assert!(matches!(
            arch_req,
            DesktopIpcRequest::CloneArchive { ref clone_id, ref summary }
                if clone_id == "c1" && summary.as_deref() == Some("已完成并沉淀经验")
        ));

        let (_, rev_req, _) = parse_cli_clone_command(&args(&["clone", "revive", "c1"])).unwrap();
        assert!(matches!(
            rev_req,
            DesktopIpcRequest::CloneRevive { ref clone_id } if clone_id == "c1"
        ));
    }

    #[test]
    fn clone_adopt_cli_parses_both_modes_and_rejects_conflicts() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req_a, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-main",
            "--name",
            "DemoProject",
            "--thread-id",
            "1000000000000000001",
            "--slug",
            "demo-project",
            "--engine",
            "codex",
            "--session-id",
            "sess-abc-123",
            "--fork",
        ]))
        .unwrap();
        assert!(matches!(
            req_a,
            DesktopIpcRequest::CloneAdopt {
                ref owner,
                ref name,
                thread_id: Some(1000000000000000001),
                ref slug,
                ref engine,
                ref session_id,
                fork: true,
                desktop_actor: None,
                ..
            } if owner == "lead-main"
                && name == "DemoProject"
                && slug.as_deref() == Some("demo-project")
                && engine.as_deref() == Some("codex")
                && session_id.as_deref() == Some("sess-abc-123")
        ));

        let (_, req_b, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-work",
            "--name",
            "账单同步",
            "--desktop-actor",
            "billing-sync",
            "--cwd",
            "/tmp/billing",
            "--trust-domain",
            "company",
        ]))
        .unwrap();
        assert!(matches!(
            req_b,
            DesktopIpcRequest::CloneAdopt {
                ref owner,
                ref desktop_actor,
                ref trust_domain,
                engine: None,
                fork: false,
                ..
            } if owner == "lead-work"
                && desktop_actor.as_deref() == Some("billing-sync")
                && trust_domain.as_deref() == Some("company")
        ));

        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "adopt",
                "--owner",
                "lead-main",
                "--name",
                "bad",
                "--desktop-actor",
                "ai-matrix",
                "--engine",
                "codex",
                "--session-id",
                "s1",
            ]))
            .unwrap_err(),
            "adopt_mode_conflict"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "adopt",
                "--owner",
                "lead-main",
                "--name",
                "bad"
            ]))
            .unwrap_err(),
            "missing_adopt_mode"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "adopt",
                "--owner",
                "lead-main",
                "--name",
                "agy-fork",
                "--engine",
                "agy",
                "--session-id",
                "11111111-2222-3333-4444-555555555555",
                "--fork",
                "--transport",
                "one_shot",
            ]))
            .unwrap_err(),
            "fork_unsupported_for_agy"
        );
        let (_, req_default_fork, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-main",
            "--name",
            "agy-fork-default",
            "--engine",
            "agy",
            "--session-id",
            "11111111-2222-3333-4444-555555555555",
            "--fork",
        ]))
        .unwrap();
        assert!(matches!(
            req_default_fork,
            DesktopIpcRequest::CloneAdopt {
                fork: true,
                transport: None,
                ..
            }
        ));
        let (_, req_acp_fork, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-main",
            "--name",
            "agy-fork-acp",
            "--engine",
            "agy",
            "--session-id",
            "11111111-2222-3333-4444-555555555555",
            "--fork",
            "--transport",
            "persistent",
        ]))
        .unwrap();
        assert!(matches!(
            req_acp_fork,
            DesktopIpcRequest::CloneAdopt {
                fork: true,
                transport: Some(ref t),
                ..
            } if t == "persistent"
        ));
    }

    #[test]
    fn clone_switch_cli_parses_and_validates() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req, _) = parse_cli_clone_command(&args(&[
            "clone",
            "switch",
            "clone-lead-main-abc123",
            "--engine",
            "codex",
            "--model",
            "gpt-5.4",
            "--effort",
            "high",
        ]))
        .unwrap();
        assert!(matches!(
            req,
            DesktopIpcRequest::CloneSwitch {
                ref clone_id,
                ref engine,
                ref model,
                ref effort,
                ..
            } if clone_id == "clone-lead-main-abc123"
                && engine == "codex"
                && model.as_deref() == Some("gpt-5.4")
                && effort.as_deref() == Some("high")
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "switch", "c1"])).unwrap_err(),
            "missing_engine"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "switch", "c1", "--engine", "openai"]))
                .unwrap_err(),
            "bad_engine"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone", "switch", "c1", "--engine", "grok", "--effort", "turbo"
            ]))
            .unwrap_err(),
            "bad_effort"
        );
        // All JSON-returning clone subcommands accept explicit `--json` idempotently.
        for cmd in [
            vec![
                "clone", "switch", "c1", "--engine", "agy", "--model", "m", "--json",
            ],
            vec!["clone", "transport", "c1", "one_shot", "--json"],
            vec!["clone", "rename", "c1", "--name", "New", "--json"],
            vec!["clone", "archive", "c1", "--json"],
            vec!["clone", "revive", "c1", "--json"],
            vec!["clone", "delivery", "c1", "push", "--json"],
            vec!["clone", "mirror", "c1", "on", "--json"],
            vec!["clone", "link", "c1", "c2", "--json"],
            vec!["clone", "unlink", "c1", "c2", "--json"],
            vec![
                "clone", "spawn", "--owner", "lead", "--name", "T", "--engine", "codex", "--brief",
                "hi", "--json",
            ],
            vec![
                "clone",
                "adopt",
                "--owner",
                "lead",
                "--name",
                "T",
                "--engine",
                "codex",
                "--session-id",
                "sid-1",
                "--json",
            ],
        ] {
            assert!(
                parse_cli_clone_command(&args(&cmd)).is_ok(),
                "expected --json accepted for {cmd:?}"
            );
        }
    }

    #[test]
    fn clone_rename_cli_parses_and_validates() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req, _) = parse_cli_clone_command(&args(&[
            "clone",
            "rename",
            "clone-lead-main-abc123",
            "--name",
            "新标题",
        ]))
        .unwrap();
        assert!(matches!(
            req,
            DesktopIpcRequest::CloneRename {
                ref clone_id,
                ref name,
            } if clone_id == "clone-lead-main-abc123" && name == "新标题"
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "rename", "c1"])).unwrap_err(),
            "missing_name"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "spawn",
                "--owner",
                "lead-main",
                "--engine",
                "agy",
                "--brief",
                "hi"
            ]))
            .unwrap_err(),
            "missing_name"
        );
    }

    #[test]
    fn ask_cli_parses_choice_and_confirm_modes_and_rejects_conflicts() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req_c) = parse_cli_ipc_command(&args(&[
            "ask",
            "lead-main",
            "--title",
            "Deploy prod?",
            "--confirm",
            "--danger",
            "--timeout",
            "300",
        ]))
        .unwrap();
        assert!(matches!(
            req_c,
            DesktopIpcRequest::Ask {
                ref actor,
                ref title,
                confirm: true,
                danger: true,
                timeout_secs: Some(300),
                ..
            } if actor == "lead-main" && title == "Deploy prod?"
        ));

        let (_, req_o) = parse_cli_ipc_command(&args(&[
            "ask",
            "lead-main",
            "--title",
            "Pick option",
            "--option",
            "A",
            "--option",
            "B",
        ]))
        .unwrap();
        assert!(matches!(
            req_o,
            DesktopIpcRequest::Ask {
                confirm: false,
                ref options,
                ..
            } if options == &vec!["A".to_owned(), "B".to_owned()]
        ));

        assert_eq!(
            parse_cli_ipc_command(&args(&[
                "ask",
                "lead-main",
                "--title",
                "x",
                "--confirm",
                "--option",
                "A",
                "--option",
                "B"
            ]))
            .unwrap_err(),
            "ask_mode_conflict"
        );
        assert_eq!(
            parse_cli_ipc_command(&args(&[
                "ask",
                "lead-main",
                "--title",
                "x",
                "--option",
                "only-one"
            ]))
            .unwrap_err(),
            "ask_options_range"
        );
    }

    #[test]
    fn auto_archive_and_mention_owner_cli_flags_validate() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        for mins in ["60", "1440", "4320", "10080"] {
            let expected: u32 = mins.parse().unwrap();
            let (_, req_sp, _) = parse_cli_clone_command(&args(&[
                "clone",
                "spawn",
                "--owner",
                "lead-main",
                "--name",
                "Audit",
                "--engine",
                "codex",
                "--auto-archive",
                mins,
                "--brief",
                "run",
            ]))
            .unwrap();
            assert!(matches!(
                req_sp,
                DesktopIpcRequest::CloneSpawn {
                    auto_archive_mins: Some(v),
                    ..
                } if v == expected
            ));

            let (_, req_ad, _) = parse_cli_clone_command(&args(&[
                "clone",
                "adopt",
                "--owner",
                "lead-main",
                "--name",
                "Audit",
                "--engine",
                "codex",
                "--session-id",
                "sess-1",
                "--auto-archive",
                mins,
            ]))
            .unwrap();
            assert!(matches!(
                req_ad,
                DesktopIpcRequest::CloneAdopt {
                    auto_archive_mins: Some(v),
                    ..
                } if v == expected
            ));
        }

        let (_, req_mirror_adopt, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-main",
            "--name",
            "Mirror",
            "--desktop-actor",
            "reader-arch",
            "--mirror-desktop",
        ]))
        .unwrap();
        assert!(matches!(
            req_mirror_adopt,
            DesktopIpcRequest::CloneAdopt {
                mirror_desktop_turns: true,
                ..
            }
        ));
        let (_, req_mirror_on, _) =
            parse_cli_clone_command(&args(&["clone", "mirror", "reader-arch", "on"])).unwrap();
        assert!(matches!(
            req_mirror_on,
            DesktopIpcRequest::CloneMirror {
                ref clone_id,
                enabled: true,
                scope: None,
            } if clone_id == "reader-arch"
        ));
        let (_, req_mirror_all, _) = parse_cli_clone_command(&args(&[
            "clone",
            "mirror",
            "reader-arch",
            "on",
            "--scope",
            "all",
        ]))
        .unwrap();
        assert!(matches!(
            req_mirror_all,
            DesktopIpcRequest::CloneMirror {
                ref clone_id,
                enabled: true,
                scope: Some(ref sc),
            } if clone_id == "reader-arch" && sc == "all"
        ));
        let (_, req_dyn_adopt, _) = parse_cli_clone_command(&args(&[
            "clone",
            "adopt",
            "--owner",
            "lead-main",
            "--name",
            "Dynamic",
            "--desktop-actor",
            "dyn-worker",
            "--conversation",
            "11111111-2222-3333-4444-555555555555",
            "--transcript",
            "/tmp/transcript.jsonl",
            "--mirror-desktop",
            "--mirror-scope",
            "all",
            "--desktop-delivery",
            "push",
        ]))
        .unwrap();
        assert!(matches!(
            req_dyn_adopt,
            DesktopIpcRequest::CloneAdopt {
                ref desktop_actor,
                ref desktop_conversation,
                ref desktop_transcript_path,
                mirror_desktop_turns: true,
                ref mirror_scope,
                ref desktop_delivery,
                ..
            } if desktop_actor.as_deref() == Some("dyn-worker")
                && desktop_conversation.as_deref() == Some("11111111-2222-3333-4444-555555555555")
                && desktop_transcript_path.as_deref() == Some(std::path::Path::new("/tmp/transcript.jsonl"))
                && mirror_scope.as_deref() == Some("all")
                && desktop_delivery.as_deref() == Some("push")
        ));
        let (_, req_deliv, _) =
            parse_cli_clone_command(&args(&["clone", "delivery", "dyn-worker", "push"])).unwrap();
        assert!(matches!(
            req_deliv,
            DesktopIpcRequest::CloneDesktopDelivery {
                ref clone_id,
                ref delivery,
            } if clone_id == "dyn-worker" && delivery == "push"
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "delivery", "dyn-worker", "invalid"]))
                .unwrap_err(),
            "bad_desktop_delivery"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "mirror",
                "reader-arch",
                "on",
                "--scope",
                "invalid",
            ]))
            .unwrap_err(),
            "bad_mirror_scope"
        );
        let (_, req_mirror_off, _) =
            parse_cli_clone_command(&args(&["clone", "mirror", "reader-arch", "off"])).unwrap();
        assert!(matches!(
            req_mirror_off,
            DesktopIpcRequest::CloneMirror { enabled: false, .. }
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "mirror", "reader-arch", "maybe"]))
                .unwrap_err(),
            "bad_arg"
        );

        for bad in ["120", "0", "9999", "abc"] {
            assert_eq!(
                parse_cli_clone_command(&args(&[
                    "clone",
                    "spawn",
                    "--owner",
                    "lead-main",
                    "--name",
                    "Audit",
                    "--engine",
                    "codex",
                    "--auto-archive",
                    bad,
                    "--brief",
                    "run",
                ]))
                .unwrap_err(),
                "bad_auto_archive"
            );
            assert_eq!(
                parse_cli_clone_command(&args(&[
                    "clone",
                    "adopt",
                    "--owner",
                    "lead-main",
                    "--name",
                    "Audit",
                    "--engine",
                    "codex",
                    "--session-id",
                    "sess-1",
                    "--auto-archive",
                    bad,
                ]))
                .unwrap_err(),
                "bad_auto_archive"
            );
        }

        let (_, send_owner) = parse_cli_ipc_command(&args(&[
            "send",
            "lead-main",
            "--mention",
            "owner",
            "--text",
            "Please check",
        ]))
        .unwrap();
        assert!(matches!(
            send_owner,
            DesktopIpcRequest::Send {
                mention_owner: true,
                mention_bot: None,
                ..
            }
        ));

        let (_, reply_uid) = parse_cli_ipc_command(&args(&[
            "reply",
            "lead-main",
            "--mention",
            "12345",
            "--text",
            "Ping peer",
        ]))
        .unwrap();
        assert!(matches!(
            reply_uid,
            DesktopIpcRequest::Send {
                mention_owner: false,
                mention_bot: None,
                ref mention_users,
                is_reply: true,
                ..
            } if mention_users == &[12345]
        ));

        let (_, tr_set, _) =
            parse_cli_clone_command(&args(&["clone", "transport", "c-1", "persistent"])).unwrap();
        assert!(matches!(
            tr_set,
            DesktopIpcRequest::CloneTransport { ref clone_id, ref transport }
                if clone_id == "c-1" && transport == "persistent"
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&["clone", "transport", "c-1", "invalid"])).unwrap_err(),
            "bad_transport"
        );
        let (_, sp_tr, _) = parse_cli_clone_command(&args(&[
            "clone",
            "spawn",
            "--owner",
            "lead-main",
            "--name",
            "Steer",
            "--engine",
            "codex",
            "--transport",
            "persistent",
            "--brief",
            "go",
        ]))
        .unwrap();
        assert!(matches!(
            sp_tr,
            DesktopIpcRequest::CloneSpawn {
                transport: Some(ref t),
                ..
            } if t == "persistent"
        ));
    }

    #[test]
    fn federation_cli_parses_status_and_formats_output() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (sock, as_json) = parse_cli_federation_args(&args(&[
            "federation",
            "status",
            "--json",
            "--socket",
            "/tmp/f.sock",
        ]))
        .unwrap();
        assert_eq!(sock, PathBuf::from("/tmp/f.sock"));
        assert!(as_json);
        assert_eq!(
            parse_cli_federation_args(&args(&["federation", "nope"])).unwrap_err(),
            "usage"
        );
        let disabled = format_federation_status_human(&json!({"ok": true, "enabled": false}));
        assert_eq!(disabled, "federation: disabled");
        let active = format_federation_status_human(&json!({
            "ok": true,
            "enabled": true,
            "node_id": "host-a",
            "listen_addr": "127.0.0.1:18790",
            "active_outbound_leases": 2,
            "active_inbound_grants": 1,
            "nodes": [{
                "node_id": "host-b",
                "base_url": "http://100.64.0.20:18790",
                "reachable": true,
                "healthy": true,
                "version": "0.6.0",
                "uptime_secs": 125,
                "bots_online": 2,
                "bots_total": 2,
                "desktop_waiters_online": 1,
                "desktop_waiters_total": 2,
                "offline_waiters": ["lead"],
                "degraded_lanes": ["worker-solo"]
            }]
        }));
        assert!(active.contains("node=host-a"));
        assert!(active.contains("host-b"));
        assert!(active.contains("v0.6.0"));
        assert!(active.contains("bots=2/2"));
        assert!(active.contains("desktop=1/2"));
        assert!(active.contains("offline=[lead]"));
        assert!(active.contains("degraded_lanes=[worker-solo]"));
    }

    #[test]
    fn federation_listener_state_formats_in_federation_and_status_views() {
        let bound = format_federation_status_human(&json!({
            "ok": true,
            "enabled": true,
            "node_id": "host-a",
            "listen_addr": "127.0.0.1:18790",
            "listener_bound": true,
            "rebind_count": 2,
            "active_outbound_leases": 0,
            "active_inbound_grants": 0,
            "nodes": []
        }));
        assert!(bound.contains("listener=bound rebinds=2"));

        let unbound = format_federation_status_human(&json!({
            "ok": true,
            "enabled": true,
            "node_id": "host-a",
            "listen_addr": "100.64.0.10:18790",
            "listener_bound": false,
            "last_bind_error": "AddrNotAvailable: cannot assign requested address",
            "bind_attempts": 3,
            "active_outbound_leases": 0,
            "active_inbound_grants": 0,
            "nodes": []
        }));
        assert!(unbound.contains(
            "listener=UNBOUND (error=AddrNotAvailable: cannot assign requested address) attempts=3"
        ));

        let status_bound = format_status_human(&json!({
            "healthy": true,
            "idle": true,
            "legacy_guard_ok": true,
            "pid": 1,
            "uptime_secs": 10,
            "socket": "/tmp/d.sock",
            "federation": {
                "enabled": true,
                "node_id": "host-a",
                "listen_addr": "127.0.0.1:18790",
                "listener_bound": true,
                "rebind_count": 1
            }
        }));
        assert!(
            status_bound.contains("federation: host-a listening on 127.0.0.1:18790 (rebinds=1)")
        );

        let status_unbound = format_status_human(&json!({
            "healthy": true,
            "idle": true,
            "legacy_guard_ok": true,
            "pid": 1,
            "uptime_secs": 10,
            "socket": "/tmp/d.sock",
            "federation": {
                "enabled": true,
                "node_id": "host-a",
                "listen_addr": "100.64.0.10:18790",
                "listener_bound": false,
                "last_bind_error": "AddrNotAvailable: cannot assign requested address",
                "bind_attempts": 4
            }
        }));
        assert!(status_unbound.contains(
            "federation: host-a UNBOUND on 100.64.0.10:18790 (error=AddrNotAvailable: cannot assign requested address, attempts=4)"
        ));
    }

    #[test]
    fn session_rotate_cli_parses_and_formats() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (sock, req, as_json) = parse_cli_session_command(&args(&[
            "session",
            "rotate",
            "bot-a",
            "--engine",
            "agy",
            "--socket",
            "/tmp/s.sock",
            "--json",
        ]))
        .unwrap();
        assert_eq!(sock, PathBuf::from("/tmp/s.sock"));
        assert!(as_json);
        assert!(matches!(
            req,
            DesktopIpcRequest::SessionRotate {
                ref target,
                engine: Some(ref e),
                ..
            } if target == "bot-a" && e == "agy"
        ));
        let (_, desktop_rot, _) = parse_cli_session_command(&args(&[
            "session",
            "rotate",
            "bot-d",
            "--model",
            "flash",
            "--title",
            "Fresh ops",
            "--handoff",
            "Carry over status",
            "--archive-old",
            "--json",
        ]))
        .unwrap();
        assert!(matches!(
            desktop_rot,
            DesktopIpcRequest::SessionRotate {
                ref target,
                engine: None,
                model: Some(ref m),
                title: Some(ref t),
                handoff: Some(ref h),
                archive_old: true,
            } if target == "bot-d" && m == "flash" && t == "Fresh ops" && h == "Carry over status"
        ));
        let (_, sp_desktop, _) = parse_cli_clone_command(&args(&[
            "clone",
            "spawn",
            "--owner",
            "lead",
            "--name",
            "Desktop worker",
            "--desktop",
            "--project-id",
            "proj-1",
            "--model",
            "flash_lite",
            "--mirror-desktop",
            "--mirror-scope",
            "all",
            "--brief",
            "check inbox",
        ]))
        .unwrap();
        assert!(matches!(
            sp_desktop,
            DesktopIpcRequest::CloneSpawn {
                desktop: true,
                ref engine,
                project_id: Some(ref pid),
                model: Some(ref m),
                mirror_desktop_turns: true,
                mirror_scope: Some(ref sc),
                ..
            } if engine == "agy" && pid == "proj-1" && m == "flash_lite" && sc == "all"
        ));
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "spawn",
                "--owner",
                "lead",
                "--name",
                "Bad",
                "--desktop",
                "--engine",
                "codex",
                "--brief",
                "x",
            ]))
            .unwrap_err(),
            "desktop_spawn_flag_conflict"
        );
        assert_eq!(
            parse_cli_clone_command(&args(&[
                "clone",
                "spawn",
                "--owner",
                "lead",
                "--name",
                "Bad",
                "--engine",
                "agy",
                "--project-id",
                "p1",
                "--brief",
                "x",
            ]))
            .unwrap_err(),
            "desktop_flag_requires_desktop"
        );
        assert_eq!(
            parse_cli_session_command(&args(&["session", "nope"])).unwrap_err(),
            "usage"
        );
        assert_eq!(
            parse_cli_session_command(&args(&["session", "rotate"])).unwrap_err(),
            "missing_target"
        );
        assert_eq!(
            parse_cli_session_command(&args(&["session", "rotate", "bot-a", "--bad"])).unwrap_err(),
            "unknown_flag"
        );
        let msg = format_session_rotate_human(&json!({
            "ok": true,
            "lane_key": "bot-a-solo",
            "engine": "agy",
            "previous_session_id": "old-uuid"
        }));
        assert!(msg.contains("bot-a-solo"));
        assert!(msg.contains("old-uuid"));
        assert!(msg.contains("next turn starts fresh"));
    }

    #[test]
    fn drain_cli_parses_and_formats() {
        let args = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let parsed = parse_cli_drain_args(&args(&[
            "drain",
            "--timeout",
            "120",
            "--wait-idle",
            "900",
            "--headless-only",
            "--json",
            "--socket",
            "/tmp/d.sock",
        ]))
        .unwrap();
        assert_eq!(parsed.socket, PathBuf::from("/tmp/d.sock"));
        assert_eq!(parsed.timeout_secs, Some(120));
        assert_eq!(parsed.wait_idle_secs, Some(900));
        assert!(!parsed.cancel);
        assert!(parsed.headless_only);
        assert!(parsed.as_json);

        let cancel2 = parse_cli_drain_args(&args(&["drain", "--cancel"])).unwrap();
        assert!(cancel2.cancel);
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--cancel", "--wait-idle", "60"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--cancel", "--headless-only"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--wait-idle", "0"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--wait-idle", "3601"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--timeout", "0"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--timeout", "999"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_drain_args(&args(&["drain", "--bad"])).unwrap_err(),
            "unknown_flag"
        );
        assert!(
            format_drain_human(&json!({"ok": true, "drained": true, "waited_ms": 42}))
                .contains("ready to restart")
        );
        assert!(format_drain_human(&json!({"ok": true, "cancelled": true})).contains("cancelled"));
        let timeout_msg = format_drain_human(&json!({
            "ok": false,
            "error": "drain_wait_idle_timeout",
            "in_flight_lanes": ["a-solo"],
            "in_flight_clones": ["c-1"],
            "desktop_in_flight": ["lead"],
            "in_flight_details": [
                {"id": "c-1", "kind": "clone", "engine": "codex", "elapsed_secs": 125, "current_step": "mvn verify"}
            ]
        }));
        assert!(timeout_msg.contains("drain_wait_idle_timeout"));
        assert!(timeout_msg.contains("clone:c-1 (codex, 2m 5s, mvn verify)"));

        let (rsock, rjson) =
            parse_cli_reload_args(&args(&["reload", "--json", "--socket", "/tmp/r.sock"])).unwrap();
        assert_eq!(rsock, PathBuf::from("/tmp/r.sock"));
        assert!(rjson);
        let rh = format_reload_human(&json!({
            "ok": true,
            "reloaded_fields": ["local_peers", "routes.delivery"],
            "restart_required": ["bots"],
            "cleared_ephemeral_count": 1
        }));
        assert!(rh.contains("local_peers,routes.delivery"));
        assert!(rh.contains("restart_required=[bots]"));
        assert!(rh.contains("cleared_overrides=1"));

        let (dsock, dtgt, dmode, djson) = parse_cli_delivery_args(&args(&[
            "delivery",
            "set",
            "all",
            "desktop_pull",
            "--json",
            "--socket",
            "/tmp/d.sock",
        ]))
        .unwrap();
        assert_eq!(dsock, PathBuf::from("/tmp/d.sock"));
        assert_eq!(dtgt, "all");
        assert_eq!(dmode, "pull");
        assert!(djson);
        assert_eq!(
            parse_cli_delivery_args(&args(&["delivery", "bad", "all", "pull"])).unwrap_err(),
            "usage"
        );

        let (csock, ctgt, call, cjson) = parse_cli_cockpit_args(&args(&[
            "cockpit",
            "seen",
            "bot-a",
            "--json",
            "--socket",
            "/tmp/c.sock",
        ]))
        .unwrap();
        assert_eq!(csock, PathBuf::from("/tmp/c.sock"));
        assert_eq!(ctgt.as_deref(), Some("bot-a"));
        assert!(!call);
        assert!(cjson);
        let (_, ctgt_all, call_all, _) =
            parse_cli_cockpit_args(&args(&["cockpit", "seen", "--all"])).unwrap();
        assert_eq!(ctgt_all, None);
        assert!(call_all);
        assert_eq!(
            parse_cli_cockpit_args(&args(&["cockpit", "other", "bot-a"])).unwrap_err(),
            "usage"
        );
        assert_eq!(
            parse_cli_cockpit_args(&args(&["cockpit", "seen"])).unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_cockpit_args(&args(&["cockpit", "seen", "bot-a", "--all"])).unwrap_err(),
            "bad_arg"
        );
        assert!(
            format_cockpit_seen_human(&json!({
                "ok": true,
                "all": false,
                "target": "bot-a",
                "channel_id": 42,
                "cleared": true
            }))
            .contains("target=bot-a channel_id=42 cleared=true")
        );
        assert_eq!(
            parse_cli_delivery_args(&args(&["delivery", "set", "all", "nope"])).unwrap_err(),
            "bad_arg"
        );
        let dh = format_delivery_set_human(&json!({
            "ok": true,
            "target": "all",
            "delivery": "pull",
            "updated_actors": ["a", "b"],
            "skipped_actors": ["c"]
        }));
        assert!(dh.contains("updated=[a,b]"));
        assert!(dh.contains("skipped=[c]"));
        assert!(timeout_msg.contains("a-solo"));
        assert!(timeout_msg.contains("lead"));
    }

    #[test]
    fn status_stats_human_formats_runtime_stats_line() {
        let rendered = format_status_human_ext(
            &json!({
                "healthy": true,
                "idle": true,
                "legacy_guard_ok": true,
                "pid": 42,
                "uptime_secs": 120,
                "socket": "/tmp/d.sock",
                "runtime_stats": {
                    "trace_post_ok": 10,
                    "trace_post_fail": 1,
                    "trace_edit_ok": 20,
                    "trace_edit_fail": 2,
                    "trace_delete_ok": 8,
                    "trace_delete_fail": 0,
                    "trace_stale_collapsed": 1,
                    "trace_orphan_recovered": 3,
                    "mirror_sent": 5,
                    "mirror_fail": 1,
                    "mirror_skipped": 7,
                    "stdout_rotations": 2,
                    "ingress_accepted": 14,
                    "stt_ok": 12,
                    "stt_retries": 3,
                    "stt_429": 2,
                    "stt_fail_open": 1,
                    "live_renames": 4
                }
            }),
            true,
        );
        assert!(rendered.contains(
            "stats: trace(post=10/1 edit=20/2 del=8/0 stale=1 orphan=3) mirror(sent=5 fail=1 skip=7) rotations=2 ingress=14 stt(ok=12 retry=3 429=2 fail_open=1) live_renames=4"
        ));
        let compact = format_status_human_ext(
            &json!({
                "healthy": true,
                "idle": true,
                "legacy_guard_ok": true,
                "pid": 42,
                "uptime_secs": 120,
                "socket": "/tmp/d.sock",
                "runtime_stats": {"trace_post_ok": 1}
            }),
            false,
        );
        assert!(!compact.contains("stats: trace("));
    }

    #[test]
    fn wake_cli_parses_add_list_cancel_and_formats_human_output() {
        let a = |s: &[&str]| s.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>();
        let (_, req, as_json) = parse_cli_wake_command_with_stdin(
            &a(&[
                "wake", "add", "--from", "bot-a", "--in", "120", "--title", "Recheck", "--body",
                "-", "--json",
            ]),
            || Ok("ping later".to_owned()),
        )
        .unwrap();
        assert!(as_json);
        match req {
            DesktopIpcRequest::WakeAdd {
                from,
                to,
                at,
                in_secs,
                intent,
                title,
                body,
            } => {
                assert_eq!(from, "bot-a");
                assert_eq!(to, None);
                assert_eq!(at, None);
                assert_eq!(in_secs, Some(120));
                assert_eq!(intent, None);
                assert_eq!(title.as_deref(), Some("Recheck"));
                assert_eq!(body, "ping later");
            }
            _ => panic!("expected WakeAdd"),
        }

        let (_, req_at, _) = parse_cli_wake_command_with_stdin(
            &a(&[
                "wake",
                "add",
                "--from",
                "bot-a",
                "--to",
                "bot-b",
                "--at",
                "2026-12-29T09:30:00+08:00",
                "--intent",
                "notify",
                "--stdin",
            ]),
            || Ok("morning check".to_owned()),
        )
        .unwrap();
        assert!(matches!(req_at, DesktopIpcRequest::WakeAdd { .. }));

        assert!(
            parse_cli_wake_command_with_stdin(
                &a(&[
                    "wake",
                    "add",
                    "--from",
                    "bot-a",
                    "--at",
                    "2026-12-29T09:30:00Z",
                    "--in",
                    "60",
                    "--body",
                    "x"
                ]),
                || Ok(String::new())
            )
            .is_err()
        );
        assert!(
            parse_cli_wake_command_with_stdin(
                &a(&["wake", "add", "--from", "bot-a", "--in", "60", "--stdin"]),
                || Ok("   ".to_owned())
            )
            .is_err()
        );

        let (_, req_list, _) = parse_cli_wake_command_with_stdin(
            &a(&["wake", "list", "--actor", "bot-a", "--all"]),
            || Ok(String::new()),
        )
        .unwrap();
        assert!(matches!(
            req_list,
            DesktopIpcRequest::WakeList {
                actor: Some(_),
                all: true
            }
        ));

        let (_, req_c1, _) =
            parse_cli_wake_command_with_stdin(&a(&["wake", "cancel", "w-abc-1"]), || {
                Ok(String::new())
            })
            .unwrap();
        let (_, req_c2, _) =
            parse_cli_wake_command_with_stdin(&a(&["wake", "cancel", "--id", "w-abc-2"]), || {
                Ok(String::new())
            })
            .unwrap();
        assert!(matches!(req_c1, DesktopIpcRequest::WakeCancel { ref id } if id == "w-abc-1"));
        assert!(matches!(req_c2, DesktopIpcRequest::WakeCancel { ref id } if id == "w-abc-2"));

        assert!(
            format_wake_add_human(&json!({
                "ok": true,
                "id": "w-1",
                "from": "a",
                "to": "a",
                "fire_at_utc": "2026-12-29T01:30:00Z",
                "delay_secs": 300
            }))
            .contains("w-1")
        );
        assert!(
            format_wake_list_human(&json!({
                "ok": true,
                "wakes": [{
                    "id": "w-1",
                    "status": "pending",
                    "from": "a",
                    "to": "b",
                    "fire_at_utc": "2026-12-29T01:30:00Z",
                    "title": "Check"
                }]
            }))
            .contains("Check")
        );
        assert!(
            format_wake_cancel_human(&json!({"ok": true, "id": "w-1", "status": "cancelled"}))
                .contains("cancelled")
        );
    }

    #[test]
    fn handoff_export_and_clone_switch_handoff_flags_parse() {
        let a = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req_exp, as_json) = parse_cli_handoff_args(&a(&[
            "handoff", "export", "clone-1", "--engine", "codex", "--search", "BR100", "--last",
            "15", "--json",
        ]))
        .unwrap();
        assert!(as_json);
        assert!(matches!(
            req_exp,
            DesktopIpcRequest::HandoffExport {
                ref target,
                ref engine,
                ref search,
                last: Some(15),
            } if target == "clone-1" && engine.as_deref() == Some("codex") && search.as_deref() == Some("BR100")
        ));
        assert_eq!(
            parse_cli_handoff_args(&a(&["handoff", "bad", "c1"])).unwrap_err(),
            "usage"
        );
        assert_eq!(
            parse_cli_handoff_args(&a(&["handoff", "export", "c1", "--last", "0"])).unwrap_err(),
            "bad_arg"
        );

        let (_, req_sw, _) = parse_cli_clone_command(&a(&[
            "clone",
            "switch",
            "c1",
            "--engine",
            "agy",
            "--handoff",
            "Done step 1",
            "--handoff-summary",
        ]))
        .unwrap();
        assert!(matches!(
            req_sw,
            DesktopIpcRequest::CloneSwitch {
                ref clone_id,
                ref handoff,
                handoff_summary: true,
                ..
            } if clone_id == "c1" && handoff.as_deref() == Some("Done step 1")
        ));
    }

    #[test]
    fn ir_and_teleport_cli_flags_parse() {
        let a = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, ir_s, ir_json) = parse_cli_ir_args(&a(&[
            "ir", "search", "clone-1", "--query", "BR100", "--kind", "tool", "--limit", "10",
            "--json",
        ]))
        .unwrap();
        assert!(ir_json);
        assert!(matches!(
            ir_s,
            DesktopIpcRequest::IrSearch {
                ref target,
                ref query,
                limit: Some(10),
                ..
            } if target == "clone-1" && query == "BR100"
        ));
        let (_, tp_p, _) = parse_cli_teleport_args(&a(&[
            "teleport", "plan", "clone-1", "--to", "win-node", "--engine", "codex", "--json",
        ]))
        .unwrap();
        assert!(matches!(
            tp_p,
            DesktopIpcRequest::TeleportPlan {
                ref clone_id,
                ref target_node,
                ..
            } if clone_id == "clone-1" && target_node == "win-node"
        ));
        let (_, tp_r, _) = parse_cli_teleport_args(&a(&[
            "teleport",
            "run",
            "clone-1",
            "--to",
            "win-node",
            "--stage-only",
            "--allow-degraded",
            "--soak-hours",
            "12",
        ]))
        .unwrap();
        assert!(matches!(
            tp_r,
            DesktopIpcRequest::TeleportRun {
                stage_only: true,
                allow_degraded: true,
                soak_hours: Some(12),
                ..
            }
        ));
        let (_, tp_exp, _) = parse_cli_teleport_args(&a(&[
            "teleport",
            "export",
            "clone-1",
            "--output",
            "/tmp/a.bbtp",
            "--passphrase-env",
            "MY_PASS",
        ]))
        .unwrap();
        assert!(matches!(tp_exp, DesktopIpcRequest::TeleportExport { .. }));
        let (_, tp_imp, _) = parse_cli_teleport_args(&a(&[
            "teleport",
            "import",
            "/tmp/a.bbtp",
            "--owner",
            "lead",
            "--activate",
        ]))
        .unwrap();
        assert!(matches!(
            tp_imp,
            DesktopIpcRequest::TeleportImport { activate: true, .. }
        ));
    }

    #[test]
    fn members_cli_and_multi_mention_send_flags_parse() {
        let a = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, req_m, as_json) = parse_cli_members_args(&a(&[
            "members",
            "host-bot",
            "--channel",
            "shared",
            "--include-bots",
            "--refresh",
            "--json",
        ]))
        .unwrap();
        assert!(as_json);
        assert!(matches!(
            req_m,
            DesktopIpcRequest::Members {
                ref actor,
                ref channel,
                include_bots: true,
                refresh: true,
            } if actor == "host-bot" && channel.as_deref() == Some("shared")
        ));
        assert_eq!(
            parse_cli_members_args(&a(&["members"])).unwrap_err(),
            "missing_actor"
        );
        let human = format_members_human(&serde_json::json!({
            "ok": true,
            "actor": "host-bot",
            "channel_id": "200",
            "surface": "shared_locked",
            "cached": true,
            "truncated": false,
            "members": [
                {"uid": "1", "display_name": "Owner", "is_owner": true, "is_delegate": false, "is_allowed_sender": true, "is_bot": false, "in_guild": true},
                {"uid": "77", "display_name": "Member", "is_owner": false, "is_delegate": false, "is_allowed_sender": true, "is_bot": false, "in_guild": false}
            ]
        }));
        assert!(human.contains("actor=host-bot channel_id=200"));
        assert!(human.contains("Owner  [owner,allowed_sender]"));
        assert!(human.contains("not_in_guild"));

        let (_, req_multi) = parse_cli_ipc_command(&a(&[
            "send",
            "host-bot",
            "--channel",
            "shared",
            "--mention",
            "owner,77,88",
            "--mention",
            "77",
            "--badge-only",
            "--text",
            "Update",
        ]))
        .unwrap();
        assert!(matches!(
            req_multi,
            DesktopIpcRequest::Send {
                mention_owner: true,
                mention_bot: None,
                ref mention_users,
                badge_only: true,
                ..
            } if mention_users == &[77, 88]
        ));
        assert_eq!(
            parse_cli_ipc_command(&a(&[
                "send",
                "host-bot",
                "--mention",
                "1,2,3,4,5,6,7,8,9,10,11",
                "--text",
                "hi",
            ]))
            .unwrap_err(),
            "too_many_mentions"
        );
        assert_eq!(
            parse_cli_ipc_command(&a(&[
                "send",
                "host-bot",
                "--mention-bot",
                "40",
                "--badge-only",
                "--text",
                "hi",
            ]))
            .unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_ipc_command(&a(&["send", "host-bot", "--mention", "0", "--text", "hi"]))
                .unwrap_err(),
            "bad_arg"
        );
    }

    #[test]
    fn parses_shutdown_backfill_and_attach_cli_args() {
        let a = |xs: &[&str]| xs.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (_, grace, as_json) =
            parse_cli_shutdown_args(&a(&["shutdown", "--grace", "20", "--json"])).unwrap();
        assert_eq!(grace, Some(20));
        assert!(as_json);
        assert_eq!(
            parse_cli_shutdown_args(&a(&["shutdown", "--grace", "61"])).unwrap_err(),
            "bad_arg"
        );

        let (_, bf, _) = parse_cli_teleport_args(&a(&[
            "teleport",
            "backfill",
            "src-clone",
            "--to",
            "node-b",
            "--target-clone",
            "dst-clone",
            "--allow-degraded",
        ]))
        .unwrap();
        assert!(matches!(
            bf,
            DesktopIpcRequest::TeleportBackfill {
                ref clone_id,
                ref target_node,
                ref target_clone_id,
                allow_degraded: true,
            } if clone_id == "src-clone" && target_node == "node-b" && target_clone_id == "dst-clone"
        ));

        let (_, att, _) = parse_cli_teleport_args(&a(&[
            "teleport",
            "import",
            "--input",
            "/tmp/a.bbtp",
            "--attach",
            "dst-clone",
        ]))
        .unwrap();
        assert!(matches!(
            att,
            DesktopIpcRequest::TeleportImport {
                owner: None,
                ref attach_clone_id,
                activate: false,
                ..
            } if attach_clone_id.as_deref() == Some("dst-clone")
        ));
        assert_eq!(
            parse_cli_teleport_args(&a(&[
                "teleport",
                "import",
                "--input",
                "/tmp/a.bbtp",
                "--attach",
                "dst-clone",
                "--activate",
            ]))
            .unwrap_err(),
            "bad_arg"
        );
        let msg = format_teleport_human(&serde_json::json!({
            "ok": false,
            "error": "federation_trust_domain_denied",
            "source_trust_domain": "personal",
            "target_trust_domain": "work",
            "allowed_trust_domains": ["work"],
        }));
        assert!(msg.contains("source=personal, target=work"));
        assert!(msg.contains("[work]"));
    }

    #[test]
    fn parse_cli_ingress_test_header_supports_positional_stdin_token_and_rejects_conflicts() {
        let a = |items: &[&str]| items.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let (sock, req, as_json) = parse_cli_ingress_command_with_stdin(
            &a(&[
                "ingress",
                "test-header",
                "#alpha",
                "--token",
                "phone-main",
                "--json",
                "--socket",
                "/tmp/bb.sock",
            ]),
            || unreachable!(),
        )
        .unwrap();
        assert_eq!(sock, PathBuf::from("/tmp/bb.sock"));
        assert!(as_json);
        assert!(matches!(
            req,
            DesktopIpcRequest::IngressTestHeader {
                ref header,
                ref token_id,
            } if header == "#alpha" && token_id.as_deref() == Some("phone-main")
        ));

        let (_, req_stdin, as_json_stdin) = parse_cli_ingress_command_with_stdin(
            &a(&["ingress", "test-header", "--stdin"]),
            || Ok("line1\n#parent".to_owned()),
        )
        .unwrap();
        assert!(!as_json_stdin);
        assert!(matches!(
            req_stdin,
            DesktopIpcRequest::IngressTestHeader {
                ref header,
                token_id: None,
            } if header == "line1\n#parent"
        ));

        assert_eq!(
            parse_cli_ingress_command_with_stdin(
                &a(&["ingress", "test-header", "hdr", "--stdin"]),
                || Ok("x".to_owned()),
            )
            .unwrap_err(),
            "bad_arg"
        );
        assert_eq!(
            parse_cli_ingress_command_with_stdin(&a(&["ingress", "test-header"]), || {
                unreachable!()
            })
            .unwrap_err(),
            "missing_header"
        );
        assert_eq!(
            parse_cli_ingress_command_with_stdin(
                &a(&["ingress", "test-header", "hdr", "--bogus"]),
                || unreachable!()
            )
            .unwrap_err(),
            "unknown_flag"
        );
        let human = format_ingress_test_header_human(&serde_json::json!({
            "ok": true,
            "matched": true,
            "target_id": "node-b:c1",
            "target_kind": "remote_clone",
            "channel_id": "9501",
            "hdr_hit": "clone_exact",
            "hdr_thread": true,
            "hdr_remote_hint": true,
            "remote_clones_seen": 3,
        }));
        assert!(human.contains("matched=true"));
        assert!(human.contains("target_kind=remote_clone"));
        assert!(human.contains("hdr_hit=clone_exact"));
    }
}
