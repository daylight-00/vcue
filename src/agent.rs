use crate::{Route, Target};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{env, process::Command};

pub fn validate(route: &mut Route) -> Result<()> {
    for (target, id, key, flag) in [
        (
            Target::Claude,
            &mut route.claude_session,
            "CLAUDE_CODE_SESSION_ID",
            "--claude-session",
        ),
        (
            Target::Agy,
            &mut route.agy_conversation,
            "AGY_CONVERSATION_ID",
            "--agy-conversation",
        ),
    ] {
        if route.notify.contains(&target) {
            let value = id
                .take()
                .or_else(|| env::var(key).ok())
                .with_context(|| format!("set {flag} or {key}"))?;
            ensure!(
                value.len() == 36
                    && value
                        .bytes()
                        .enumerate()
                        .all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) {
                            b == b'-'
                        } else {
                            b.is_ascii_hexdigit()
                        }),
                "{flag} needs a full UUID"
            );
            *id = Some(value);
        } else {
            ensure!(id.is_none(), "{flag} requires the matching destination");
        }
    }
    if route.claude_session.is_some()
        || route.agy_conversation.is_some()
        || route.notify.iter().any(|t| matches!(t, Target::Custom(_)))
    {
        let cwd = route
            .cwd
            .take()
            .map_or_else(env::current_dir, Ok)?
            .canonicalize()?;
        ensure!(cwd.is_dir(), "--cwd must be a directory");
        route.cwd = Some(cwd);
    } else {
        ensure!(
            route.cwd.is_none(),
            "--cwd requires claude, agy or a configured command"
        );
    }
    Ok(())
}

pub fn run(target: &Target, route: &Route, message: &str) -> Result<()> {
    let cwd = route.cwd.as_ref().context("missing agent workspace")?;
    let (bin, flag, id, field) = match target {
        Target::Claude => (
            "claude",
            "--resume",
            route.claude_session.as_deref(),
            "session_id",
        ),
        Target::Agy => (
            "agy",
            "--conversation",
            route.agy_conversation.as_deref(),
            "conversation_id",
        ),
        _ => unreachable!(),
    };
    let id = id.context("missing session ID")?;
    if *target == Target::Claude {
        let list = crate::notify::command(bin, "10s")
            .current_dir(cwd)
            .args(["agents", "--json"])
            .output()?;
        ensure!(
            list.status.success(),
            "cannot check running Claude sessions"
        );
        let sessions: Vec<Value> = serde_json::from_slice(&list.stdout)?;
        ensure!(
            !sessions
                .iter()
                .any(|s| (s["sessionId"] == id || s["id"] == id) && s["state"] != "done"),
            "Claude session is active; use vcue wait or Channels"
        );
    }
    let out = crate::notify::command(bin, "180s")
        .current_dir(cwd)
        .args([flag, id, "--output-format", "json", "-p", message])
        .output()?;
    ensure!(out.status.success(), "{bin} exited with {}", out.status);
    let result: Value =
        serde_json::from_slice(&out.stdout).context("invalid agent acknowledgement")?;
    ensure!(result[field] == id, "{bin} reported a different session");
    let success = match target {
        Target::Claude => result["is_error"] == false && result["subtype"] == "success",
        _ => result["status"] == "SUCCESS",
    };
    ensure!(success, "{bin} did not confirm successful completion");
    Ok(())
}

pub fn doctor(as_json: bool) -> Result<()> {
    let mut report = Vec::new();
    for (name, bin, args, needle) in [
        ("Codex queue", "codex", &["queue", "--help"][..], "--resume"),
        (
            "Codex daemon",
            "codex",
            &["app-server", "daemon", "version"],
            "\"running\"",
        ),
        ("Claude resume", "claude", &["--help"], "--resume"),
        ("Claude sessions", "claude", &["agents", "--help"], "--json"),
        ("Antigravity", "agy", &["--help"], "--conversation"),
        ("SSH", "ssh", &["-V"], "OpenSSH"),
        ("HTTP client", "curl", &["--version"], "curl"),
        (
            "User timer",
            "systemctl",
            &["--user", "is-active", "vcue.timer"],
            "active",
        ),
    ] {
        let ok = Command::new("timeout")
            .args(["8s", bin])
            .args(args)
            .output()
            .is_ok_and(|o| {
                let text = format!(
                    "{}{}",
                    String::from_utf8_lossy(&o.stdout),
                    String::from_utf8_lossy(&o.stderr)
                );
                o.status.success() && text.contains(needle)
            });
        report.push(json!({"check":name,"ok":ok}));
    }
    for (name, keys) in [
        (
            "Slack environment",
            &["VCUE_SLACK_TOKEN", "VCUE_SLACK_CHANNEL"][..],
        ),
        ("Webhook environment", &["VCUE_WEBHOOK_URL"][..]),
    ] {
        report.push(
            json!({"check":name,"ok":keys.iter().all(|k|env::var(k).is_ok_and(|s|!s.is_empty()))}),
        );
    }
    if as_json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        for r in report {
            println!(
                "{:<24} {}",
                r["check"].as_str().unwrap(),
                if r["ok"] == true { "OK" } else { "unavailable" }
            );
        }
    }
    Ok(())
}
