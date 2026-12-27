use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    env,
    io::Write,
    process::{Command, Stdio},
};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Log,
    Codex,
    Claude,
    Agy,
    Slack,
    Webhook,
    #[serde(untagged)]
    Custom(String),
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Custom(name) => f.write_str(name),
            _ => write!(f, "{self:?}"),
        }
    }
}

impl std::str::FromStr for Target {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        ensure!(
            !s.is_empty()
                && s.len() <= 64
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)),
            "invalid destination name"
        );
        Ok(serde_json::from_value(serde_json::Value::String(s.into()))?)
    }
}

#[derive(Debug)]
pub struct Retryable(pub &'static str);
impl std::fmt::Display for Retryable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Retryable {}

pub fn deliver(target: &Target, route: &crate::Route, event: &crate::Event) -> Result<()> {
    let message = &event.message;
    match target {
        Target::Custom(name) => return crate::notify::run(name, route, event),
        Target::Log => {}
        Target::Claude | Target::Agy => return crate::agent::run(target, route, message),
        Target::Codex => {
            let thread = route.thread.as_deref().context("missing Codex thread")?;
            let out = crate::notify::command("codex", "30s")
                .args([
                    "queue",
                    "--thread",
                    thread,
                    "--message",
                    message,
                    "--resume",
                ])
                .output()
                .context("could not invoke codex")?;
            if matches!(out.status.code(), Some(126 | 127)) {
                return Err(Retryable("Codex unavailable").into());
            }
            ensure!(out.status.success(), "Codex queue failed ({})", out.status);
            // queue --resume can exit successfully after a failed wakeup.
            ensure!(
                out.stderr.is_empty(),
                "Codex returned a warning; check the thread before retrying"
            );
        }
        Target::Webhook => {
            let url = env::var("VCUE_WEBHOOK_URL").context("missing VCUE_WEBHOOK_URL")?;
            ensure!(
                url.starts_with("https://")
                    && !url.contains(char::is_whitespace)
                    && !url.contains(char::is_control),
                "expected HTTPS webhook URL"
            );
            let body = serde_json::json!({"event_id":event.event_id,"cue_id":event.id,"at":event.at,"message":message});
            post(
                &url,
                &format!("Idempotency-Key: vcue-{}-{}", event.at, event.event_id),
                body,
                true,
            )?;
        }
        Target::Slack => {
            let token = env::var("VCUE_SLACK_TOKEN").context("missing VCUE_SLACK_TOKEN")?;
            let channel = env::var("VCUE_SLACK_CHANNEL").context("missing VCUE_SLACK_CHANNEL")?;
            ensure!(
                !token.is_empty()
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                "invalid Slack token"
            );
            let body = serde_json::json!({"channel":channel,"text":message,"mrkdwn":false,"unfurl_links":false,"unfurl_media":false});
            let bytes = post(
                "https://slack.com/api/chat.postMessage",
                &format!("Authorization: Bearer {token}"),
                body,
                false,
            )?;
            let response: serde_json::Value = serde_json::from_slice(&bytes)?;
            if response["error"] == "ratelimited" {
                return Err(Retryable("Slack rate limited").into());
            }
            ensure!(
                response["ok"] == true,
                "Slack rejected notification: {}",
                response["error"]
            );
        }
    }
    Ok(())
}

// Put URLs, credentials and request bodies on stdin. Never follow redirects.
fn post(url: &str, header: &str, body: serde_json::Value, idempotent: bool) -> Result<Vec<u8>> {
    let mut child = Command::new("curl")
        .args([
            "-q",
            "-sS",
            "--globoff",
            "--proto",
            "=https",
            "--max-time",
            "15",
            "--max-filesize",
            "1048576",
            "--write-out",
            "\\n%{http_code}",
            "--config",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut stdin = child.stdin.take().context("curl stdin")?;
    let write = writeln!(
        stdin,
        "url = {}\nheader = {}\nheader = \"Content-Type: application/json\"\ndata = {}",
        serde_json::to_string(url)?,
        serde_json::to_string(header)?,
        serde_json::to_string(&body.to_string())?
    );
    drop(stdin);
    let out = child.wait_with_output()?;
    write?;
    if matches!(out.status.code(), Some(5..=7)) {
        return Err(Retryable("connection failed").into());
    }
    ensure!(out.status.success(), "HTTP client failed ({})", out.status);
    let mut parts = out.stdout.rsplitn(2, |b| *b == b'\n');
    let code = std::str::from_utf8(parts.next().context("missing HTTP status")?)?.parse::<u16>()?;
    if code == 429 || idempotent && (500..600).contains(&code) {
        return Err(Retryable("temporary HTTP failure").into());
    }
    ensure!((200..300).contains(&code), "HTTP {code}");
    Ok(parts.next().unwrap_or_default().to_vec())
}
