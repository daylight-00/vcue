use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::{
    env,
    io::Write,
    process::{Command, Stdio},
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    Log,
    Codex,
    Claude,
    Agy,
    Slack,
}

#[derive(Debug)]
pub struct Retryable(pub &'static str);
impl std::fmt::Display for Retryable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Retryable {}

pub fn deliver(target: Target, route: &crate::Route, message: &str) -> Result<()> {
    match target {
        Target::Log => {}
        Target::Claude | Target::Agy => return crate::agent::run(target, route, message),
        Target::Codex => {
            let thread = route.thread.as_deref().context("missing Codex thread")?;
            let out = Command::new("timeout")
                .args([
                    "30s",
                    "codex",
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
            // Neither the token nor user message belongs in the process list.
            let mut child = Command::new("curl")
                .args([
                    "-q",
                    "-fsS",
                    "--max-time",
                    "15",
                    "--config",
                    "-",
                    "https://slack.com/api/chat.postMessage",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?;
            let mut stdin = child.stdin.take().unwrap();
            let data = serde_json::to_string(&body.to_string())?;
            let write = writeln!(
                stdin,
                "header = \"Authorization: Bearer {token}\"\nheader = \"Content-Type: application/json\"\ndata = {data}"
            );
            drop(stdin);
            let out = child.wait_with_output()?;
            write?;
            if matches!(out.status.code(), Some(5..=7)) {
                return Err(Retryable("Slack connection failed").into());
            }
            ensure!(out.status.success(), "Slack request failed");
            let response: serde_json::Value = serde_json::from_slice(&out.stdout)?;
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
