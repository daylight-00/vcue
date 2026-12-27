//! User-defined destinations. Only the user's config supplies executable code.
use crate::{Event, Route, Target, delivery::Retryable};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    env, fs,
    path::PathBuf,
    process::{Command, Stdio},
};

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    notify: BTreeMap<String, Destination>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Destination {
    command: Vec<String>,
}

fn load() -> Result<Config> {
    let path = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::home_dir().map(|p| p.join(".config")))
        .context("no config directory")?
        .join("vcue/config.toml");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(e) => return Err(e.into()),
    };
    let config: Config = toml::from_str(&text)
        .map_err(|e: toml::de::Error| anyhow::anyhow!("{}: {}", path.display(), e.message()))?;
    for (name, d) in &config.notify {
        ensure!(
            matches!(name.parse::<Target>()?, Target::Custom(_)),
            "reserved destination {name}"
        );
        let Some((bin, args)) = d.command.split_first() else {
            anyhow::bail!("{name}: empty command")
        };
        ensure!(
            !bin.trim().is_empty()
                && !bin.starts_with('-')
                && !bin.contains(['{', '}'])
                && (!bin.contains('/') || bin.starts_with('/')),
            "{name}: use an absolute path or program name"
        );
        for arg in args {
            ensure!(
                !arg.contains(['{', '}'])
                    || matches!(
                        arg.as_str(),
                        "{message}" | "{session}" | "{thread}" | "{event_id}" | "{cue_id}"
                    ),
                "{name}: expected a whole argument placeholder"
            );
        }
        ensure!(
            args.iter().any(|a| a == "{message}"),
            "{name}: missing {{message}} argument"
        );
    }
    Ok(config)
}

impl Config {
    fn get(&self, name: &str) -> Result<&[String]> {
        self.notify
            .get(name)
            .map(|d| d.command.as_slice())
            .with_context(|| format!("unknown destination {name} in vcue/config.toml"))
    }
}

pub fn validate(route: &mut Route) -> Result<()> {
    let mut thread = route.notify.contains(&Target::Codex);
    let mut session = false;
    let mut names = route
        .notify
        .iter()
        .filter_map(|t| match t {
            Target::Custom(name) => Some(name),
            _ => None,
        })
        .peekable();
    if names.peek().is_some() {
        let config = load()?;
        for name in names {
            let args = config.get(name)?;
            thread |= args.iter().any(|a| a == "{thread}");
            session |= args.iter().any(|a| a == "{session}");
        }
    }
    if thread && route.thread.is_none() {
        route.thread = env::var("CODEX_THREAD_ID").ok();
    }
    for (needed, value, flag) in [
        (thread, &route.thread, "--thread"),
        (session, &route.session, "--session"),
    ] {
        if needed {
            ensure!(
                value
                    .as_ref()
                    .is_some_and(|s| !s.trim().is_empty() && !s.starts_with('-')),
                "set {flag} for this destination"
            );
        } else {
            ensure!(value.is_none(), "no destination uses {flag}");
        }
    }
    Ok(())
}

pub fn command(bin: &str, limit: &str) -> Command {
    let mut cmd = Command::new("timeout");
    cmd.args(["-k", "5s", limit, bin])
        .stdin(Stdio::null())
        .env_remove("VCUE_SLACK_TOKEN")
        .env_remove("VCUE_WEBHOOK_URL");
    cmd
}

pub fn run(name: &str, route: &Route, event: &Event) -> Result<()> {
    let config = load()?;
    let args = config.get(name)?;
    let mut cmd = command(&args[0], "180s");
    cmd.current_dir(route.cwd.as_ref().context("missing command workspace")?)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let event_id = event.event_id.to_string();
    let cue_id = event.id.to_string();
    for arg in &args[1..] {
        cmd.arg(match arg.as_str() {
            "{message}" => &event.message,
            "{session}" => route.session.as_ref().context("missing --session")?,
            "{thread}" => route.thread.as_ref().context("missing --thread")?,
            "{event_id}" => &event_id,
            "{cue_id}" => &cue_id,
            _ => arg,
        });
    }
    let status = cmd.status()?;
    if status.code() == Some(75) {
        return Err(Retryable("temporary failure (exit 75)").into());
    }
    ensure!(status.success(), "command failed ({status})");
    Ok(())
}
