mod agent;
mod campaign;
mod delivery;
mod mcp;
mod outbox;
mod slurm;
mod watch;

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use delivery::Target;
use serde::{Deserialize, Serialize};
use slurm::{Job, Observation};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::Write,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    action: Action,
    /// Print structured output
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Action {
    /// Print one matching Slurm event and exit without registering a cue
    Wait {
        #[command(flatten)]
        watch: watch::Watch,
        #[arg(long,value_parser=duration,default_value="60s")]
        interval: u64,
        #[arg(long,value_parser=duration)]
        timeout: Option<u64>,
    },
    /// Serve read-only MCP tools over stdio and optionally forward new tagged events
    Mcp {
        #[arg(long,value_parser=channel_name)]
        channel: Option<String>,
    },
    /// Inspect local tools without sending prompts or notifications
    Doctor,
    /// Follow an existing Slurm job on an SSH host or local
    Watch {
        #[command(flatten)]
        watch: watch::Watch,
        #[command(flatten)]
        route: Route,
    },
    /// Watch a dispatcher campaign via the project adapter's status JSON
    Campaign {
        #[command(flatten)]
        source: campaign::Campaign,
        #[command(flatten)]
        route: Route,
    },
    /// Schedule one reminder (e.g. 30m, 6h)
    After(Timer),
    /// Schedule recurring reminders, coalescing missed intervals
    Every(Timer),
    /// Record and deliver a message now
    Emit {
        text: String,
        #[command(flatten)]
        route: Route,
    },
    /// Show active registrations
    List,
    /// Show recent events and delivery outcomes
    History,
    /// Resend a single outstanding delivery after checking the destination
    Retry {
        event: u64,
        #[arg(long)]
        target: Target,
    },
    /// Stop watching without cancelling a Slurm job
    Cancel { id: u64 },
    /// Check all registered jobs and timers once, then exit
    Reconcile,
}

#[derive(Args)]
struct Timer {
    #[arg(value_parser=duration)]
    interval: u64,
    /// Only remind while this Slurm job is RUNNING and retire at termination
    #[arg(long, value_name = "HOST:JOB_ID")]
    job: Option<Job>,
    #[command(flatten)]
    route: Route,
}

fn channel_name(s: &str) -> Result<String> {
    ensure!(
        !s.is_empty()
            && s.len() <= 64
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
        "expected a short channel name"
    );
    Ok(s.into())
}

fn duration(s: &str) -> Result<u64> {
    let n = s
        .len()
        .checked_sub(1)
        .and_then(|i| s.split_at_checked(i))
        .context("expected 30s, 5m, 6h or 1d")?;
    let factor = match n.1 {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("use s, m, h or d"),
    };
    n.0.parse::<u64>()?
        .checked_mul(factor)
        .filter(|v| *v > 0 && *v <= 315360000)
        .context("duration must be positive and at most 3650 days")
}

#[derive(Args, Clone, Default, Serialize, Deserialize)]
struct Route {
    /// Comma-separated destinations (local history is always kept)
    #[arg(long, value_delimiter = ',', default_value = "log")]
    notify: Vec<Target>,
    /// Codex thread UUID or name (defaults to CODEX_THREAD_ID at registration)
    #[arg(long)]
    thread: Option<String>,
    /// Claude Code session UUID
    #[arg(long)]
    claude_session: Option<String>,
    /// Antigravity conversation UUID
    #[arg(long)]
    agy_conversation: Option<String>,
    /// Workspace for a headless agent (defaults to the registration directory)
    #[arg(long)]
    cwd: Option<PathBuf>,
    /// Ignore duplicate registrations bearing this idempotency key
    #[arg(long)]
    key: Option<String>,
    /// Tag the event for a named local MCP channel
    #[arg(long,value_parser=channel_name)]
    channel: Option<String>,
    /// Optional context or review instructions
    #[arg(long)]
    message: Option<String>,
}

impl Route {
    fn validate(&mut self) -> Result<()> {
        for (i, t) in self.notify.iter().enumerate() {
            ensure!(
                !self.notify[..i].contains(t),
                "duplicate notification destination"
            );
        }
        if self.notify.contains(&Target::Codex) {
            let t = self
                .thread
                .take()
                .or_else(|| env::var("CODEX_THREAD_ID").ok())
                .context("set --thread or CODEX_THREAD_ID")?;
            ensure!(
                !t.trim().is_empty() && !t.starts_with('-'),
                "invalid thread"
            );
            self.thread = Some(t);
        } else {
            ensure!(self.thread.is_none(), "--thread requires --notify codex");
        }
        agent::validate(self)
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, ValueEnum, Debug)]
#[serde(rename_all = "lowercase")]
enum Condition {
    Terminal,
    Completed,
    Failure,
    Started,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Trigger {
    Watch(watch::Watch),
    Campaign(campaign::Campaign),
    Timer {
        due: u64,
        repeat: Option<u64>,
        job: Option<Job>,
    },
    Emit {
        text: String,
    },
}
#[derive(Serialize, Deserialize)]
struct Cue {
    id: u64,
    trigger: Trigger,
    route: Route,
}

enum Decision {
    Wait,
    Skip,
    Fire(String),
}

impl Cue {
    fn check(
        &mut self,
        now: u64,
        jobs: &BTreeMap<String, Observation>,
        cache: &mut campaign::Snapshots,
        failed: &mut bool,
    ) -> Decision {
        match &mut self.trigger {
            Trigger::Campaign(c) => c.check(cache).unwrap_or_else(|e| {
                eprintln!("cue #{}: {e:#}", self.id);
                *failed = true;
                Decision::Wait
            }),
            Trigger::Emit { text } => Decision::Fire(text.clone()),
            Trigger::Timer { due, repeat, job } => {
                let mut message = "Reminder due".to_owned();
                if let Some(job) = job {
                    let key = format!("{}:{}", job.host, job.id);
                    match jobs.get(&key) {
                        Some(obs) if obs.terminal => return Decision::Skip,
                        Some(obs) if obs.state == "RUNNING" => {
                            message = format!("Slurm {key} RUNNING — review due")
                        }
                        _ => return Decision::Wait,
                    }
                }
                if *due > now {
                    return Decision::Wait;
                }
                if let Some(period) = repeat {
                    *due = now + *period - (now - *due) % *period;
                }
                Decision::Fire(message)
            }
            Trigger::Watch(w) => w.check(jobs),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Event {
    channel: Option<String>,
    #[serde(default)]
    event_id: u64,
    id: u64,
    at: u64,
    message: String,
    delivery: Vec<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    seq: u64,
    active: Vec<Cue>,
    history: Vec<Event>,
    #[serde(default)]
    serial: u64,
    #[serde(default)]
    pending: Vec<outbox::Pending>,
    #[serde(default)]
    keys: Vec<(String, u64)>,
}

fn state_path() -> Result<PathBuf> {
    let dir = env::var_os("VCUE_STATE_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("XDG_STATE_HOME")
                .map(PathBuf::from)
                .or_else(|| std::env::home_dir().map(|p| p.join(".local/state")))
                .map(|p| p.join("vcue"))
        })
        .context("no state directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    Ok(dir.join("state.json"))
}

impl State {
    fn trim(&mut self) {
        let excess = self.history.len().saturating_sub(500);
        if excess > 0 {
            let mut index = 0;
            self.history.retain(|e| {
                index += 1;
                index > excess || self.pending.iter().any(|p| p.event == e.event_id)
            });
        }
    }

    fn save(&self, path: &Path) -> Result<()> {
        let dir = path.parent().unwrap();
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut tmp, self)?;
        tmp.flush()?;
        tmp.as_file().sync_all()?;
        tmp.persist(path)?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    fn poll(&self) -> (BTreeMap<String, Observation>, bool) {
        let mut hosts = watch::Hosts::new();
        for cue in &self.active {
            match &cue.trigger {
                Trigger::Watch(w) => w.collect(&mut hosts),
                Trigger::Timer { job: Some(j), .. } => j.collect(&mut hosts),
                _ => {}
            }
        }
        watch::poll(hosts, None)
    }

    fn reconcile(&mut self, path: &Path, now: u64, only: Option<u64>) -> Result<bool> {
        let mut cache = campaign::Snapshots::default();
        let (jobs, mut failed) = if only.is_some() {
            (BTreeMap::new(), false)
        } else {
            self.poll()
        };

        let mut changed = false;
        self.active.retain_mut(|cue| {
            if only.is_some_and(|id| id != cue.id) {
                return true;
            }
            let old = serde_json::to_value(&cue.trigger).ok();
            let decision = cue.check(now, &jobs, &mut cache, &mut failed);
            changed |= old != serde_json::to_value(&cue.trigger).ok();
            match decision {
                Decision::Wait => true,
                Decision::Skip => {
                    changed = true;
                    false
                }
                Decision::Fire(mut message) => {
                    if let Some(extra) = &cue.route.message {
                        message.push_str(" — ");
                        message.push_str(extra);
                    }
                    self.serial += 1;
                    let event = Event {
                        channel: cue.route.channel.clone(),
                        event_id: self.serial,
                        id: cue.id,
                        at: now,
                        message: format!("[vcue #{}] {message}", cue.id),
                        delivery: cue
                            .route
                            .notify
                            .iter()
                            .map(|t| format!("{t:?}: pending"))
                            .collect(),
                    };
                    self.history.push(event);
                    for index in 0..cue.route.notify.len() {
                        self.pending.push(outbox::Pending::new(
                            self.serial,
                            index,
                            cue.route.clone(),
                            now,
                        ));
                    }
                    changed = true;
                    matches!(
                        cue.trigger,
                        Trigger::Timer {
                            repeat: Some(_),
                            ..
                        }
                    )
                }
            }
        });
        // Persist before calling external services. Do not replay uncertain deliveries.
        if changed {
            self.save(path)?;
        }
        Ok(failed)
    }
}

fn show_event(e: &Event) {
    println!(
        "event {}  {} {} [{}]",
        e.event_id,
        e.at,
        e.message,
        e.delivery.join(", ")
    );
}

fn load(path: &Path) -> Result<(File, State)> {
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path.with_extension("lock"))?;
    lock.lock()
        .context("another vcue operation is in progress")?;
    let state: State = match fs::read(path) {
        Ok(data) => serde_json::from_slice(&data).context("invalid state file")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
        Err(e) => return Err(e.into()),
    };
    Ok((lock, state))
}

fn main() -> Result<()> {
    let Cli { action, json } = Cli::parse();
    match action {
        Action::Wait {
            watch,
            interval,
            timeout,
        } => return watch::wait(watch, interval, timeout, json),
        Action::Mcp { channel } => return mcp::serve(&state_path()?, channel.as_deref()),
        Action::Doctor => return agent::doctor(json),
        _ => {}
    }
    let path = state_path()?;
    let (lock, mut state) = load(&path)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let repeat = matches!(action, Action::Every(_));
    let (trigger, mut route) = match action {
        Action::Wait { .. } | Action::Doctor | Action::Mcp { .. } => unreachable!(),
        Action::List => {
            if json {
                println!("{}", serde_json::to_string(&state.active)?);
            } else if state.active.is_empty() {
                println!("No active cues");
            } else {
                for c in state.active {
                    let label = match &c.trigger {
                        Trigger::Watch(w) => w.label(),
                        Trigger::Campaign(c) => c.label(),
                        Trigger::Timer { due, repeat, job } => format!(
                            "{}{}due in {}s",
                            job.as_ref()
                                .map_or(String::new(), |j| format!("{}:{}  ", j.host, j.id)),
                            repeat.map_or(String::new(), |p| format!("every {p}s  ")),
                            due.saturating_sub(now)
                        ),
                        Trigger::Emit { .. } => unreachable!(),
                    };
                    println!("#{}  {label}  {:?}", c.id, c.route.notify);
                }
            }
            return Ok(());
        }
        Action::History => {
            if json {
                println!("{}", serde_json::to_string(&state.history)?);
            } else {
                for event in &state.history {
                    show_event(event);
                }
            }
            return Ok(());
        }
        Action::Cancel { id } => {
            let idx = state
                .active
                .iter()
                .position(|c| c.id == id)
                .context("unknown active cue")?;
            state.active.remove(idx);
            state.save(&path)?;
            if json {
                println!("{{\"cancelled\":{id}}}");
            } else {
                println!("Cancelled cue #{id}");
            }
            return Ok(());
        }
        Action::Retry { event, target } => {
            let _guard = outbox::guard(&path)?;
            outbox::retry(&mut state, event, target, now)?;
            state.save(&path)?;
            drop(lock);
            return outbox::flush(&path, now, Some((event, Some(target))), json, false);
        }
        Action::Reconcile => {
            let _guard = outbox::guard(&path)?;
            let failed = state.reconcile(&path, now, None)?;
            drop(lock);
            return outbox::flush(&path, now, None, json, failed);
        }
        Action::Campaign { mut source, route } => {
            source.validate()?;
            (Trigger::Campaign(source), route)
        }
        Action::Watch { watch, route } => {
            watch.validate()?;
            (Trigger::Watch(watch), route)
        }
        Action::After(t) | Action::Every(t) => (
            Trigger::Timer {
                due: now + t.interval,
                repeat: repeat.then_some(t.interval),
                job: t.job,
            },
            t.route,
        ),
        Action::Emit { text, route } => (Trigger::Emit { text }, route),
    };
    route.validate()?;
    if let Some(key) = &route.key {
        ensure!(
            !key.trim().is_empty() && key.len() <= 256,
            "expected 1..256 bytes for --key"
        );
        if let Some((_, id)) = state.keys.iter().find(|(k, _)| k == key) {
            if json {
                println!("{}", serde_json::json!({"id":id,"duplicate":true}));
            } else {
                println!("Already registered cue #{id}");
            }
            return Ok(());
        }
        state.keys.push((key.clone(), state.seq + 1));
        if state.keys.len() > 500 {
            state.keys.remove(0);
        }
    }
    state.seq += 1;
    let id = state.seq;
    let immediate = matches!(trigger, Trigger::Emit { .. });
    state.active.push(Cue { id, trigger, route });
    if immediate {
        state.reconcile(&path, now, Some(id))?;
        let _guard = outbox::guard(&path)?;
        drop(lock);
        return outbox::flush(&path, now, Some((state.serial, None)), json, false);
    }
    state.save(&path)?;
    if json {
        println!("{{\"id\":{id}}}");
    } else {
        println!("Registered cue #{id}");
    }
    Ok(())
}
