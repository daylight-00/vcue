mod agent;
mod delivery;
mod outbox;
mod slurm;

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
        job: Job,
        #[arg(long, value_enum, default_value = "terminal")]
        on: Condition,
        #[arg(long,value_parser=duration,default_value="60s")]
        interval: u64,
        #[arg(long,value_parser=duration)]
        timeout: Option<u64>,
    },
    /// Inspect local tools without sending prompts or notifications
    Doctor,
    /// Follow an existing Slurm job on an SSH host or local
    Watch {
        #[arg(value_name = "HOST:JOB_ID")]
        job: Job,
        #[arg(long, value_enum, default_value = "terminal")]
        on: Condition,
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
    Watch {
        job: Job,
        on: Condition,
        state: String,
    },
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
    fn check(&mut self, now: u64, jobs: &BTreeMap<String, Observation>) -> Decision {
        match &mut self.trigger {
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
            Trigger::Watch { job, on, state } => {
                let key = format!("{}:{}", job.host, job.id);
                let Some(obs) = jobs.get(&key) else {
                    *state = "UNKNOWN".into();
                    return Decision::Wait;
                };
                state.clone_from(&obs.state);
                let ok = obs.state == "COMPLETED" && obs.exit == "0:0";
                let matches = match on {
                    Condition::Started => obs.started,
                    Condition::Terminal => obs.terminal,
                    Condition::Completed => obs.terminal && ok,
                    Condition::Failure => obs.terminal && !ok,
                };
                if matches {
                    let status = if obs.terminal {
                        format!("{} (exit {})", obs.state, obs.exit)
                    } else {
                        obs.state.clone()
                    };
                    let prefix = if matches!(on, Condition::Started) {
                        "started, latest state "
                    } else {
                        ""
                    };
                    Decision::Fire(format!("Slurm {key} {prefix}{status}"))
                } else if obs.terminal {
                    Decision::Skip
                } else {
                    Decision::Wait
                }
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Event {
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
        let mut n = self.history.len().saturating_sub(500);
        if n > 0 {
            self.history.retain(|e| {
                if n > 0 && !self.pending.iter().any(|p| p.event == e.event_id) {
                    n -= 1;
                    false
                } else {
                    true
                }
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
        let mut hosts: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for cue in &self.active {
            if let Trigger::Watch { job, .. } | Trigger::Timer { job: Some(job), .. } = &cue.trigger
            {
                hosts.entry(&job.host).or_default().push(job.id.clone());
            }
        }
        let mut data = BTreeMap::new();
        let mut failed = false;
        for (host, mut ids) in hosts {
            ids.sort();
            ids.dedup();
            match slurm::observe(host, &ids) {
                Ok(rows) => {
                    for id in ids {
                        if let Some(row) = rows.get(&id) {
                            data.insert(format!("{host}:{id}"), row.clone());
                        }
                    }
                }
                Err(e) => {
                    failed = true;
                    eprintln!("{host}: {e:#}");
                }
            }
        }
        (data, failed)
    }

    fn reconcile(&mut self, path: &Path, now: u64, only: Option<u64>) -> Result<bool> {
        let (jobs, failed) = if only.is_some() {
            (BTreeMap::new(), false)
        } else {
            self.poll()
        };

        let mut changed = false;
        self.active.retain_mut(|cue| {
            if only.is_some_and(|id| id != cue.id) {
                return true;
            }
            let old = match &cue.trigger {
                Trigger::Watch { state, .. } => Some(state.clone()),
                _ => None,
            };
            let decision = cue.check(now, &jobs);
            if let Trigger::Watch { state, .. } = &cue.trigger {
                changed |= Some(state) != old.as_ref();
            }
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

fn wait(job: Job, on: Condition, interval: u64, timeout: Option<u64>, json: bool) -> Result<()> {
    use std::time::{Duration, Instant};
    let start = Instant::now();
    let mut cue = Cue {
        id: 0,
        trigger: Trigger::Watch {
            job,
            on,
            state: "NEW".into(),
        },
        route: Route::default(),
    };
    let remaining = || {
        timeout.map_or(Duration::MAX, |t| {
            Duration::from_secs(t).saturating_sub(start.elapsed())
        })
    };
    loop {
        ensure!(!remaining().is_zero(), "wait timed out");
        let Trigger::Watch { job, .. } = &cue.trigger else {
            unreachable!()
        };
        let key = format!("{}:{}", job.host, job.id);
        let mut jobs = BTreeMap::new();
        match slurm::observe(&job.host, std::slice::from_ref(&job.id)) {
            Ok(mut rows) => {
                if let Some(obs) = rows.remove(&job.id) {
                    jobs.insert(key, obs);
                }
            }
            Err(e) => eprintln!("{e:#}"),
        }
        match cue.check(0, &jobs) {
            Decision::Fire(message) => {
                if json {
                    println!(
                        "{}",
                        serde_json::json!({"message":message,"trigger":cue.trigger})
                    );
                } else {
                    println!("{message}");
                }
                return Ok(());
            }
            Decision::Skip => bail!("job ended without matching the condition"),
            Decision::Wait => std::thread::sleep(remaining().min(Duration::from_secs(interval))),
        }
    }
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
            job,
            on,
            interval,
            timeout,
        } => return wait(job, on, interval, timeout, json),
        Action::Doctor => return agent::doctor(json),
        _ => {}
    }
    let path = state_path()?;
    let (lock, mut state) = load(&path)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let repeat = matches!(action, Action::Every(_));
    let (trigger, mut route) = match action {
        Action::Wait { .. } | Action::Doctor => unreachable!(),
        Action::List => {
            if json {
                println!("{}", serde_json::to_string(&state.active)?);
            } else if state.active.is_empty() {
                println!("No active cues");
            } else {
                for c in state.active {
                    let label = match &c.trigger {
                        Trigger::Watch { job, on, state } => {
                            format!("{}:{}  {on:?}  {state}", job.host, job.id)
                        }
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
            return outbox::flush(&path, now, Some(event), json, false);
        }
        Action::Reconcile => {
            let _guard = outbox::guard(&path)?;
            let failed = state.reconcile(&path, now, None)?;
            drop(lock);
            return outbox::flush(&path, now, None, json, failed);
        }
        Action::Watch { job, on, route } => (
            Trigger::Watch {
                job,
                on,
                state: "NEW".into(),
            },
            route,
        ),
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
        return outbox::flush(&path, now, Some(state.serial), json, false);
    }
    state.save(&path)?;
    if json {
        println!("{{\"id\":{id}}}");
    } else {
        println!("Registered cue #{id}");
    }
    Ok(())
}
