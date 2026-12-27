use crate::{Condition, Decision, Job, Observation, slurm};
use anyhow::{Result, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Args, Serialize, Deserialize, Clone)]
#[group(skip)]
pub struct Watch {
    #[arg(value_name = "HOST:JOB_ID")]
    job: Job,
    /// Additional jobs, possibly on different hosts
    #[arg(value_name = "MORE_JOBS")]
    #[serde(default)]
    extra: Vec<Job>,
    /// Fire on the first matching job instead of requiring all
    #[arg(long)]
    #[serde(default)]
    any: bool,
    #[arg(long, value_enum, default_value = "terminal")]
    on: Condition,
    #[arg(skip="NEW".to_string())]
    state: String,
    // Pin completed outcomes while we wait for the other hosts. None is
    // an observed terminal state that cannot meet this watch's condition.
    #[arg(skip)]
    #[serde(default)]
    outcomes: BTreeMap<String, Option<String>>,
}

impl Watch {
    fn jobs(&self) -> impl Iterator<Item = &Job> {
        std::iter::once(&self.job).chain(&self.extra)
    }
    pub fn validate(&self) -> Result<()> {
        let mut keys = std::collections::BTreeSet::new();
        for j in self.jobs() {
            ensure!(keys.insert(j.key()), "duplicate job {}", j.key());
        }
        Ok(())
    }
    pub fn collect(&self, hosts: &mut Hosts) {
        for j in self.jobs() {
            if !self.outcomes.contains_key(&j.key()) {
                j.collect(hosts);
            }
        }
    }
    pub fn label(&self) -> String {
        let mode = if self.extra.is_empty() {
            ""
        } else if self.any {
            "any "
        } else {
            "all "
        };
        format!(
            "{mode}{}  {:?}  {}",
            self.jobs().map(Job::key).collect::<Vec<_>>().join(", "),
            self.on,
            self.state
        )
    }
    pub fn check(&mut self, rows: &BTreeMap<String, Observation>) -> Decision {
        let mut matched = vec![];
        let mut states = vec![];
        let mut skipped = 0;
        for job in std::iter::once(&self.job).chain(&self.extra) {
            let key = job.key();
            if !self.outcomes.contains_key(&key) {
                let Some(obs) = rows.get(&key) else {
                    states.push("UNKNOWN".into());
                    continue;
                };
                let ok = obs.state == "COMPLETED" && obs.exit == "0:0";
                let matches = match self.on {
                    Condition::Started => obs.started,
                    Condition::Terminal => obs.terminal,
                    Condition::Completed => obs.terminal && ok,
                    Condition::Failure => obs.terminal && !ok,
                };
                if matches {
                    let exit = if obs.terminal {
                        format!(" (exit {})", obs.exit)
                    } else {
                        String::new()
                    };
                    let prefix = if matches!(self.on, Condition::Started) {
                        "started, latest state "
                    } else {
                        ""
                    };
                    self.outcomes.insert(
                        key.clone(),
                        Some(format!("{key} {prefix}{}{exit}", obs.state)),
                    );
                } else if obs.terminal {
                    self.outcomes.insert(key.clone(), None);
                } else {
                    states.push(obs.state.clone());
                    continue;
                }
            }
            match &self.outcomes[&key] {
                Some(msg) => {
                    matched.push(msg.clone());
                    states.push(
                        rows.get(&key)
                            .map_or("MATCHED".to_owned(), |o| o.state.clone()),
                    );
                }
                None => {
                    skipped += 1;
                    states.push("SKIPPED".into());
                }
            }
        }
        self.state = states.join(",");
        let n = 1 + self.extra.len();
        if matched.len() == n || self.any && !matched.is_empty() {
            Decision::Fire(format!("Slurm {}", matched.join(", ")))
        } else if skipped == n || !self.any && skipped > 0 {
            Decision::Skip
        } else {
            Decision::Wait
        }
    }
}

pub type Hosts = BTreeMap<String, Vec<String>>;

impl Job {
    pub fn key(&self) -> String {
        format!("{}:{}", self.host, self.id)
    }
    pub fn collect(&self, hosts: &mut Hosts) {
        hosts
            .entry(self.host.clone())
            .or_default()
            .push(self.id.clone())
    }
}

pub fn poll(hosts: Hosts, deadline: Option<Instant>) -> (BTreeMap<String, Observation>, bool) {
    let mut data = BTreeMap::new();
    let mut failed = false;
    for (host, mut ids) in hosts {
        ids.sort();
        ids.dedup();
        let budget = deadline.map_or(Duration::from_secs(20), |d| {
            d.saturating_duration_since(Instant::now())
                .min(Duration::from_secs(20))
        });
        if budget.is_zero() {
            break;
        }
        match slurm::observe(&host, &ids, budget) {
            Ok(mut rows) => {
                for id in ids {
                    if let Some(row) = rows.remove(&id) {
                        data.insert(format!("{host}:{id}"), row);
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

pub fn wait(mut watch: Watch, interval: u64, timeout: Option<u64>, json: bool) -> Result<()> {
    watch.validate()?;
    let deadline = timeout.map(|t| Instant::now() + Duration::from_secs(t));
    loop {
        let mut hosts = Hosts::new();
        watch.collect(&mut hosts);
        let (rows, _) = poll(hosts, deadline);
        let left = deadline.map_or(Duration::MAX, |d| {
            d.saturating_duration_since(Instant::now())
        });
        ensure!(!left.is_zero(), "wait timed out");
        match watch.check(&rows) {
            Decision::Fire(message) => {
                if json {
                    println!(
                        "{}",
                        serde_json::json!({"message":message,"trigger":crate::Trigger::Watch(watch)})
                    );
                } else {
                    println!("{message}");
                }
                return Ok(());
            }
            Decision::Skip => anyhow::bail!("job ended without matching the condition"),
            Decision::Wait => std::thread::sleep(left.min(Duration::from_secs(interval))),
        }
    }
}
