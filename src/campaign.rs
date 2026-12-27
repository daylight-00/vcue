//! Consume the dispatcher's public status JSON. No private pool files or
//! worker management commands are needed.
use crate::Decision;
use anyhow::{Context, Result, ensure};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, process::Command};

#[derive(Clone, Copy, ValueEnum, Serialize, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
enum When {
    Completed,
    Failure,
    Blocked,
    Drained,
}

#[derive(Args, Serialize, Deserialize)]
#[group(skip)]
pub struct Campaign {
    /// Campaign name in dispatcher status
    name: String,
    /// Trusted Python project adapter (absolute path on remote hosts)
    #[arg(long)]
    adapter: String,
    #[arg(long, default_value = "local")]
    host: String,
    /// Python interpreter on the adapter host
    #[arg(long, default_value = "python3")]
    python: String,
    #[arg(long, value_enum, default_value = "completed")]
    on: When,
    #[arg(skip="NEW".to_string())]
    state: String,
}

#[derive(Deserialize)]
struct Report {
    campaigns: BTreeMap<String, Counts>,
    drain: bool,
}
#[derive(Deserialize)]
struct Counts {
    total: u64,
    pending: u64,
    busy: u64,
    done: u64,
    failed: u64,
    removed: u64,
    held: bool,
}

#[derive(Default)]
pub struct Snapshots(BTreeMap<(String, String, String), Option<Report>>);

impl Campaign {
    pub fn validate(&mut self) -> Result<()> {
        crate::slurm::validate_host(&self.host)?;
        ensure!(
            !self.name.is_empty() && !self.name.contains(char::is_control),
            "invalid campaign"
        );
        if self.host == "local" {
            self.adapter = Path::new(&self.adapter)
                .canonicalize()?
                .to_str()
                .context("adapter must be UTF-8")?
                .into();
        }
        ensure!(
            self.adapter.starts_with('/') && !self.adapter.contains(char::is_control),
            "expected absolute adapter path"
        );
        ensure!(
            self.python == "python3"
                || (self.python.starts_with('/') && !self.python.contains(char::is_control)),
            "use python3 or an absolute interpreter path"
        );
        Ok(())
    }
    fn read(&self) -> Result<Report> {
        let mut cmd = Command::new("timeout");
        cmd.args(["-k", "2s", "30s"]);
        if self.host == "local" {
            cmd.args([&self.python, &self.adapter, "status"]);
        } else {
            let script = shell_words::join([self.python.as_str(), self.adapter.as_str(), "status"]);
            cmd.args([
                "ssh",
                "-T",
                "-a",
                "-oBatchMode=yes",
                "-oConnectTimeout=8",
                "--",
                &self.host,
                &script,
            ]);
        }
        let out = cmd.output()?;
        ensure!(
            out.status.success(),
            "dispatcher status failed ({})",
            out.status
        );
        Ok(serde_json::from_slice(&out.stdout)?)
    }
    pub fn label(&self) -> String {
        format!(
            "{} campaign {}  {:?}  {}",
            self.host, self.name, self.on, self.state
        )
    }
    pub fn check(&mut self, cache: &mut Snapshots) -> Result<Decision> {
        self.state = "UNKNOWN".into();
        let key = (self.host.clone(), self.python.clone(), self.adapter.clone());
        let report = cache
            .0
            .entry(key)
            .or_insert_with(|| {
                self.read()
                    .map_err(|e| eprintln!("{}: {e:#}", self.host))
                    .ok()
            })
            .as_ref()
            .context("dispatcher status unavailable")?;
        let c = report
            .campaigns
            .get(&self.name)
            .context("campaign not found")?;
        ensure!(
            [c.pending, c.busy, c.done, c.failed, c.removed]
                .into_iter()
                .try_fold(0u64, u64::checked_add)
                == Some(c.total),
            "inconsistent dispatcher counts"
        );
        let done = c.done > 0 && c.done + c.removed == c.total;
        let retired = c.removed == c.total;
        let blocked = c.held || c.failed > 0;
        self.state = if retired {
            "REMOVED"
        } else if done {
            "COMPLETED"
        } else if c.failed > 0 {
            "FAILED"
        } else if c.held {
            "HELD"
        } else if report.drain {
            "DRAINING"
        } else {
            "ACTIVE"
        }
        .into();
        let hit = match self.on {
            When::Completed => done,
            When::Failure => c.failed > 0,
            When::Blocked => blocked && !done && !retired,
            When::Drained => report.drain && c.busy == 0,
        };
        if hit {
            Ok(Decision::Fire(format!(
                "Dispatcher {} campaign {} {:?} ({} done, {} failed, {} pending, {} busy, {} removed)",
                self.host, self.name, self.on, c.done, c.failed, c.pending, c.busy, c.removed
            )))
        } else if done || retired {
            Ok(Decision::Skip)
        } else {
            Ok(Decision::Wait)
        }
    }
}
