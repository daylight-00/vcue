use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, process::Command, str::FromStr};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Job {
    pub host: String,
    pub id: String,
}

impl FromStr for Job {
    type Err = anyhow::Error;
    fn from_str(input: &str) -> Result<Self> {
        let (host, id) = input.split_once(':').context("expected HOST:JOB_ID")?;
        validate_host(host)?;
        ensure!(
            valid_id(id),
            "expected a numeric job ID or one array element"
        );
        Ok(Self {
            host: host.into(),
            id: id.into(),
        })
    }
}

pub fn validate_host(host: &str) -> Result<()> {
    ensure!(
        !host.is_empty()
            && !host.starts_with('-')
            && host
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"@._-".contains(&c)),
        "invalid SSH destination"
    );
    Ok(())
}

fn valid_id(id: &str) -> bool {
    let mut parts = id.split('_');
    let number = |s: &str| !s.is_empty() && s.len() <= 10 && s.bytes().all(|b| b.is_ascii_digit());
    parts.next().is_some_and(number) && parts.next().is_none_or(number) && parts.next().is_none()
}

#[derive(Debug, Clone)]
pub struct Observation {
    pub state: String,
    pub exit: String,
    pub started: bool,
    pub terminal: bool,
}

// Active jobs take precedence over accounting records from earlier attempts.
// Never infer success or failure from disappearance alone.
fn parse(data: &str) -> Result<HashMap<String, Observation>> {
    let (accounting, active) = data
        .split_once("@QUEUE\n")
        .context("missing queue snapshot")?;
    let mut jobs = HashMap::new();
    for row in accounting.lines() {
        let mut f = row.split('|');
        let [Some(id), Some(state), Some(exit), Some(start), Some(end)] =
            std::array::from_fn(|_| f.next())
        else {
            continue;
        };
        if !valid_id(id) {
            continue;
        }
        let state = state.split_ascii_whitespace().next().unwrap_or("");
        let terminal = matches!(
            state,
            "COMPLETED"
                | "FAILED"
                | "CANCELLED"
                | "TIMEOUT"
                | "OUT_OF_MEMORY"
                | "NODE_FAIL"
                | "BOOT_FAIL"
                | "DEADLINE"
                | "PREEMPTED"
                | "REVOKED"
        ) && timestamp(end);
        ensure!(
            state.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
                && exit.bytes().all(|b| b.is_ascii_digit() || b == b':'),
            "invalid accounting data"
        );
        jobs.insert(
            id.to_owned(),
            Observation {
                state: state.into(),
                exit: exit.into(),
                started: timestamp(start),
                terminal,
            },
        );
    }
    for line in active.lines() {
        let Some((id, state)) = line.split_once('|') else {
            continue;
        };
        if valid_id(id) && state.bytes().all(|b| b.is_ascii_uppercase() || b == b'_') {
            jobs.insert(
                id.to_owned(),
                Observation {
                    state: state.into(),
                    exit: String::new(),
                    started: matches!(state, "RUNNING" | "SUSPENDED" | "COMPLETING"),
                    terminal: false,
                },
            );
        }
    }
    Ok(jobs)
}

fn timestamp(s: &str) -> bool {
    s.as_bytes().first().is_some_and(u8::is_ascii_digit)
}

pub fn observe(
    host: &str,
    ids: &[String],
    budget: std::time::Duration,
) -> Result<HashMap<String, Observation>> {
    ensure!(
        !ids.is_empty() && ids.iter().all(|id| valid_id(id)),
        "invalid job list"
    );
    let script = format!(
        r#"set -e
unset SLURM_TIME_FORMAT
owner=$(id -un)
sacct -nPX -u "$owner" -j {} -o JobID,State,ExitCode,Start,End
echo @QUEUE
squeue -rh -u "$owner" -o '%i|%T'"#,
        ids.join(",")
    );
    let mut cmd = Command::new("timeout");
    cmd.args(["-k", "1s"])
        .arg(format!("{}s", budget.as_secs_f64()));
    if host == "local" {
        cmd.args(["sh", "-c"]);
    } else {
        cmd.args([
            "ssh",
            "-T",
            "-a",
            "-oBatchMode=yes",
            "-oConnectTimeout=8",
            "--",
            host,
        ]);
    }
    let result = cmd.arg(script).output()?;
    ensure!(
        result.status.success(),
        "Slurm query failed ({})",
        result.status
    );
    parse(std::str::from_utf8(&result.stdout)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn job_syntax() {
        for ok in ["local:42", "user@cluster-1:42_0"] {
            assert!(ok.parse::<Job>().is_ok());
        }
        for bad in ["-oFoo:1", "x:3;id", "x:1_2_3", "host:", "x:1.batch"] {
            assert!(bad.parse::<Job>().is_err());
        }
    }
    #[test]
    fn queue_wins_and_missing_is_unknown() {
        let j=parse("1|PREEMPTED|0:0|2025|2025\n2|CANCELLED by 5|0:9|Unknown|2025\n3|FAILED|1:0|2025|Unknown\n@QUEUE\n1|PENDING\n").unwrap();
        assert!(!j["1"].terminal);
        assert!(!j["2"].started && j["2"].terminal);
        assert!(!j["3"].terminal);
        assert!(!j.contains_key("4"));
        assert!(parse("").is_err());
    }
}
